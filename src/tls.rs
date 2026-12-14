//! Transport security for the PostgreSQL connections this crate opens.
//!
//! `sqlx`'s own default is `sslmode=prefer`: try TLS, and fall back to
//! plaintext without a word when the server offers none. For a metering record
//! that is the wrong default, so every connection this crate opens from a URL —
//! the hot tier's pool and the SQL catalogue's — goes through [`require_tls`]:
//!
//! - **no `sslmode`** (in the URL or in `PGSSLMODE`) becomes `verify-full`:
//!   encrypted, and the server's certificate checked against its host name;
//! - **`verify-full`, `verify-ca`, `require`** are honoured — `require` is
//!   encrypted and not authenticated, which is a deployment's choice to make;
//! - **`disable`** is honoured as the explicit opt-out it is;
//! - **`prefer` and `allow`** are refused: each silently falls back to
//!   plaintext, which is what the default exists to remove;
//! - a **Unix-socket** URL is left alone, because it never crosses a network.
//!
//! A single policy supplies the effective transport to both pool builders
//! and the offline configuration report.

use crate::error::{Error, Result};

/// Resolve the mode once, with the same decoded names both sqlx versions use.
/// Append environment choices explicitly so the drivers see the same policy.
pub(crate) fn require_tls(url: &str, environment: Option<&str>) -> Result<String> {
    let (mode, explicit) = policy(url, environment)?;
    if explicit || mode == "socket" {
        return Ok(url.to_owned());
    }
    let separator = if url.contains('?') { '&' } else { '?' };
    Ok(format!("{url}{separator}sslmode={mode}"))
}

#[cfg(feature = "cli")]
pub(crate) fn transport(url: &str) -> Result<&'static str> {
    let (mode, _) = policy(url, std::env::var("PGSSLMODE").ok().as_deref())?;
    Ok(match mode {
        "disable" => "disable (plaintext)",
        "require" => "require (encrypted, server identity unchecked)",
        "verify-ca" => "verify-ca (hostname unchecked)",
        "socket" => "Unix socket",
        _ => "verify-full",
    })
}

fn policy(url: &str, environment: Option<&str>) -> Result<(&'static str, bool)> {
    let parsed = url::Url::parse(url).map_err(|_| Error::config("invalid PostgreSQL URL"))?;
    if !matches!(parsed.scheme(), "postgres" | "postgresql") || parsed.fragment().is_some() {
        return Err(Error::config(
            "expected a PostgreSQL URL without a fragment. Percent-encode reserved characters in credentials",
        ));
    }
    let mut socket = parsed
        .host_str()
        .is_some_and(|h| h.starts_with("%2F") || h.starts_with("%2f"));
    let mut host = false;
    let mut named = None;
    for (key, value) in parsed.query_pairs() {
        match key.as_ref() {
            "sslmode" | "ssl-mode" => {
                if named.replace(value).is_some() {
                    return Err(Error::config(
                        "specify sslmode only once, including ssl-mode aliases",
                    ));
                }
            }
            "host" | "hostaddr" => {
                if host || socket {
                    return Err(Error::config("ambiguous PostgreSQL host settings"));
                }
                host = true;
                if key == "hostaddr" && value.parse::<std::net::IpAddr>().is_err() {
                    return Err(Error::config("PostgreSQL hostaddr must be an IP address"));
                }
                socket = value.starts_with('/');
            }
            _ => {}
        }
    }
    if socket {
        return Ok(("socket", false));
    }
    let mode = match named.as_deref().or(environment).unwrap_or("verify-full") {
        "verify-full" => "verify-full",
        "verify-ca" => "verify-ca",
        "require" => "require",
        "disable" => "disable",
        refused @ ("prefer" | "allow") => {
            return Err(Error::config(format!(
                "sslmode={refused} permits plaintext fallback. Use verify-full (default), verify-ca, require or explicit disable"
            )));
        }
        _ => {
            return Err(Error::config(
                "invalid PostgreSQL sslmode. Use verify-full, verify-ca, require or disable",
            ));
        }
    };
    Ok((mode, named.is_some()))
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str = "postgresql://edm:secret@db.internal:5432/meters";

    #[test]
    fn no_mode_means_encrypted_and_verified() {
        assert_eq!(
            require_tls(URL, None).unwrap(),
            format!("{URL}?sslmode=verify-full")
        );
        assert_eq!(
            require_tls(&format!("{URL}?application_name=edm"), None).unwrap(),
            format!("{URL}?application_name=edm&sslmode=verify-full")
        );
    }

    #[test]
    fn an_explicit_mode_is_honoured_unless_it_falls_back_silently() {
        for mode in ["verify-full", "verify-ca", "require", "disable"] {
            let url = format!("{URL}?sslmode={mode}");
            assert_eq!(require_tls(&url, None).unwrap(), url);
        }
        for mode in ["prefer", "allow"] {
            let err = require_tls(&format!("{URL}?sslmode={mode}"), None).unwrap_err();
            assert!(err.to_string().contains("plaintext"), "{err}");
        }
        assert!(require_tls(&format!("{URL}?sslmode=bogus"), None).is_err());
    }

    #[test]
    fn the_environment_counts_as_a_choice_and_the_url_overrides_it() {
        assert_eq!(
            require_tls(URL, Some("require")).unwrap(),
            format!("{URL}?sslmode=require")
        );
        assert!(require_tls(URL, Some("prefer")).is_err());
        let url = format!("{URL}?sslmode=verify-full");
        assert_eq!(require_tls(&url, Some("prefer")).unwrap(), url);
    }

    #[test]
    fn a_unix_socket_never_crosses_a_network() {
        for url in [
            "postgresql:///meters?host=/var/run/postgresql",
            "postgresql:///meters?host=%2Fvar%2Frun%2Fpostgresql",
            "postgresql://%2Fvar%2Frun%2Fpostgresql/meters",
        ] {
            assert_eq!(require_tls(url, None).unwrap(), url);
            let expected = std::path::Path::new("/var/run/postgresql");
            assert_eq!(
                url.parse::<sqlx::postgres::PgConnectOptions>()
                    .unwrap()
                    .get_socket()
                    .unwrap(),
                expected
            );
            #[cfg(feature = "sql-catalog")]
            assert_eq!(
                url.parse::<sqlx_catalog::postgres::PgConnectOptions>()
                    .unwrap()
                    .get_socket()
                    .unwrap(),
                expected
            );
        }
    }

    #[test]
    fn ambiguous_or_fallback_modes_never_reach_a_driver() {
        for suffix in [
            "sslmode=verify-full&sslmode=disable",
            "sslmode=require&ssl-mode=allow",
            "%73slmode=prefer",
            "ssl-mode=prefer",
            "application_name=test#fragment",
            "host=/tmp&host=db.internal",
            "hostaddr=/tmp",
        ] {
            assert!(
                require_tls(&format!("{URL}?{suffix}"), None).is_err(),
                "{suffix}"
            );
        }
    }
}
