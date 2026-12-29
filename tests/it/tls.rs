//! Transport policy against disposable servers. Each client owns its trust roots.
#![cfg(feature = "testkit")]

use meterstore::Database;
use meterstore::cold::{IcebergSqlCatalog, WarehouseAuth};
use meterstore::testkit::TestHarness;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use testcontainers::{CopyTargetOptions, ImageExt, runners::AsyncRunner};
use testcontainers_modules::postgres::Postgres;

struct Chain {
    ca: tempfile::NamedTempFile,
    leaf: rcgen::Certificate,
    key: KeyPair,
}

impl Chain {
    fn new(name: &str, expired: bool) -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let root_key = KeyPair::generate().unwrap();
        let root = params.self_signed(&root_key).unwrap();
        let ca = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(ca.path(), root.pem()).unwrap();
        let mut leaf = CertificateParams::new(vec![name.to_string()]).unwrap();
        leaf.distinguished_name
            .push(rcgen::DnType::CommonName, "local test server");
        if expired {
            leaf.not_after = rcgen::date_time_ymd(2001, 1, 1);
        }
        let key = KeyPair::generate().unwrap();
        let leaf = leaf
            .signed_by(&key, &Issuer::new(params, root_key))
            .unwrap();
        Self { ca, leaf, key }
    }

    async fn postgres(&self) -> (testcontainers::ContainerAsync<Postgres>, String) {
        // Keep the copied key private even before the server owns it.
        let setup = "chown postgres /tmp/server.key && exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/server.crt -c ssl_key_file=/tmp/server.key";
        let server = Postgres::default()
            .with_tag(TestHarness::postgres_image_tag())
            .with_copy_to(
                CopyTargetOptions::new("/tmp/server.key").with_mode(0o600),
                self.key.serialize_pem().into_bytes(),
            )
            .with_copy_to("/tmp/server.crt", self.leaf.pem().into_bytes())
            .with_copy_to(
                "/docker-entrypoint-initdb.d/tls.sh",
                b"sed -i '1i hostnossl all all all reject' \"$PGDATA/pg_hba.conf\"\n".to_vec(),
            )
            .with_cmd(["sh", "-ec", setup])
            .start()
            .await
            .unwrap();
        let port = server.get_host_port_ipv4(5432).await.unwrap();
        let url = format!(
            "postgresql://postgres:postgres@127.0.0.1:{port}/postgres?sslrootcert={}",
            self.ca.path().display()
        );
        (server, url)
    }
}

async fn metadata(url: &str) -> meterstore::Result<meterstore::cold::ColdTier> {
    IcebergSqlCatalog {
        database_url: url,
        warehouse_uri: "file:///tmp",
        catalog_name: "meterstore",
        namespace: "metering",
        file_target_bytes: 1024,
        metadata_pool_max_connections: 1,
        auth: &WarehouseAuth::default(),
    }
    .build()
    .await
}

#[tokio::test]
async fn both_pools_verify_tls_independently() {
    let chain = Chain::new("127.0.0.1", false);
    let (_server, url) = chain.postgres().await;
    let observer = sqlx::PgPool::connect(&format!("{url}&sslmode=verify-full"))
        .await
        .unwrap();
    let hot = Database::connect_with(
        &url,
        &meterstore::DatabaseOptions::new().application_name(Some("hot_probe".into())),
    )
    .await
    .unwrap();
    let _catalog = metadata(&format!("{url}&application_name=catalog_probe"))
        .await
        .unwrap();
    let sessions: Vec<(String, bool)> = sqlx::query_as(
        "SELECT DISTINCT application_name,ssl FROM pg_stat_activity JOIN pg_stat_ssl USING(pid)
        WHERE application_name IN ('hot_probe','catalog_probe') ORDER BY 1",
    )
    .fetch_all(&observer)
    .await
    .unwrap();
    assert_eq!(
        sessions,
        vec![("catalog_probe".into(), true), ("hot_probe".into(), true)]
    );
    let untrusted = Chain::new("127.0.0.1", false);
    let wrong = url.replace(
        chain.ca.path().to_str().unwrap(),
        untrusted.ca.path().to_str().unwrap(),
    );
    assert!(Database::connect(&wrong).await.is_err());
    assert!(metadata(&wrong).await.is_err());
    assert!(
        Database::connect(&format!("{url}&sslmode=disable"))
            .await
            .is_err()
    );
    hot.close().await;
}

#[tokio::test]
async fn both_pools_refuse_invalid_server_identities() {
    for chain in [
        Chain::new("other.invalid", false),
        Chain::new("127.0.0.1", true),
    ] {
        let (_server, url) = chain.postgres().await;
        // The same server accepts an explicitly unauthenticated TLS connection.
        Database::connect(&format!("{url}&sslmode=require"))
            .await
            .unwrap()
            .close()
            .await;
        assert!(Database::connect(&url).await.is_err());
        assert!(metadata(&url).await.is_err());
    }
}

#[tokio::test]
async fn plaintext_postgres_requires_an_explicit_choice() {
    let local = meterstore::testkit::postgres::fresh_database()
        .await
        .unwrap();
    let default = local.strip_suffix("?sslmode=disable").unwrap();
    assert!(Database::connect(default).await.is_err());
    assert!(metadata(default).await.is_err());
    Database::connect(&local).await.unwrap().close().await;
    metadata(&local).await.unwrap();
}

#[cfg(all(feature = "rest-catalog", feature = "catalog-facade"))]
mod rest {
    use super::*;
    use meterstore::{cold::IcebergRestCatalog, serve::CatalogFacade};
    use std::{net::SocketAddr, path::Path, sync::Arc};
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::{TlsAcceptor, server::TlsStream};

    struct Https(TcpListener, TlsAcceptor);

    impl axum::serve::Listener for Https {
        type Io = TlsStream<TcpStream>;
        type Addr = SocketAddr;
        async fn accept(&mut self) -> (Self::Io, Self::Addr) {
            loop {
                let (tcp, addr) = self.0.accept().await.unwrap();
                if let Ok(stream) = self.1.accept(tcp).await {
                    return (stream, addr);
                }
            }
        }
        fn local_addr(&self) -> std::io::Result<Self::Addr> {
            self.0.local_addr()
        }
    }

    async fn serve(chain: &Chain, app: axum::Router) -> String {
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![chain.leaf.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(chain.key.serialize_der()).into(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let tls = Https(listener, TlsAcceptor::from(Arc::new(config)));
        tokio::spawn(async move { axum::serve(tls, app).await.unwrap() });
        url
    }

    use axum::response::IntoResponse;

    async fn load(url: &str, ca: Option<&Path>) -> meterstore::Result<iceberg::table::Table> {
        let rest = IcebergRestCatalog {
            uri: url,
            ca_file: ca,
            namespace: "metering",
            warehouse_uri: "file:///tmp",
            file_target_bytes: 1024,
            auth: Default::default(),
            props: Default::default(),
        };
        rest.build().await?.cold().load(TestHarness::TABLE).await
    }

    #[tokio::test]
    async fn rest_uses_client_local_trust_for_real_table_loads() {
        let h = TestHarness::start().await.unwrap();
        let app = || CatalogFacade::new(h.cold().catalog()).router();
        let valid = Chain::new("127.0.0.1", false);
        let url = serve(&valid, app()).await;
        let expected = h.cold().load(TestHarness::TABLE).await.unwrap();
        let actual = load(&url, Some(valid.ca.path())).await.unwrap();
        assert_eq!(actual.metadata().uuid(), expected.metadata().uuid());
        assert_eq!(
            actual.metadata().current_schema(),
            expected.metadata().current_schema()
        );
        assert!(load(&url, None).await.is_err());
        for invalid in [
            Chain::new("wrong.invalid", false),
            Chain::new("127.0.0.1", true),
        ] {
            assert!(load(&url, Some(invalid.ca.path())).await.is_err());
            let wrong = serve(&invalid, app()).await;
            assert!(load(&wrong, Some(invalid.ca.path())).await.is_err());
        }
        assert!(load(&url.replace("https:", "http:"), None).await.is_err());
        load(&url, Some(valid.ca.path())).await.unwrap();
    }

    #[tokio::test]
    async fn a_configured_token_authenticates_the_rest_client() {
        use meterstore::settings::ColdSettings;
        let h = TestHarness::start().await.unwrap();
        let app = CatalogFacade::new(h.cold().catalog())
            .router()
            .layer(axum::middleware::from_fn(
                |request: axum::extract::Request, next: axum::middleware::Next| async move {
                    match request.headers().get("authorization") {
                        Some(v) if v == "Bearer hidden" => next.run(request).await,
                        _ => axum::http::StatusCode::UNAUTHORIZED.into_response(),
                    }
                },
            ));
        let chain = Chain::new("127.0.0.1", false);
        let mut settings = ColdSettings {
            uri: serve(&chain, app).await,
            warehouse: "file:///tmp".into(),
            ca_file: Some(chain.ca.path().to_owned()),
            file_target_bytes: 1024,
            namespace: "metering".into(),
            ..Default::default()
        };
        assert!(
            open(&settings).await.is_err(),
            "the catalogue wants a token"
        );
        settings.properties.insert("token".into(), "hidden".into());
        open(&settings).await.expect("authenticated");
        let text = format!("{settings:?}");
        assert!(text.contains("token") && !text.contains("hidden"), "{text}");
    }

    async fn open(settings: &meterstore::settings::ColdSettings) -> meterstore::Result<()> {
        let tier = settings.build().await?.expect("a warehouse");
        tier.cold().load(TestHarness::TABLE).await.map(drop)
    }

    #[tokio::test]
    async fn rest_config_cannot_switch_the_client_to_plaintext() {
        let h = TestHarness::start().await.unwrap();
        let plain = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("http://{}", plain.local_addr().unwrap());
        let app = CatalogFacade::new(h.cold().catalog()).router();
        tokio::spawn(async move { axum::serve(plain, app).await.unwrap() });
        let config = serde_json::json!({"defaults":{},"overrides":{"uri":uri}});
        let endpoint = axum::Router::new().route(
            "/v1/config",
            axum::routing::get(move || async move { axum::Json(config) }),
        );
        let valid = Chain::new("127.0.0.1", false);
        let url = serve(&valid, endpoint).await;
        let error = load(&url, Some(valid.ca.path())).await.unwrap_err();
        assert!(
            error.to_string().contains("http://")
                || error.to_string().contains("request")
                || error.to_string().contains("URL"),
            "{error}"
        );
    }

    #[test]
    fn offline_validation_scopes_the_trust_bundle() {
        use meterstore::settings::{CatalogKind, ColdSettings};
        let chain = Chain::new("127.0.0.1", false);
        let mut settings = ColdSettings {
            uri: "https://catalog.internal".into(),
            warehouse: "file:///tmp".into(),
            ca_file: Some(chain.ca.path().to_owned()),
            file_target_bytes: 1024,
            metadata_pool_max_connections: 1,
            namespace: "metering".into(),
            ..Default::default()
        };
        settings.validate().unwrap();
        std::fs::write(chain.ca.path(), "invalid PEM").unwrap();
        assert!(
            settings
                .validate()
                .unwrap_err()
                .to_string()
                .contains("ca_file")
        );
        settings.catalog = CatalogKind::Sql;
        settings.uri = "postgresql://localhost/meterstore".into();
        assert!(
            settings
                .validate()
                .unwrap_err()
                .to_string()
                .contains("sslrootcert")
        );
        settings.catalog = CatalogKind::Rest;
        settings.ca_file = None;
        for uri in [
            "http://localhost",
            "https://user:secret@catalog",
            "https://catalog?token=secret",
        ] {
            uri.clone_into(&mut settings.uri);
            let message = settings.validate().unwrap_err().to_string();
            assert!(message.contains("HTTPS") && !message.contains("secret"));
        }
    }

    #[test]
    fn rest_debug_excludes_credentials() {
        let catalog = IcebergRestCatalog {
            uri: "https://user:secret@catalog",
            auth: Default::default(),
            props: [("token".into(), "hidden".into())].into(),
            ..Default::default()
        };
        let text = format!("{catalog:?}");
        assert!(!text.contains("secret") && !text.contains("hidden"));
    }
}

#[cfg(feature = "cli")]
#[test]
fn check_reports_policy_without_connection_secrets() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(
        file.path(),
        r#"
[hot]
url="postgres://user:secret@db.internal/readings"
[cold]
catalog="sql"
uri="postgres://user:secret@db.internal/catalog?ssl-mode=disable"
warehouse="file:///tmp"
[[tables]]
name="readings_versions"
"#,
    )
    .unwrap();
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_meterstore"))
        .arg("--config")
        .arg(file.path())
        .arg("check")
        .env("PGSSLMODE", "verify-full")
        .output()
        .unwrap();
    let text = String::from_utf8(result.stdout).unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert!(
        text.contains("hot: verify-full") && text.contains("catalog: disable (plaintext)"),
        "{text}"
    );
    assert!(!text.contains("secret") && !text.contains("db.internal"));
}
