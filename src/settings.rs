//! The TOML front end over the same validated configuration.
//!
//! Everything here produces a
//! [`ValidatedTableConfig`](crate::config::ValidatedTableConfig) — the builder's
//! own output type — so a deployment configured from a file and one configured
//! in Rust pass through exactly the same cross-field checks, and no setting is
//! reachable from one and not the other.
//!
//! # What the file builds
//!
//! [`Settings::connect`] opens the store's pool, builds the catalog and checks
//! every table. It stops short of the serving surface: one [`Deployment::store`]
//! or a [`Deployment::catalog`] is the application's choice, not the file's.
//!
//! # Environment interpolation
//!
//! `${VAR}` in any string is replaced from the environment, and a missing
//! variable is an error rather than an empty string. A connection URL that
//! silently became `postgresql://@/` would fail somewhere far from the typo.
//!
//! ```toml
//! [hot]
//! url = "${DATABASE_URL}"
//! ```

use std::collections::BTreeMap;

use jiff::SignedDuration;
use serde::{Deserialize, Serialize};

use crate::arrow::datatypes::{DataType, Field};
use crate::config::TableConfig;
use crate::error::{Error, Result};

/// A whole deployment's configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    /// The hot tier's connection.
    #[serde(default)]
    pub hot: HotSettings,
    /// The cold tier's catalog and warehouse.
    #[serde(default)]
    pub cold: ColdSettings,
    /// The subject registry, for a deployment whose tables declare a
    /// `subject_column`.
    #[serde(default)]
    pub privacy: PrivacySettings,
    /// One entry per managed table.
    #[serde(default)]
    pub tables: Vec<TableSettings>,
}

impl Settings {
    /// Parse TOML, interpolating `${VAR}` from the environment.
    pub fn from_toml(text: &str) -> Result<Self> {
        // The message and the line, never the rendered error: that quotes the
        // offending source line, which may hold a credential written in place.
        let mut table: toml::Table = toml::from_str(text).map_err(|e| {
            let line = e
                .span()
                .and_then(|span| text.get(..span.start))
                .map(|before| format!(" at line {}", before.matches('\n').count() + 1))
                .unwrap_or_default();
            Error::config(format!(
                "invalid meterstore configuration{line}: {}",
                e.message()
            ))
        })?;
        let mut resolved = Vec::new();
        for value in table.iter_mut().map(|(_, value)| value) {
            interpolate(value, &mut resolved)?;
        }
        Self::deserialize(table).map_err(|e| {
            Error::config(format!(
                "invalid meterstore configuration: {}",
                without_resolved(e.to_string().trim(), &resolved)
            ))
        })
    }

    /// Read and parse a configuration file.
    pub fn from_path(path: impl AsRef<std::path::Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .map_err(|e| Error::config(format!("cannot read {}: {e}", path.display())))?;
        Self::from_toml(&text)
    }

    /// Render back to TOML.
    ///
    /// Round-trips, so a deployment can normalise a hand-written file — and so a
    /// test can assert the parse did not quietly drop a setting.
    ///
    /// # It writes the secrets in the clear
    ///
    /// [`from_toml`](Self::from_toml) interpolates `${VAR}` **before** parsing,
    /// so what a `Settings` holds is the resolved value: the output carries the
    /// connection URL with its password and the `[privacy]` suppression key,
    /// not the placeholders the file was written with. That is what "round-trips"
    /// has to mean for the claim above to hold — a renderer that wrote `${VAR}`
    /// back would be rendering a file it never parsed.
    ///
    /// The redaction this crate does apply is on [`Debug`], which is where a
    /// configuration reaches a log by accident. This is a deliberate call, so
    /// treat its output as a secret: never log it, and write it where the
    /// original file would go.
    pub fn to_toml(&self) -> Result<String> {
        toml::to_string_pretty(self)
            .map_err(|e| Error::config(format!("cannot render configuration: {e}")))
    }

    /// Validate every table, in declaration order.
    ///
    /// Runs the full cross-field validation, so a file whose `settlement_lag`
    /// is shorter than its `archival_step` fails here rather than stranding
    /// corrections below the watermark in production.
    pub fn validate(&self) -> Result<Vec<crate::config::ValidatedTableConfig>> {
        if self.tables.is_empty() {
            return Err(Error::config(
                "no [[tables]] declared: a store with no table has nothing to archive or query",
            ));
        }
        // `[privacy]` is a table setting one level up: it is only ever consulted
        // because a table declared a `subject_column`, and a key too short to be
        // safe has to fail where `meterstore check` runs rather than at the first
        // process start — which is a deploy, not a CI step.
        self.privacy.validate()?;
        self.tables.iter().map(TableSettings::validate).collect()
    }

    /// Validate the tables **and** the `[hot]` and `[cold]` sections.
    ///
    /// [`validate`](Self::validate) checks only the tables, which is what a
    /// caller wiring the tiers by hand needs; this is what
    /// [`connect`](Self::connect) needs, and runs first.
    ///
    /// Separate rather than folded in, because a deployment may legitimately
    /// bring its own catalogue (`IcebergCold` takes any `Arc<dyn Catalog>`) and
    /// leave `[cold]` empty. Insisting on it in `validate` would refuse a file
    /// that is complete for the way it is used.
    pub fn validate_all(&self) -> Result<Vec<crate::config::ValidatedTableConfig>> {
        self.hot.validate()?;
        self.cold.validate()?;
        self.validate()
    }

    /// Build both tiers and every table from the file.
    ///
    /// Returns the connection pool as well, because an application almost always
    /// has its own use for it — the subject registry takes one, and so does
    /// whatever else the service keeps in the same database.
    ///
    /// # It stops at the tiers
    ///
    /// A [`MeterStore`](crate::MeterStore) needs a cold *table provider*, which
    /// needs the cold table to exist — and whether a deployment wants one store
    /// or a [`MeterCatalog`](crate::MeterCatalog) over all its tables is not
    /// something a configuration file decides. [`Deployment::store`] and
    /// [`Deployment::catalog`] are those two answers; this is what they are both
    /// built from, and what a deployment assembling its own takes instead.
    pub async fn connect(&self) -> Result<Deployment> {
        let tables = self.validate_all()?;
        let database = self.hot.connect().await?;
        let cold = self.cold.build().await?;
        // One registry for the deployment, not one per table: the mapping lives
        // in a single `meterstore_subject_map` keyed by namespace, ID and epoch, and
        // that is what makes one erasure reach every table that registered the
        // same subject. Built where a table asks for it — and where the database
        // already holds a mapping, because a deployment that has stopped
        // declaring subject columns still owes the retention sweep for every
        // row it wrote.
        let declares = tables
            .iter()
            .any(|t| crate::config::ValidatedTableConfig::subject_column(t).is_some());
        let registry = match declares || subject_map_exists(database.pool()).await? {
            true => Some(self.privacy.registry(database.clone())?),
            false => None,
        };
        Ok(Deployment {
            hot: std::sync::Arc::new(self.hot.hot(database.clone())),
            database,
            cold,
            registry,
            tables,
        })
    }

    /// The single table's validated configuration.
    ///
    /// Convenience for the common deployment, which manages one table. Errors
    /// when the file declares several, rather than silently picking the first.
    pub fn single_table(&self) -> Result<crate::config::ValidatedTableConfig> {
        match self.tables.as_slice() {
            [one] => one.validate(),
            [] => Err(Error::config("no [[tables]] declared")),
            many => Err(Error::config(format!(
                "{} tables declared; use Settings::validate to get all of them",
                many.len()
            ))),
        }
    }
}

/// The subject registry a deployment's `subject_column` resolves against.
///
/// Present because a table declaring a `subject_column` and no registry is a
/// column of strings nobody can resolve, which
/// [`MeterStoreBuilder::build`](crate::MeterStoreBuilder) refuses — so without
/// this section a `subject_column` in a file is a setting no deployment can
/// start with. The registry itself needs nothing but the pool the hot tier
/// already has; the one thing a file has to supply is the suppression key.
///
/// `Debug` is hand-written rather than derived, for the reason
/// [`HotSettings`]'s is: this carries a secret and configuration is exactly what
/// a service dumps into its startup log.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrivacySettings {
    /// Stable, non-personal namespace for all subject operations. Defaults to `default`.
    #[serde(default)]
    pub registry_namespace: Option<String>,

    /// Key for the **suppression list**, at least 32 bytes. `${VAR}` is
    /// interpolated from the environment, which is where it belongs.
    ///
    /// Without it erasure works and does not *stay* worked: once the mapping is
    /// deleted nothing distinguishes an erased identifier from one never seen,
    /// so a pipeline replaying old messages registers a fresh reference and
    /// silently re-links the subject. That is every deployment fed by a message
    /// broker, which is every deployment fed by MaKo.
    ///
    /// Optional rather than required, because the key must **outlive every
    /// erasure** and is not recoverable from the database. A deployment that
    /// cannot yet hold one securely is better off knowing suppression is off
    /// than inventing a key it will lose — losing it exposes nothing and
    /// disables suppression for every subject it covered, permanently. The
    /// trail can say how many, since each tombstone names its key, but being
    /// told is not being protected.
    ///
    /// See [`SubjectRegistry::with_erasure_secret`](crate::SubjectRegistry::with_erasure_secret).
    #[serde(default)]
    pub erasure_secret: Option<String>,

    /// Retired keys: they no longer write tombstones and must still recognise
    /// the ones they wrote.
    ///
    /// A tombstone is `HMAC(key, identifier)` and the identifier was destroyed in
    /// the same transaction that wrote it, so it can never be re-keyed. Replacing
    /// `erasure_secret` without listing the old key here silently stops every
    /// erasure recorded before the change from being recognised, and
    /// re-registration re-opens for all of them at once. Nothing refuses it;
    /// [`SubjectRegistry::orphaned_suppressions`](crate::SubjectRegistry::orphaned_suppressions)
    /// and a startup warning report it.
    ///
    /// So rotation is *additive*: move the outgoing key here and put the new one
    /// in `erasure_secret`. A key stays here for as long as the erasures it
    /// recorded must stay suppressed, which for an Article 17 erasure is
    /// indefinitely. Each is subject to the same length floor, because it is the
    /// **older** tombstones a retired key covers.
    ///
    /// ```toml
    /// [privacy]
    /// erasure_secret = "${METERSTORE_ERASURE_SECRET}"
    /// retired_erasure_secrets = ["${METERSTORE_ERASURE_SECRET_2025}"]
    /// ```
    #[serde(default)]
    pub retired_erasure_secrets: Vec<String>,

    /// Statements an Article 17 erasure also runs, in the transaction that
    /// destroys the mapping, with the erased subject reference bound as `$1`,
    /// the natural identifier it mapped as `$2` and the namespace as `$3`.
    ///
    /// Where the application's own tables hold rows a request must reach —
    /// billing periods, substitute-value logs — so they go with the mapping or
    /// not at all. See [`ErasureCascade`](crate::ErasureCascade).
    ///
    /// ```toml
    /// [privacy]
    /// erasure_cascade = ["DELETE FROM billing_periods WHERE subject_ref = $1"]
    /// ```
    #[serde(default)]
    pub erasure_cascade: Vec<String>,
}

impl std::fmt::Debug for PrivacySettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PrivacySettings")
            .field("registry_namespace", &self.registry_namespace)
            .field(
                "erasure_secret",
                &self.erasure_secret.as_ref().map(|_| "***"),
            )
            .field(
                "retired_erasure_secrets",
                &self.retired_erasure_secrets.len(),
            )
            .field("erasure_cascade", &self.erasure_cascade)
            .finish()
    }
}

impl PrivacySettings {
    /// The registry these settings describe, over `database`.
    ///
    /// The hot tier's [`Database`](crate::Database), deliberately: erasure needs
    /// storage where deletion is real, and the mapping belongs in the database
    /// that holds the rows it pseudonymises.
    pub fn registry(&self, database: crate::Database) -> Result<crate::erasure::SubjectRegistry> {
        // Checked here as well as at `meterstore check`, so a caller building a
        // registry straight from a file gets the message that names the setting
        // rather than the one that names a ring position.
        self.validate()?;
        let registry = match &self.erasure_secret {
            // Retired keys without a current one would be a ring that cannot
            // write — caught by `validate`, so reaching here means suppression
            // is genuinely off.
            None => crate::erasure::SubjectRegistry::new(database),
            Some(secret) => {
                // The current key first: it is the one new tombstones are
                // written under, and the rest are read-only.
                let mut ring: Vec<&[u8]> = vec![secret.as_bytes()];
                ring.extend(self.retired_erasure_secrets.iter().map(String::as_bytes));
                crate::erasure::SubjectRegistry::with_erasure_keys(database, &ring)?
            }
        };
        let registry = match &self.registry_namespace {
            Some(name) => registry.with_namespace(name)?,
            None => registry,
        };
        self.erasure_cascade
            .iter()
            .try_fold(registry, |registry, statement| {
                Ok(registry.with_cascade(crate::ErasureCascade::new(statement.as_str())?))
            })
    }

    /// Whatever can be checked without a database.
    ///
    /// Which is the key's length, and it is the setting worth checking early: a
    /// key too short to resist a brute-force turns the suppression list into the
    /// thing it exists to prevent, and discovering that at the first process
    /// start means discovering it in a deploy rather than in CI.
    pub fn validate(&self) -> Result<()> {
        if let Some(name) = &self.registry_namespace {
            crate::erasure::check_namespace(name)?;
        }
        for statement in &self.erasure_cascade {
            crate::ErasureCascade::new(statement.as_str())?;
        }
        let Some(secret) = &self.erasure_secret else {
            // A ring of retired keys with nothing to write with enforces the
            // list it looks configured for and records no new tombstone, which
            // is the shape of a botched rotation: the outgoing key was moved and
            // the incoming one never arrived.
            if !self.retired_erasure_secrets.is_empty() {
                return Err(Error::config(
                    "[privacy] retired_erasure_secrets is set but erasure_secret is \
                     not: retired keys only recognise tombstones already written, so \
                     as configured every erasure from now on records nothing and \
                     re-registration is silently allowed. Set erasure_secret to the \
                     key that should be writing",
                ));
            }
            return Ok(());
        };
        for (label, key) in std::iter::once(("erasure_secret".to_string(), secret)).chain(
            self.retired_erasure_secrets
                .iter()
                .enumerate()
                .map(|(i, k)| (format!("retired_erasure_secrets[{i}]"), k)),
        ) {
            if key.len() < crate::erasure::MIN_ERASURE_SECRET_BYTES {
                return Err(Error::config(format!(
                    "[privacy] {label} is {} bytes and must be at least {} bytes: a \
                     shorter key can be brute-forced, and the suppression list would \
                     then leak the identifiers it exists to forget",
                    key.len(),
                    crate::erasure::MIN_ERASURE_SECRET_BYTES,
                )));
            }
        }
        Ok(())
    }
}

/// How to reach PostgreSQL.
///
/// `Debug` is hand-written rather than derived: a connection URL carries a
/// password, and configuration is exactly what a service dumps into its startup
/// log.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HotSettings {
    /// Connection URL. `${VAR}` is interpolated from the environment.
    ///
    /// Never logged: the `Debug` impl redacts it, because a connection URL
    /// carries a password and configuration is exactly what gets dumped into a
    /// startup log.
    #[serde(default)]
    pub url: String,
    /// Pool size.
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    /// How long a DDL statement waits for a lock before giving up.
    ///
    /// Defaults to `3s`. See
    /// [`PostgresHot::ddl_lock_timeout`](crate::PostgresHot::ddl_lock_timeout)
    /// for why there is one at all: PostgreSQL grants locks in arrival order, so
    /// a statement that waits for an `ACCESS EXCLUSIVE` lock blocks every reader
    /// and writer behind it, and both of the paths that take one here run on a
    /// schedule nobody chose.
    ///
    /// `0s` disables it, which is PostgreSQL's own default and this crate's
    /// advice against.
    #[serde(default = "default_ddl_lock_timeout")]
    pub ddl_lock_timeout: HumanDuration,
}

impl HotSettings {
    /// Refuse a section that names no database.
    ///
    /// So that a missing `url` is a configuration error naming the setting,
    /// rather than sqlx's opinion of a relative URL at the first connection.
    pub fn validate(&self) -> Result<()> {
        if self.url.trim().is_empty() {
            return Err(Error::config(
                "[hot] url is empty: the hot tier is PostgreSQL and there is nothing to \
                 connect to. Set it, or use ${DATABASE_URL} to take it from the \
                 environment",
            ));
        }
        if self.max_connections < 2 {
            return Err(Error::config(format!(
                "[hot] max_connections is {}: archival and a cold correction each hold one \
                 connection for their lease and work on a second, so fewer than 2 wait \
                 for themselves",
                self.max_connections,
            )));
        }
        self.tls_url().map(|_| ())
    }

    /// The URL with the `sslmode` this crate connects with — see
    /// [`require_tls`](crate::tls::require_tls) for the rule.
    fn tls_url(&self) -> Result<String> {
        crate::tls::require_tls(&self.url, std::env::var("PGSSLMODE").ok().as_deref())
    }

    /// Build the hot tier this section describes, over a [`Database`].
    ///
    /// Separate from [`connect`](Self::connect) so one [`Database`] can serve
    /// the hot tier and the subject registry, which live in the same database.
    ///
    /// [`Database`]: crate::Database
    pub fn hot(&self, database: crate::Database) -> crate::hot::PostgresHot {
        crate::hot::PostgresHot::new(database).ddl_lock_timeout(self.ddl_lock_timeout.0)
    }

    /// Open the pool this section describes.
    pub async fn connect(&self) -> Result<crate::Database> {
        self.validate()?;
        crate::Database::connect_with(
            &self.url,
            &crate::DatabaseOptions::new().max_connections(self.max_connections),
        )
        .await
    }
}

impl Default for HotSettings {
    fn default() -> Self {
        Self {
            url: String::new(),
            max_connections: default_max_connections(),
            ddl_lock_timeout: default_ddl_lock_timeout(),
        }
    }
}

impl std::fmt::Debug for HotSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HotSettings")
            .field("url", &crate::error::redacted(&self.url))
            .field("max_connections", &self.max_connections)
            .field("ddl_lock_timeout", &self.ddl_lock_timeout)
            .finish()
    }
}

/// Matches `PostgresHot`'s own default, which is where the reasoning is.
fn default_ddl_lock_timeout() -> HumanDuration {
    HumanDuration(SignedDuration::from_secs(3))
}

const fn default_max_connections() -> u32 {
    16
}

/// Which Iceberg catalog, and where the warehouse lives.
///
/// `Debug` is hand-written for the same reason [`HotSettings`]'s is: a SQL
/// catalogue's [`uri`](Self::uri) is a PostgreSQL connection URL and therefore
/// carries a password — usually the hot tier's own, since the recommended
/// deployment puts the catalogue on the same database.
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ColdSettings {
    /// Optional PEM trust bundle for HTTPS REST requests only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<std::path::PathBuf>,
    /// `rest`, `sql` or `s3tables`.
    #[serde(default)]
    pub catalog: CatalogKind,
    /// Catalog endpoint (REST) or connection URL (SQL). Unused by `s3tables`,
    /// which is addressed entirely by the table bucket ARN in `warehouse`.
    ///
    /// Never logged in full: the `Debug` impl redacts it, because the SQL form
    /// is a connection URL and carries a password.
    #[serde(default)]
    pub uri: String,
    /// Warehouse root — `s3://…`, `gs://…`, or a local path.
    ///
    /// For `catalog = "s3tables"` this is the **table bucket ARN** instead:
    /// S3 Tables owns the object layout, so there is no warehouse URI to give.
    #[serde(default)]
    pub warehouse: String,
    /// Namespace the tables live in.
    #[serde(default = "default_namespace")]
    pub namespace: String,
    /// Target Parquet data-file size, in bytes.
    ///
    /// A cold-tier setting rather than a table one: it belongs to the object the
    /// Parquet writer lives in.
    #[serde(default = "default_file_target_bytes")]
    pub file_target_bytes: usize,
    /// Upper bound on the SQL catalogue's own metadata connection pool.
    ///
    /// Ignored by a REST catalogue, which opens no database of its own.
    #[serde(default = "default_metadata_pool")]
    pub metadata_pool_max_connections: u32,
    /// Object-store region, for an S3-family warehouse.
    ///
    /// Only the **non-secret** half of [`WarehouseAuth`] is expressible here.
    /// Keys are deliberately absent: the platform credential chain — environment,
    /// instance role, IRSA — is the recommended path, and a secret in a
    /// configuration file is a secret in a log. A deployment that genuinely needs
    /// explicit keys builds the tier from [`IcebergSqlCatalog`] directly.
    ///
    /// [`WarehouseAuth`]: crate::cold::WarehouseAuth
    /// [`IcebergSqlCatalog`]: crate::cold::IcebergSqlCatalog
    #[serde(default)]
    pub region: Option<String>,
    /// S3-compatible endpoint override — MinIO, Ceph, R2, LocalStack.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Properties handed to the REST client verbatim, its credentials among
    /// them: `token`, or `credential` with `oauth2-server-uri` and `scope`.
    ///
    /// Take a secret from the environment, as `"${CATALOG_CREDENTIAL}"`. The
    /// `Debug` impl prints the names and no value.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub properties: std::collections::BTreeMap<String, String>,
}

impl std::fmt::Debug for ColdSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColdSettings")
            .field("catalog", &self.catalog)
            .field("uri", &crate::error::redacted(&self.uri))
            // The warehouse names a bucket rather than carrying a credential, so
            // it stays legible — it is the field an operator reads this for.
            .field("warehouse", &self.warehouse)
            .field("namespace", &self.namespace)
            .field("file_target_bytes", &self.file_target_bytes)
            .field(
                "metadata_pool_max_connections",
                &self.metadata_pool_max_connections,
            )
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("properties", &self.properties.keys())
            .finish()
    }
}

const fn default_file_target_bytes() -> usize {
    crate::config::defaults::TARGET_FILE_SIZE
}

const fn default_metadata_pool() -> u32 {
    4
}

fn default_namespace() -> String {
    "metering".to_string()
}

impl ColdSettings {
    /// Refuse a section that cannot build a catalogue.
    ///
    /// Each refusal names the setting, so a `[cold]` naming no warehouse — or a
    /// scheme this build did not compile in — fails here rather than as an
    /// obscure failure at the first commit.
    pub fn validate(&self) -> Result<()> {
        // No warehouse is a decision, so a location given beside it is a
        // contradiction rather than something to ignore: the operator meant one
        // of the two.
        if self.catalog == CatalogKind::None {
            if !self.uri.trim().is_empty() || !self.warehouse.trim().is_empty() {
                return Err(Error::config(
                    "[cold] catalog = \"none\" runs on PostgreSQL alone, but uri or warehouse \
                     is set: remove them, or name the catalogue they belong to",
                ));
            }
            return Ok(());
        }
        // S3 Tables is addressed by one ARN and nothing else: the table bucket is
        // the warehouse, and the AWS SDK resolves both the endpoint and the
        // credentials. Asking it for a `uri` would be asking for a value with
        // nowhere to go.
        if self.catalog != CatalogKind::S3Tables && self.uri.trim().is_empty() {
            return Err(Error::config(match self.catalog {
                CatalogKind::Rest => {
                    "[cold] uri is empty: a REST catalog is reached by its \
                     endpoint and there is nothing to reach"
                }
                CatalogKind::Sql => {
                    "[cold] uri is empty: a SQL catalog keeps its metadata in \
                     PostgreSQL and there is no database named. It is normally the same URL \
                     as [hot] url"
                }
                CatalogKind::S3Tables | CatalogKind::None => {
                    unreachable!("excluded by the guards above")
                }
            }));
        }
        if self.warehouse.trim().is_empty() {
            return Err(Error::config(if self.catalog == CatalogKind::S3Tables {
                "[cold] warehouse is empty: S3 Tables names its table bucket by ARN — \
                 arn:aws:s3tables:<region>:<account>:bucket/<name>"
            } else {
                "[cold] warehouse is empty: the catalog holds metadata, and the data files \
                 need somewhere to live — file://, memory://, s3://, gs:// or abfss://"
            }));
        }
        if self.namespace.trim().is_empty() {
            return Err(Error::config("[cold] namespace must not be empty"));
        }
        if self.file_target_bytes == 0 {
            return Err(Error::config(
                "[cold] file_target_bytes is 0: the writer would roll a file per row",
            ));
        }
        if self.metadata_pool_max_connections == 0 && self.catalog == CatalogKind::Sql {
            return Err(Error::config(
                "[cold] metadata_pool_max_connections is 0: the SQL catalog could open no \
                 connection and every table load would block",
            ));
        }
        // A catalogue whose feature was not compiled in is a configuration error,
        // and `meterstore check` is where a deployment expects to be told: it
        // promises to validate without connecting, so answering "valid" for a
        // file that cannot open a cold tier would be a lie.
        self.catalog.require_compiled_in()?;
        if self.catalog != CatalogKind::Rest && self.ca_file.is_some() {
            return Err(Error::config(
                "[cold] ca_file is for REST only. For PostgreSQL use sslrootcert in the URL",
            ));
        }
        if self.catalog != CatalogKind::Rest && !self.properties.is_empty() {
            return Err(Error::config(
                "[cold.properties] is for REST only: they are handed to the REST client",
            ));
        }
        if let Some(key) = ["uri", "warehouse"]
            .into_iter()
            .find(|key| self.properties.contains_key(*key))
        {
            return Err(Error::config(format!(
                "[cold.properties] {key} has a setting of its own: use [cold] {key}"
            )));
        }
        #[cfg(feature = "rest-catalog")]
        if self.catalog == CatalogKind::Rest {
            crate::cold::catalog::validate_rest_endpoint(&self.uri)?;
            if let Some(path) = &self.ca_file {
                crate::cold::catalog::rest_roots(path)?;
            }
        }

        // The scheme decides the object-store backend, and a backend whose
        // feature was not compiled in is a configuration error rather than a
        // silent fallback to local disk. Asked here so it fails at validation
        // rather than at the first commit.
        // Skipped for S3 Tables: `warehouse` is an ARN there, not a URI with a
        // scheme naming an object-store backend. The catalogue owns the layout.
        if self.catalog != CatalogKind::S3Tables {
            crate::cold::catalog::warehouse_factory(&self.warehouse)?;
        }
        // A SQL catalogue is a PostgreSQL connection, under the same TLS rule as
        // `[hot] url` — refused here, at validation, not first at the build.
        if self.catalog == CatalogKind::Sql {
            crate::tls::require_tls(&self.uri, std::env::var("PGSSLMODE").ok().as_deref())
                .map_err(|e| Error::config(format!("[cold] uri: {e}")))?;
        }
        Ok(())
    }

    /// The non-secret half, which is all a file states — see [`region`](Self::region).
    #[cfg(any(feature = "sql-catalog", feature = "rest-catalog"))]
    fn warehouse_auth(&self) -> crate::cold::WarehouseAuth {
        crate::cold::WarehouseAuth {
            region: self.region.clone(),
            endpoint: self.endpoint.clone(),
            access_key_id: None,
            secret_access_key: None,
        }
    }

    /// Build the cold tier this section describes, or `None` for
    /// `catalog = "none"`.
    pub async fn build(&self) -> Result<Option<crate::cold::ColdTier>> {
        self.validate()?;
        let tier = match self.catalog {
            CatalogKind::None => return Ok(None),
            #[cfg(feature = "sql-catalog")]
            CatalogKind::Sql => {
                crate::cold::IcebergSqlCatalog {
                    database_url: &self.uri,
                    warehouse_uri: &self.warehouse,
                    catalog_name: "meterstore",
                    namespace: &self.namespace,
                    file_target_bytes: self.file_target_bytes,
                    metadata_pool_max_connections: self.metadata_pool_max_connections,
                    auth: &self.warehouse_auth(),
                }
                .build()
                .await
            }
            #[cfg(feature = "rest-catalog")]
            CatalogKind::Rest => {
                crate::cold::IcebergRestCatalog {
                    ca_file: self.ca_file.as_deref(),
                    uri: &self.uri,
                    warehouse_uri: &self.warehouse,
                    namespace: &self.namespace,
                    file_target_bytes: self.file_target_bytes,
                    auth: self.warehouse_auth(),
                    props: self.properties.clone().into_iter().collect(),
                }
                .build()
                .await
            }
            #[cfg(not(feature = "rest-catalog"))]
            CatalogKind::Rest => Err(self.catalog.require_compiled_in().unwrap_err()),
            #[cfg(not(feature = "sql-catalog"))]
            CatalogKind::Sql => Err(self.catalog.require_compiled_in().unwrap_err()),
            #[cfg(feature = "s3tables")]
            CatalogKind::S3Tables => {
                crate::cold::S3TablesCatalog {
                    table_bucket_arn: &self.warehouse,
                    namespace: &self.namespace,
                    file_target_bytes: self.file_target_bytes,
                    endpoint_url: self.endpoint.as_deref(),
                    region: self.region.as_deref(),
                }
                .build()
                .await
            }
            #[cfg(not(feature = "s3tables"))]
            CatalogKind::S3Tables => Err(self.catalog.require_compiled_in().unwrap_err()),
        };
        tier.map(Some)
    }
}

/// Both tiers and every table, built from one configuration file.
///
/// What [`Settings::connect`] returns. Deliberately not a
/// [`MeterStore`](crate::MeterStore): that needs a cold table provider, which
/// needs the table to exist, and a deployment with several tables wants a
/// [`MeterCatalog`](crate::MeterCatalog) rather than N stores.
pub struct Deployment {
    /// The hot tier, ready for `MeterStoreBuilder::hot`.
    pub hot: std::sync::Arc<crate::hot::PostgresHot>,
    /// The store's connection pool, shared by the hot tier and the subject
    /// registry. An application's own tables use a pool of its own.
    pub database: crate::Database,
    /// The cold tier, and the catalogue façade over it; `None` for
    /// `[cold] catalog = "none"`, a deployment on PostgreSQL alone.
    pub cold: Option<crate::cold::ColdTier>,
    /// The configured registry, present when a table declares a
    /// `subject_column` or the database contains the subject map.
    ///
    /// Tables registering the same identifier and epoch in this namespace share a
    /// [`SubjectRef`](crate::SubjectRef), and a single erasure unlinks both.
    pub registry: Option<crate::erasure::SubjectRegistry>,
    /// Every table the file declares, validated, in declaration order.
    pub tables: Vec<crate::config::ValidatedTableConfig>,
}

impl Deployment {
    /// [`StoreAdmin::purge_table`](crate::StoreAdmin::purge_table) for a table
    /// this file declares, whatever is left of it.
    ///
    /// Opens no store, because opening one needs the table in both tiers: a
    /// purge that destroyed the cold half and then failed is finished by
    /// running this again.
    pub async fn purge_table(&self, table: &str, confirm: &str) -> Result<()> {
        // By either of its names, as `MeterCatalog::table` finds one.
        let Some(declared) = self
            .tables
            .iter()
            .find(|t| t.name() == table || crate::session::store::resolved_name(t.name()) == table)
        else {
            return Err(Error::config(format!(
                "no table named {table:?} is configured; this deployment has {}",
                self.tables
                    .iter()
                    .map(crate::config::ValidatedTableConfig::name)
                    .collect::<Vec<_>>()
                    .join(", "),
            )));
        };
        let cold = self.cold.as_ref().map(crate::cold::ColdTier::cold);
        crate::session::store::purge_table(
            self.hot.as_ref(),
            cold.as_deref().map(|cold| cold as &dyn crate::ColdStore),
            declared.name(),
            confirm,
        )
        .await
    }

    /// A builder for one declared table, with both tiers already wired.
    ///
    /// The cold table is created first, because a
    /// [`TableProvider`](datafusion::catalog::TableProvider) cannot be opened
    /// over a table the catalogue does not hold yet — which is the one step that
    /// makes this more than field access, and the reason
    /// [`connect`](Settings::connect) stops short of it.
    ///
    /// Returned as a builder rather than a store so a caller can still add what
    /// a file cannot name: a [`SubjectRegistry`](crate::SubjectRegistry), a
    /// [`ReadMode`](crate::ReadMode), a session it already owns.
    pub async fn table(
        &self,
        config: crate::config::ValidatedTableConfig,
    ) -> Result<crate::MeterStoreBuilder> {
        self.builder(config, Creation::Create).await
    }

    /// [`table`](Self::table) over a table that must already exist.
    ///
    /// Runs no DDL, so it works on a role that may only read. A missing cold
    /// table is a configuration error naming `meterstore create`.
    pub async fn open_table(
        &self,
        config: crate::config::ValidatedTableConfig,
    ) -> Result<crate::MeterStoreBuilder> {
        self.builder(config, Creation::Existing).await
    }

    async fn builder(
        &self,
        config: crate::config::ValidatedTableConfig,
        creation: Creation,
    ) -> Result<crate::MeterStoreBuilder> {
        use crate::tiering::ColdStore as _;

        let Some(tier) = &self.cold else {
            // PostgreSQL alone: nothing in a catalogue to find or create, so
            // the hot table is what `open` must find, or the first query would
            // fail on a relation that does not exist rather than say why.
            if creation == Creation::Existing
                && !table_exists(self.database.pool(), config.name()).await?
            {
                return Err(not_created(config.name()));
            }
            return Ok(self.with_registry(
                crate::MeterStore::builder()
                    .hot(self.hot.clone() as std::sync::Arc<dyn crate::HotStore>)
                    .without_warehouse(),
                config,
            ));
        };
        let cold = tier.cold();
        if creation == Creation::Existing {
            if cold.stored_schema(config.name()).await?.is_none() {
                return Err(not_created(config.name()));
            }
            let provider = cold.table_provider(config.name()).await?;
            return Ok(self.with_registry(
                crate::MeterStore::builder()
                    .hot(self.hot.clone() as std::sync::Arc<dyn crate::HotStore>)
                    .cold(cold as std::sync::Arc<dyn crate::ColdStore>, provider),
                config,
            ));
        }
        // **With the declared columns, never bare.** The bare constructor would
        // create the table with the core schema and the default partition spec,
        // and a deployment declaring identity columns would then find its own
        // `create_tables` refusing the table this call had just made for it: the
        // identity columns are the *leading partition fields*, so getting them
        // wrong is not a difference a later call can reconcile.
        cold.create_tables(&config).await?;
        let provider = cold.table_provider(config.name()).await?;
        Ok(self.with_registry(
            crate::MeterStore::builder()
                .hot(self.hot.clone() as std::sync::Arc<dyn crate::HotStore>)
                .cold(cold as std::sync::Arc<dyn crate::ColdStore>, provider),
            config,
        ))
    }

    fn with_registry(
        &self,
        mut builder: crate::MeterStoreBuilder,
        config: crate::config::ValidatedTableConfig,
    ) -> crate::MeterStoreBuilder {
        // Only where the table asks for it. Attaching a registry to a table that
        // declares no subject column would create the registry's two tables in a
        // database that has no use for them, and `subject_registry()` would then
        // report a mapping this table stores no reference to.
        if config.subject_column().is_some()
            && let Some(registry) = &self.registry
        {
            builder = builder.subject_registry(registry.clone());
        }
        builder.table(config)
    }

    /// Build a store over the **one** table the file declares.
    ///
    /// Errors when it declares several, rather than silently picking one — use
    /// [`catalog`](Self::catalog) for those, which is what makes a statement able
    /// to mention both.
    ///
    /// Creates the hot and cold tables as a side effect, exactly as
    /// [`StoreAdmin::create_tables`](crate::StoreAdmin::create_tables) does, so
    /// a fresh deployment is one call from usable.
    pub async fn store(&self) -> Result<crate::MeterStore> {
        let config = match self.tables.as_slice() {
            [one] => one.clone(),
            [] => return Err(Error::config("no [[tables]] declared")),
            many => {
                return Err(Error::config(format!(
                    "{} tables are declared ({}), so there is no single store to build. \
                     Use Deployment::catalog, which puts them in one session and lets a \
                     statement mention more than one",
                    many.len(),
                    many.iter()
                        .map(crate::config::ValidatedTableConfig::name)
                        .collect::<Vec<_>>()
                        .join(", "),
                )));
            }
        };
        let store = self.table(config).await?.build().await?;
        store.admin().create_tables().await?;
        Ok(store)
    }

    /// Build a catalog over **every** table the file declares.
    ///
    /// One DataFusion session across all of them, so a statement can join two
    /// streams — and one maintenance schedule, while each table keeps its own
    /// watermark, archiver and lease.
    ///
    /// Creates every table's hot and cold relations as a side effect.
    pub async fn catalog(&self) -> Result<crate::MeterCatalog> {
        let mut builder = crate::MeterCatalog::builder();
        for config in &self.tables {
            builder = builder.table(self.table(config.clone()).await?);
        }
        if let Some(registry) = &self.registry {
            builder = builder.subject_registry(registry.clone());
        }
        let catalog = builder.build().await?;
        catalog.create_tables().await?;
        Ok(catalog)
    }

    /// A catalog over every declared table, **creating nothing**.
    ///
    /// What a reading caller wants: no DDL, so a read-only role can open it,
    /// and a table missing from the deployment is an error naming
    /// `meterstore create` rather than created as a side effect of a query.
    pub async fn open(&self) -> Result<crate::MeterCatalog> {
        let mut builder = crate::MeterCatalog::builder();
        for config in &self.tables {
            builder = builder.table(self.open_table(config.clone()).await?);
        }
        if let Some(registry) = &self.registry {
            builder = builder.subject_registry(registry.clone());
        }
        builder.build().await
    }
}

fn not_created(table: &str) -> Error {
    Error::config(format!(
        "table {table} does not exist yet: run `meterstore create` (or \
         Deployment::store) once, with a role that may create tables"
    ))
}

/// Whether the hot tier's parent table exists in this database.
async fn table_exists(pool: &sqlx::PgPool, table: &str) -> Result<bool> {
    sqlx::query_scalar::<_, bool>("SELECT to_regclass(quote_ident($1)) IS NOT NULL")
        .bind(table)
        .fetch_one(pool)
        .await
        .map_err(|e| crate::error::Error::Storage(e.to_string()))
}

/// Whether the deployment's subject map exists in this database.
async fn subject_map_exists(pool: &sqlx::PgPool) -> Result<bool> {
    sqlx::query_scalar::<_, bool>("SELECT to_regclass('meterstore_subject_map') IS NOT NULL")
        .fetch_one(pool)
        .await
        .map_err(|e| crate::error::Error::Storage(e.to_string()))
}

/// Whether opening a table may create it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Creation {
    Create,
    Existing,
}

impl std::fmt::Debug for Deployment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Deployment")
            .field(
                "tables",
                &self
                    .tables
                    .iter()
                    .map(crate::config::ValidatedTableConfig::name)
                    .collect::<Vec<_>>(),
            )
            // Whether a registry exists and whether it suppresses
            // re-registration, and nothing more: `SubjectRegistry`'s own `Debug`
            // reports the second as a boolean and redacts the key. Both are
            // worth having in a startup line — suppression being off is the
            // configuration mistake this crate cannot detect at runtime.
            .field("subject_registry", &self.registry)
            .finish_non_exhaustive()
    }
}

/// The catalog implementations this crate can drive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CatalogKind {
    /// Iceberg REST catalog. Every engine speaks it, so nothing extra is needed
    /// for external access.
    #[default]
    Rest,
    /// PostgreSQL-backed SQL catalog. External engines need the JDBC catalog
    /// implementation, which support for is uneven.
    Sql,
    /// AWS S3 Tables. The table bucket *is* the warehouse, so `warehouse` holds
    /// its ARN and `uri` is unused — Athena, EMR and Glue already know it.
    #[serde(rename = "s3tables")]
    S3Tables,
    /// No warehouse: the store runs on PostgreSQL alone, and archival refuses.
    /// Leave `uri` and `warehouse` empty. See
    /// [`NoWarehouse`](crate::cold::NoWarehouse).
    None,
}

impl CatalogKind {
    /// The cargo feature this kind needs.
    pub const fn feature(self) -> &'static str {
        match self {
            Self::Rest => "rest-catalog",
            Self::Sql => "sql-catalog",
            Self::S3Tables => "s3tables",
            Self::None => "",
        }
    }

    /// Whether this build can construct this kind.
    pub const fn is_compiled_in(self) -> bool {
        match self {
            Self::Rest => cfg!(feature = "rest-catalog"),
            Self::Sql => cfg!(feature = "sql-catalog"),
            Self::S3Tables => cfg!(feature = "s3tables"),
            Self::None => true,
        }
    }

    /// Refuse a kind this build cannot construct.
    ///
    /// One place, so validation and construction cannot come to different
    /// answers — the failure that would otherwise let `meterstore check` pass a
    /// file the first connect refuses.
    fn require_compiled_in(self) -> Result<()> {
        if self.is_compiled_in() {
            return Ok(());
        }
        Err(Error::config(format!(
            "[cold] catalog = \"{}\" needs the meterstore `{}` feature, which was not \
             compiled in",
            match self {
                Self::Rest => "rest",
                Self::Sql => "sql",
                Self::S3Tables => "s3tables",
                Self::None => "none",
            },
            self.feature(),
        )))
    }
}

/// One managed table.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableSettings {
    /// Physical table name.
    pub name: String,
    /// Fractional decimal places in the native measurement value (0–18, default 6).
    #[serde(default = "default_value_scale")]
    pub value_scale: i8,
    /// What a row's timestamps mean: `"interval"` (a Lastgang) or `"point"` (a
    /// Zählerstandsgang).
    ///
    /// Defaults to `"interval"`. The two are never one table: `value` is energy
    /// over a span on one and a cumulative register reading on the other, so
    /// summing them together produces a number with no meaning that looks
    /// exactly like a consumption total.
    #[serde(default)]
    pub time_model: crate::config::TimeModel,
    /// Reject batches spanning the tiering watermark before publishing any row.
    #[serde(default)]
    pub require_single_tier: bool,
    /// Native terms to compare on same-version replay. Span applies to interval tables.
    #[serde(default)]
    pub assert_on: Vec<crate::config::ReplayField>,
    /// Whether the Messlokation is part of what identifies a reading.
    ///
    /// Omitted, it follows `time_model`: on for `"point"`, off for
    /// `"interval"`. A register belongs to a meter and a load profile belongs to
    /// a market location, and a Marktlokation may be measured by several
    /// Messlokationen — so setting this wrongly on a Zählerstandsgang means two
    /// meters' registers share a merge key.
    #[serde(default)]
    pub identify_by_melo: Option<bool>,
    /// Hot-tier layout.
    #[serde(default)]
    pub hot: TableHotSettings,
    /// Archival cadence and sizing.
    #[serde(default)]
    pub archival: ArchivalSettings,
    /// Snapshot retention.
    #[serde(default)]
    pub maintenance: MaintenanceSettings,
    /// Columns beyond the core schema.
    ///
    /// The `identity` flag is the load-bearing one: an identity column joins the
    /// merge key, so two rows differing in it are different readings. A tenant
    /// discriminator declared as an attribute instead would let one tenant's
    /// correction supersede another's reading.
    #[serde(default)]
    pub extra_columns: Vec<ExtraColumn>,
    /// The column holding pseudonymous subject references.
    #[serde(default)]
    pub subject_column: Option<String>,
}

fn default_value_scale() -> i8 {
    crate::encode::schema::VALUE_SCALE
}

impl TableSettings {
    /// Build and validate the table configuration.
    pub fn validate(&self) -> Result<crate::config::ValidatedTableConfig> {
        let mut config = TableConfig::new(&self.name)
            .time_model(self.time_model)
            .require_single_tier(self.require_single_tier)
            .value_scale(self.value_scale)
            .partition_headroom(self.hot.partition_headroom.0)
            .archival_step(self.archival.archival_step.0)
            .settlement_lag(self.archival.settlement_lag.0)
            .reader_grace(self.archival.reader_grace.0)
            .max_pin_age(self.archival.max_pin_age.0)
            .scan_chunk_rows(self.archival.scan_chunk_rows)
            .snapshot_retention(self.maintenance.snapshot_retention.0)
            .min_snapshots_to_keep(self.maintenance.min_snapshots_to_keep);

        for &field in &self.assert_on {
            config = config.assert_on(field);
        }
        if let Some(bytes) = self.archival.declared_file_size {
            config = config.declared_file_size(bytes);
        }

        if let Some(yes) = self.identify_by_melo {
            config = config.identify_by_melo(yes);
        }

        let mut seen = BTreeMap::new();
        for column in &self.extra_columns {
            seen.insert(column.name.clone(), column.identity);
            let field = column.field()?;
            config = if column.identity {
                config.identity_column(field)
            } else if column.assertion {
                config.assertion_column(field)
            } else {
                config.attribute_column(field)
            };
        }

        if let Some(subject) = &self.subject_column {
            // Named here whether or not `extra_columns` also spells it out:
            // `TableConfig::subject_column` adopts an already-declared attribute
            // column rather than declaring a second one, so what this adds in
            // that case is the marker — and without the marker the write-path
            // check against the registry never runs.
            //
            // The identity case is caught here rather than by `build`, whose
            // message would be about a column declared twice rather than about
            // the merge key.
            if seen.get(subject) == Some(&true) {
                return Err(Error::config(format!(
                    "subject_column {subject:?} is also declared as an identity column: a \
                     pseudonymous reference must never join the merge key, or a correction \
                     derived from a re-registered reference silently fails to supersede the \
                     value it corrects"
                )));
            }
            config = config.subject_column(subject);
        }

        config.build()
    }
}

/// Hot-tier partitioning.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableHotSettings {
    /// How far ahead of the write frontier partitions are pre-created.
    #[serde(default = "default_headroom")]
    pub partition_headroom: HumanDuration,
}

impl Default for TableHotSettings {
    fn default() -> Self {
        Self {
            partition_headroom: default_headroom(),
        }
    }
}

fn default_headroom() -> HumanDuration {
    HumanDuration(crate::config::defaults::PARTITION_HEADROOM)
}

/// Archival cadence and sizing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivalSettings {
    /// How far behind wall clock archival stays. Must exceed the market's normal
    /// correction window, or a window closes while corrections are still arriving.
    #[serde(default = "default_settlement_lag")]
    pub settlement_lag: HumanDuration,
    /// Window size — **and the hot table's partition granularity**, which is the
    /// same number: a purge drops exactly one partition per archived window.
    #[serde(default = "default_archival_step")]
    pub archival_step: HumanDuration,
    /// Rows fetched per round trip when streaming a scan.
    ///
    /// The bound on archival's peak memory. Rows rather than measuring points:
    /// meters differ by orders of magnitude in how much they report, so a fixed
    /// number of *them* is a variable amount of memory.
    #[serde(default = "default_chunk")]
    pub scan_chunk_rows: usize,
    /// How long an archived partition is kept before its space is reclaimed.
    ///
    /// A query reads the tier boundary when it is *planned* and reads the tiers
    /// when it *executes*. This is the window between the two: set it above the
    /// longest query the deployment runs, or a plan made before archival can ask
    /// PostgreSQL for a range that has just left it.
    #[serde(default = "default_reader_grace")]
    pub reader_grace: HumanDuration,
    /// How long one query may hold reclamation back.
    ///
    /// A plan spanning both tiers registers the boundary it was cut at, and
    /// archival keeps what it is entitled to for as long as the registration
    /// lives. This is the cap on that: a query killed with its process never
    /// deregisters, and past this age the floor advances anyway and the
    /// over-running query fails naming the window it lost.
    #[serde(default = "default_max_pin_age")]
    pub max_pin_age: HumanDuration,
    /// The size this table's cold data files actually come out at.
    ///
    /// Published on the Iceberg table as `write.target-file-size-bytes`, which
    /// is what every compactor's "is this file small?" test is a fraction of.
    /// Unset, the tool uses Iceberg's 512 MiB default and rewrites files that
    /// are exactly the size they should be — destroying the per-file statistics
    /// merge elision is proved from.
    ///
    /// Not derivable from any other setting: it is decided by the archival
    /// window and the size of the portfolio. Archive a window and read the
    /// figure off the run, which reports it while this is unset.
    #[serde(default)]
    pub declared_file_size: Option<u64>,
}

impl Default for ArchivalSettings {
    fn default() -> Self {
        Self {
            settlement_lag: default_settlement_lag(),
            archival_step: default_archival_step(),
            scan_chunk_rows: default_chunk(),
            reader_grace: default_reader_grace(),
            max_pin_age: default_max_pin_age(),
            declared_file_size: None,
        }
    }
}

fn default_settlement_lag() -> HumanDuration {
    HumanDuration(crate::config::defaults::SETTLEMENT_LAG)
}
fn default_archival_step() -> HumanDuration {
    HumanDuration(crate::config::defaults::ARCHIVAL_STEP)
}
const fn default_chunk() -> usize {
    crate::config::defaults::SCAN_CHUNK_ROWS
}
fn default_reader_grace() -> HumanDuration {
    HumanDuration(crate::config::defaults::READER_GRACE)
}
fn default_max_pin_age() -> HumanDuration {
    HumanDuration(crate::config::defaults::MAX_PIN_AGE)
}

/// Snapshot retention.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceSettings {
    /// How long cold snapshots are kept.
    ///
    /// **Not a cleanup knob.** A snapshot is what makes a past settlement
    /// reproducible, so this decides how far back an audit can reach. The default
    /// is ten years rather than the days a general-purpose lakehouse would pick.
    #[serde(default = "default_retention")]
    pub snapshot_retention: HumanDuration,
    /// Snapshots kept regardless of age.
    #[serde(default = "default_min_snapshots")]
    pub min_snapshots_to_keep: usize,
}

impl Default for MaintenanceSettings {
    fn default() -> Self {
        Self {
            snapshot_retention: default_retention(),
            min_snapshots_to_keep: default_min_snapshots(),
        }
    }
}

fn default_retention() -> HumanDuration {
    HumanDuration(crate::config::defaults::SNAPSHOT_RETENTION)
}
const fn default_min_snapshots() -> usize {
    crate::config::defaults::MIN_SNAPSHOTS_TO_KEEP
}

/// A deployment column beyond the core schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExtraColumn {
    /// Column name.
    pub name: String,
    /// Storage type. Only `string` is supported.
    #[serde(default = "default_column_type")]
    pub r#type: String,
    /// Whether this column is part of a reading's **identity**.
    ///
    /// Identity columns join the merge key and are non-nullable. Get this wrong
    /// for a tenant discriminator and two tenants reporting the same measuring
    /// point share a merge key — a cross-tenant leak with no error anywhere.
    #[serde(default)]
    pub identity: bool,
    /// Compare this attribute on same-version retries. Mutually exclusive with `identity`.
    #[serde(default)]
    pub assertion: bool,
    /// The fixed vocabulary this column accepts, if it has one.
    ///
    /// Renders a `CHECK … IN (…)` on the hot table, exactly as
    /// [`coded_column`](crate::config::coded_column) does from Rust — an
    /// ingestion source, a delivery status, a Zählzeit. A value outside the set
    /// fails the write rather than being read back later as an unknown code.
    ///
    /// Present because this file's whole claim is that it is a front end
    /// over the *same* validated types, with no setting reachable from one and
    /// not the other.
    #[serde(default)]
    pub values: Option<Vec<String>>,
    /// The domain identifier this column's values must parse as, if any.
    ///
    /// [`checked_column`](crate::config::checked_column) from a file, taking any
    /// [`ValueCheck`](crate::config::ValueCheck) code — `"EIC"`, `"MALO"`,
    /// `"MELO"` or `"BDEW"`. A Bilanzkreis is a check-character-validated
    /// ENTSO-E code and a Lieferant a thirteen-digit Marktpartner-ID, not
    /// sixteen and thirteen arbitrary characters. Mutually exclusive with
    /// `values` — a fixed vocabulary and an open identifier scheme are two
    /// different claims about the same column.
    #[serde(default)]
    pub check: Option<String>,
}

fn default_column_type() -> String {
    "string".to_string()
}

impl ExtraColumn {
    /// The declared column as a schema field, vocabulary and all.
    ///
    /// Identity columns are non-nullable by construction: a null cannot identify
    /// a reading, and in SQL it does not compare equal to itself.
    fn field(&self) -> Result<Field> {
        if self.identity && self.assertion {
            return Err(Error::config(format!(
                "column {:?} declares both identity and assertion: choose identity to distinguish readings or assertion to check same-version retries",
                self.name
            )));
        }
        let nullable = !self.identity;

        if let Some(check) = &self.check {
            if self.values.is_some() {
                return Err(Error::config(format!(
                    "extra column {:?} declares both `values` and `check`: a closed \
                     vocabulary and an identifier scheme are two different claims about \
                     one column, and there is no order in which both can hold",
                    self.name
                )));
            }
            if self.data_type()? != DataType::Utf8 {
                return Err(Error::config(format!(
                    "extra column {:?} declares `check` but is not a string column",
                    self.name
                )));
            }
            return match crate::config::ValueCheck::from_code(check) {
                Some(scheme) => Ok(crate::config::checked_column(&self.name, scheme, nullable)),
                None => Err(Error::config(format!(
                    "extra column {:?} declares check {check:?}; the supported checks \
                     are {:?}",
                    self.name,
                    crate::config::ValueCheck::known_codes(),
                ))),
            };
        }

        let Some(values) = &self.values else {
            return Ok(Field::new(&self.name, self.data_type()?, nullable));
        };

        if self.data_type()? != DataType::Utf8 {
            return Err(Error::config(format!(
                "extra column {:?} declares `values` but is not a string column: a \
                 vocabulary is a set of codes",
                self.name
            )));
        }
        if values.is_empty() {
            return Err(Error::config(format!(
                "extra column {:?} declares an empty `values` set, which no write could \
                 satisfy; omit it to accept any string",
                self.name
            )));
        }
        // The set is rendered into a `CHECK … IN (…)` from field metadata, which
        // is comma-delimited — so a code containing one would split into two.
        if let Some(bad) = values.iter().find(|v| v.contains(',')) {
            return Err(Error::config(format!(
                "extra column {:?} has the code {bad:?}, which contains a comma — the \
                 delimiter the allowed-value set is carried with",
                self.name
            )));
        }

        Ok(crate::config::coded_column(
            &self.name,
            &values.iter().map(String::as_str).collect::<Vec<_>>(),
            nullable,
        ))
    }

    /// The Arrow type this column declares.
    fn data_type(&self) -> Result<DataType> {
        match self.r#type.as_str() {
            "string" | "utf8" | "text" => Ok(DataType::Utf8),
            other => Err(Error::config(format!(
                "extra column {:?} declares type {other:?}; only \"string\" is supported — \
                 every attribute deployments have wanted (tenant, Bilanzkreis, grid area) is a \
                 string, and supporting more needs a bind arm per type",
                self.name
            ))),
        }
    }
}

/// A duration written the way an operator writes one: `15m`, `1d`, `10y`.
///
/// `jiff::SignedDuration` has no serde format that reads like a configuration file, and
/// a bare number of seconds would make `snapshot_retention = 315360000` a value
/// nobody can check by eye.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HumanDuration(pub SignedDuration);

impl Serialize for HumanDuration {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&format_duration(self.0))
    }
}

impl<'de> Deserialize<'de> for HumanDuration {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        parse_duration(&text)
            .map(HumanDuration)
            .map_err(serde::de::Error::custom)
    }
}

/// Parse a duration the way a configuration file spells it.
///
/// The file format's own parser, exposed because the CLI takes durations on the
/// command line and `--interval 15m` had better mean what `interval = "15m"`
/// means. Two spellings of one unit is exactly the drift a single parser exists
/// to prevent.
pub fn parse_human_duration(text: &str) -> Result<SignedDuration> {
    parse_duration(text).map_err(Error::config)
}

/// Render a duration the way a configuration file spells it.
///
/// The inverse of [`parse_human_duration`], and what the CLI prints so a value
/// it reports can be pasted straight back into the file.
#[must_use]
pub fn format_human_duration(d: SignedDuration) -> String {
    format_duration(d)
}

/// Parse `250ms`, `30s`, `15m`, `6h`, `1d`, `2w`, `10y`.
///
/// A year is 365 days and a week is 7. Neither is a calendar unit here — these
/// configure retention and headroom, not interval arithmetic, and the calendar
/// that *does* matter is `metering`'s.
fn parse_duration(text: &str) -> std::result::Result<SignedDuration, String> {
    let trimmed = text.trim();
    let split = trimmed
        .find(|c: char| c.is_ascii_alphabetic())
        .ok_or_else(|| format!("{trimmed:?} has no unit; write 7d, 15m, 10y"))?;
    let (value, unit) = trimmed.split_at(split);

    let value: i64 = value
        .trim()
        .parse()
        .map_err(|_| format!("{value:?} is not a whole number"))?;

    // Milliseconds are their own arm rather than a fraction of a second: every
    // other unit here is a retention or a headroom, and the one setting written
    // below a second — a DDL lock timeout — is a wait, not a span.
    if unit.trim() == "ms" {
        return Ok(SignedDuration::from_millis(value));
    }

    let seconds = match unit.trim() {
        "s" => 1,
        "m" => 60,
        "h" => 3_600,
        "d" => 86_400,
        "w" => 604_800,
        "y" => 31_536_000,
        other => {
            return Err(format!(
                "unknown unit {other:?}; use ms, s, m, h, d, w or y"
            ));
        }
    };

    value
        .checked_mul(seconds)
        .map(SignedDuration::from_secs)
        .ok_or_else(|| format!("{trimmed:?} overflows"))
}

/// The inverse of [`parse_duration`], choosing the largest exact unit.
///
/// Sub-second first, and it is not cosmetic: without it a `750ms` timeout
/// renders as `0s`, which is the spelling that *disables* the timeout. A
/// round-tripped file would then silently turn the setting off.
fn format_duration(d: SignedDuration) -> String {
    let millis = d.as_millis();
    if millis % 1_000 != 0 {
        return format!("{millis}ms");
    }

    let s = d.as_secs();
    for (unit, size) in [
        ("y", 31_536_000),
        ("w", 604_800),
        ("d", 86_400),
        ("h", 3_600),
        ("m", 60),
    ] {
        if s != 0 && s % size == 0 {
            return format!("{}{unit}", s / size);
        }
    }
    format!("{s}s")
}

/// Replace every `${VAR}` in the strings under `value` from the environment,
/// recording each resolution so an error can be kept from quoting it.
///
/// Applied to the parsed document, so a variable's content is a value and never
/// syntax: a quote or a backslash in a password arrives as itself, and a comment
/// explaining `${DATABASE_URL}` is not a reference.
///
/// A missing variable is an error. Substituting an empty string instead would
/// turn a typo in a variable name into a connection URL that fails somewhere far
/// from the mistake, with a message about the wrong thing.
fn interpolate(value: &mut toml::Value, resolved: &mut Vec<(String, String)>) -> Result<()> {
    match value {
        toml::Value::String(text) => *text = interpolate_text(text, resolved)?,
        toml::Value::Array(items) => {
            for item in items {
                interpolate(item, resolved)?;
            }
        }
        toml::Value::Table(table) => {
            for (_, item) in table.iter_mut() {
                interpolate(item, resolved)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Replace every `${VAR}` in one string.
fn interpolate_text(text: &str, resolved: &mut Vec<(String, String)>) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let tail = &rest[start + 2..];
        let end = tail.find('}').ok_or_else(|| {
            Error::config("unterminated ${...} in configuration: no closing brace")
        })?;
        let name = &tail[..end];

        let value = std::env::var(name).map_err(|_| {
            Error::config(format!(
                "configuration references ${{{name}}}, which is not set in the environment"
            ))
        })?;
        out.push_str(&value);
        resolved.push((name.to_string(), value));
        rest = &tail[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// `message` with every value taken from the environment put back to its
/// `${VAR}`: a type mismatch quotes the value it was given.
fn without_resolved(message: &str, resolved: &[(String, String)]) -> String {
    let mut out = message.to_string();
    for (name, value) in resolved.iter().filter(|(_, value)| !value.is_empty()) {
        let escaped = format!("{value:?}");
        let escaped = &escaped[1..escaped.len() - 1];
        for spelling in [value.as_str(), escaped] {
            out = out.replace(spelling, &format!("${{{name}}}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The configuration page's own example, key for key.
    ///
    /// Kept in step deliberately: a documented key this never parses is a key a
    /// reader copies and a `deny_unknown_fields` rejects.
    const EXAMPLE: &str = r#"
[hot]
url = "postgresql://edm@db.internal/prod"
max_connections = 32

[cold]
catalog = "rest"
uri = "https://catalog.internal"
warehouse = "s3://edm/meterstore"
namespace = "metering"
file_target_bytes = 536870912
metadata_pool_max_connections = 4
region = "eu-central-1"
endpoint = "https://minio.internal"

[privacy]
erasure_secret = "0123456789abcdef0123456789abcdef"

[[tables]]
name = "readings"
time_model = "interval"
subject_column = "subject_ref"
extra_columns = [
  { name = "tenant",        identity = true },
  { name = "bilanzkreis",   check = "EIC" },
  { name = "lieferant",     check = "BDEW" },
  { name = "ingest_source", values = ["MSCONS", "SMGW"] },
]

[tables.hot]
partition_headroom = "14d"

[tables.archival]
settlement_lag = "7d"
archival_step = "1d"
scan_chunk_rows = 50000

[tables.maintenance]
snapshot_retention = "10y"
min_snapshots_to_keep = 20
"#;

    /// A configuration error reaches a terminal, a journal or a ticket, so it
    /// names the key at fault and never a value the environment supplied.
    #[test]
    fn a_configuration_error_never_prints_a_resolved_variable() {
        // `PATH` is set wherever this runs and is long enough to be unmistakable.
        let secret = std::env::var("PATH").unwrap();
        for (toml, names) in [
            ("[hot]\nuri = \"${PATH}\"\n", "uri"),
            ("[hot]\nmax_connections = \"${PATH}\"\n", "${PATH}"),
        ] {
            let err = Settings::from_toml(toml).unwrap_err().to_string();
            assert!(err.contains(names), "{err}");
            assert!(!err.contains(&secret), "{err}");
        }

        // A credential written in place, on a line that does not parse.
        let err = Settings::from_toml("[hot]\nurl = \"postgresql://edm:hunter2@db\n")
            .unwrap_err()
            .to_string();
        assert!(!err.contains("hunter2"), "{err}");
        assert!(err.contains("line 2"), "{err}");
    }

    /// A variable's content is a value, never TOML syntax.
    #[test]
    fn a_resolved_variable_arrives_byte_for_byte() {
        let mut resolved = vec![];
        let mut value = toml::Value::String("${PATH}".to_string());
        interpolate(&mut value, &mut resolved).unwrap();
        assert_eq!(value.as_str().unwrap(), std::env::var("PATH").unwrap());

        let awkward = r#"p"a\ss"#.to_string();
        let message = format!("invalid type: string {awkward:?}, expected u32");
        let clean = without_resolved(&message, &[("PW".to_string(), awkward)]);
        assert_eq!(clean, r#"invalid type: string "${PW}", expected u32"#);
    }

    #[test]
    fn the_documented_example_parses_and_validates() {
        let settings = Settings::from_toml(EXAMPLE).unwrap();
        assert_eq!(settings.hot.max_connections, 32);
        assert_eq!(settings.cold.catalog, CatalogKind::Rest);

        let table = settings.single_table().unwrap();
        assert_eq!(table.name(), "readings");
        assert_eq!(table.archival_step(), SignedDuration::from_hours(24));
        assert_eq!(table.settlement_lag(), SignedDuration::from_hours(24 * 7));

        // Every shape the page shows reaches the validated types, including the
        // two the page added last: a checked identifier column and the registry
        // a `subject_column` resolves against.
        assert_eq!(table.subject_column(), Some("subject_ref"));
        let checks: Vec<_> = table
            .attribute_columns()
            .iter()
            .filter_map(|f| crate::config::declared_value_check(f).map(|c| (f.name().as_str(), c)))
            .collect();
        assert_eq!(checks, vec![("bilanzkreis", "EIC"), ("lieferant", "BDEW")]);
        settings.validate().expect("the key is long enough");
    }

    #[test]
    fn an_identity_column_reaches_the_merge_key() {
        // The whole point of the flag. Declared as an attribute instead, two
        // tenants reporting one measuring point would share a merge key.
        let table = Settings::from_toml(EXAMPLE)
            .unwrap()
            .single_table()
            .unwrap();
        assert!(table.merge_key().contains(&"tenant".to_string()));
        assert!(!table.merge_key().contains(&"bilanzkreis".to_string()));
    }

    #[test]
    fn a_point_table_is_reachable_from_the_configuration_file() {
        // TOML is a front end over the same validated types, so a setting
        // reachable from the builder and not from a file is a broken promise —
        // and this one is a whole record type: a deployment configured from a
        // file could not declare a Zählerstandsgang at all.
        let s: Settings = toml::from_str(
            r#"
[hot]
url = "postgresql://edm@db/prod"

[cold]
catalog = "sql"
uri = "postgresql://edm@db/prod"
warehouse = "file:///tmp/wh"
namespace = "metering"

[[tables]]
name = "meter_reads_versions"
time_model = "point"
require_single_tier = true
"#,
        )
        .expect("parse");

        let table = s.single_table().expect("validate");
        assert!(table.requires_single_tier());
        assert_eq!(table.time_model(), crate::config::TimeModel::Point);
        // And the key follows the shape without being spelled out.
        assert!(table.melo_in_merge_key());
    }

    #[test]
    fn the_messlokation_key_can_be_pinned_from_the_configuration_file() {
        let s: Settings = toml::from_str(
            r#"
[hot]
url = "postgresql://edm@db/prod"

[cold]
catalog = "sql"
uri = "postgresql://edm@db/prod"
warehouse = "file:///tmp/wh"
namespace = "metering"

[[tables]]
name = "meter_reads_versions"
time_model = "point"
identify_by_melo = false
"#,
        )
        .expect("parse");

        assert!(!s.single_table().expect("validate").melo_in_merge_key());
    }

    #[test]
    fn a_table_defaults_to_the_interval_shape() {
        let s: Settings = toml::from_str(EXAMPLE).expect("parse");
        let table = s.single_table().expect("validate");
        assert_eq!(table.time_model(), crate::config::TimeModel::Interval);
        assert!(!table.melo_in_merge_key());
    }

    #[test]
    fn the_subject_column_is_registered_as_an_attribute() {
        let table = Settings::from_toml(EXAMPLE)
            .unwrap()
            .single_table()
            .unwrap();
        assert_eq!(table.subject_column(), Some("subject_ref"));
        assert!(!table.merge_key().contains(&"subject_ref".to_string()));
    }

    // The documented example names `catalog = "rest"` and an `s3://` warehouse,
    // and validation refuses either backend when it was not compiled in — so the
    // whole-file assertions here need both. What they check is orthogonal to both.
    #[cfg(all(feature = "rest-catalog", feature = "object-store-s3"))]
    #[test]
    fn the_infrastructure_sections_are_validated_too() {
        // They were parsed, exposed and consumed by nothing, so nothing checked
        // them: an empty `url`, an empty `warehouse`, a scheme this build cannot
        // open — all passed `validate` and surfaced, if at all, as an obscure
        // failure much later.
        let example: Settings = Settings::from_toml(EXAMPLE).unwrap();
        example
            .validate_all()
            .expect("the documented example is complete");

        for (mutate, expected) in [
            (
                Box::new(|s: &mut Settings| s.hot.url.clear()) as Box<dyn Fn(&mut Settings)>,
                "[hot] url",
            ),
            (
                Box::new(|s: &mut Settings| s.hot.max_connections = 1),
                "max_connections",
            ),
            (
                Box::new(|s: &mut Settings| {
                    s.cold.properties.insert("uri".into(), "https://x".into());
                }),
                "[cold] uri",
            ),
            (
                Box::new(|s: &mut Settings| {
                    s.cold.catalog = CatalogKind::Sql;
                    "postgresql://edm@db.internal/prod?sslmode=require".clone_into(&mut s.cold.uri);
                    s.cold.properties.insert("token".into(), "t".into());
                }),
                "[cold.properties]",
            ),
            (
                Box::new(|s: &mut Settings| s.cold.uri.clear()),
                "[cold] uri",
            ),
            (
                Box::new(|s: &mut Settings| s.cold.warehouse.clear()),
                "[cold] warehouse",
            ),
            (
                Box::new(|s: &mut Settings| s.cold.file_target_bytes = 0),
                "file_target_bytes",
            ),
            (
                Box::new(|s: &mut Settings| "ftp://host/wh".clone_into(&mut s.cold.warehouse)),
                "ftp",
            ),
            // The TLS modes that fall back to plaintext without a word, in
            // both places a PostgreSQL URL is configured.
            (
                Box::new(|s: &mut Settings| s.hot.url.push_str("?sslmode=prefer")),
                "sslmode=prefer",
            ),
            (
                Box::new(|s: &mut Settings| {
                    s.cold.catalog = CatalogKind::Sql;
                    "postgresql://edm@db.internal/prod?sslmode=allow".clone_into(&mut s.cold.uri);
                }),
                "[cold] uri",
            ),
        ] {
            let mut broken = example.clone();
            mutate(&mut broken);
            let err = broken
                .validate_all()
                .expect_err("a section that cannot build a tier must not validate")
                .to_string();
            assert!(err.contains(expected), "expected {expected:?} in {err}");

            // And the *table* validation is unchanged: a file complete for a
            // deployment wiring its own tiers still passes.
            broken
                .validate()
                .expect("validate checks the tables, which are still fine");
        }
    }

    #[test]
    fn every_catalogue_kind_is_reachable_from_a_file() {
        // A backend the crate can construct but a file cannot name is a backend
        // the CLI cannot reach at all, since it has no other way in.
        for (name, kind) in [
            ("rest", CatalogKind::Rest),
            ("sql", CatalogKind::Sql),
            ("s3tables", CatalogKind::S3Tables),
        ] {
            let toml = format!(
                r#"
[hot]
url = "postgresql://localhost/edm"

[cold]
catalog = "{name}"
uri = "https://catalog.internal"
warehouse = "arn:aws:s3tables:eu-central-1:123456789012:bucket/edm"

[[tables]]
name = "readings"
"#
            );
            let settings = Settings::from_toml(&toml).expect("{name} parses");
            assert_eq!(settings.cold.catalog, kind);
        }
    }

    #[test]
    fn a_catalogue_this_build_cannot_construct_fails_validation_not_the_first_connect() {
        // `meterstore check` promises to validate without connecting, so it is
        // where a deployment expects to be told that the catalogue it named is
        // not in this binary. Answering "valid" and failing at the first connect
        // would be a lie — and it is reachable, since every backend is a
        // feature and `--no-default-features --features cli` selects none of the
        // three by itself.
        // `file://` rather than the documented example's `s3://`: the object-store
        // backends are features of their own, and this is about the catalogue.
        const MINIMAL: &str = r#"
[hot]
url = "postgresql://localhost/edm"

[cold]
uri = "postgresql://localhost/edm"
warehouse = "file:///tmp/warehouse"

[[tables]]
name = "readings"
"#;
        for kind in [CatalogKind::Rest, CatalogKind::Sql, CatalogKind::S3Tables] {
            let mut settings = Settings::from_toml(MINIMAL).unwrap();
            settings.cold.catalog = kind;
            if kind == CatalogKind::Rest {
                "https://catalog.internal".clone_into(&mut settings.cold.uri);
            }
            if kind == CatalogKind::S3Tables {
                "arn:aws:s3tables:eu-central-1:123456789012:bucket/edm"
                    .clone_into(&mut settings.cold.warehouse);
            }

            let outcome = settings.cold.validate();
            if kind.is_compiled_in() {
                assert!(outcome.is_ok(), "{kind:?}: {outcome:?}");
            } else {
                let err = outcome
                    .expect_err("{kind:?} is not compiled in")
                    .to_string();
                assert!(err.contains(kind.feature()), "{err}");
            }
        }
    }

    #[cfg(feature = "s3tables")]
    #[test]
    fn s3_tables_is_addressed_by_arn_and_asks_for_no_uri() {
        // The table bucket *is* the warehouse: there is no URI whose scheme picks
        // an object-store backend, so the scheme check must not run and an empty
        // `uri` must not be an error. Both would refuse a correct file.
        let base = r#"
[hot]
url = "postgresql://localhost/edm"

[cold]
catalog = "s3tables"
warehouse = "arn:aws:s3tables:eu-central-1:123456789012:bucket/edm"

[[tables]]
name = "readings"
"#;
        Settings::from_toml(base)
            .unwrap()
            .validate_all()
            .expect("an ARN and no uri is a complete s3tables section");

        // And the ARN is still required, with a message that says what shape it
        // takes rather than listing URI schemes it does not accept.
        let mut broken = Settings::from_toml(base).unwrap();
        broken.cold.warehouse.clear();
        let err = broken.validate_all().unwrap_err().to_string();
        assert!(err.contains("ARN"), "{err}");
    }

    #[test]
    fn the_cold_section_never_prints_its_password() {
        // The SQL form of `uri` is a PostgreSQL connection URL — usually the hot
        // tier's own — and configuration is what a service dumps at startup.
        let mut settings = Settings::from_toml(EXAMPLE).unwrap();
        settings.cold.catalog = CatalogKind::Sql;
        "postgresql://edm:hunter2@db.internal/prod".clone_into(&mut settings.cold.uri);

        let shown = format!("{:?}", settings.cold);
        assert!(!shown.contains("hunter2"), "{shown}");
        assert!(shown.contains("postgresql://<redacted>"), "{shown}");
        assert!(shown.contains("s3://edm/meterstore"), "{shown}");
    }

    #[test]
    fn a_subject_column_also_listed_in_extra_columns_is_still_the_subject_column() {
        // Naming the column in both places is one statement, not two — and the
        // marker is the half that matters: without it `subject_column()` is
        // `None`, the write-path check against the registry never runs, and the
        // builder's "subject column without a registry" refusal never fires.
        let toml = r#"
[[tables]]
name = "readings"
subject_column = "subject_ref"
extra_columns = [{ name = "subject_ref", values = ["A", "B"] }]
"#;
        let table = Settings::from_toml(toml).unwrap().single_table().unwrap();

        assert_eq!(table.subject_column(), Some("subject_ref"));
        // Declared once, not twice — and the declaration that survives is the
        // deployment's own, vocabulary and all.
        let declared: Vec<_> = table
            .attribute_columns()
            .iter()
            .filter(|f| f.name() == "subject_ref")
            .collect();
        assert_eq!(declared.len(), 1);
        assert_eq!(
            declared[0]
                .metadata()
                .get(crate::config::CHECK_VALUES_KEY)
                .map(String::as_str),
            Some("A,B"),
        );
        assert!(!table.merge_key().contains(&"subject_ref".to_string()));
    }

    #[test]
    fn value_scale_is_bounded_by_the_native_decimal_precision() {
        for (scale, valid) in [(-1, false), (0, true), (7, true), (18, true), (19, false)] {
            let text = format!("[[tables]]\nname = 'energy'\nvalue_scale = {scale}");
            let table = Settings::from_toml(&text).unwrap().single_table();
            if valid {
                assert_eq!(table.unwrap().value_scale(), scale);
            } else {
                assert!(table.unwrap_err().to_string().contains("value_scale"));
            }
        }
        assert_eq!(
            Settings::from_toml("[[tables]]\nname = 'energy'")
                .unwrap()
                .single_table()
                .unwrap()
                .value_scale(),
            crate::encode::schema::VALUE_SCALE
        );
    }

    #[test]
    fn assertion_attributes_are_configurable_without_joining_the_merge_key() {
        let toml = r#"
[[tables]]
name = "readings"
extra_columns = [{ name = "price", assertion = true, values = ["0", "1"] }]
"#;
        let table = Settings::from_toml(toml).unwrap().single_table().unwrap();
        let field = &table.attribute_columns()[0];
        assert!(crate::config::is_assertion_column(field));
        assert_eq!(field.metadata()[crate::config::CHECK_VALUES_KEY], "0,1");
        assert!(!table.merge_key().contains(field.name()));

        let invalid = toml.replace("assertion = true", "assertion = true, identity = true");
        assert!(
            Settings::from_toml(&invalid)
                .and_then(|s| s.single_table())
                .unwrap_err()
                .to_string()
                .contains("both identity and assertion")
        );
    }

    #[test]
    fn native_replay_fields_are_validated_against_the_time_model() {
        use crate::ReplayField;
        let config = r#"[[tables]]
name = "readings"
assert_on = ["quality", "span", "unit"]
"#;
        let table = Settings::from_toml(config).unwrap().single_table().unwrap();
        assert_eq!(
            table.replay_fields(),
            &[ReplayField::Quality, ReplayField::Span, ReplayField::Unit]
        );
        let point = format!("{config}time_model = \"point\"");
        assert!(
            Settings::from_toml(&point)
                .and_then(|s| s.single_table())
                .unwrap_err()
                .to_string()
                .contains("span")
        );
        assert!(Settings::from_toml(&config.replace("quality", "misspelled")).is_err());
    }

    #[test]
    fn a_checked_column_is_declarable_from_a_file() {
        // This format's claim is that it is a front end over the same
        // validated types, with no setting reachable from Rust and not from
        // here.
        let toml = r#"
[[tables]]
name = "readings"
extra_columns = [
  { name = "bilanzkreis",         check = "EIC:X" },
  { name = "bilanzierungsgebiet", check = "EIC:Y" },
  { name = "any_eic",             check = "EIC" },
  { name = "lieferant",           check = "BDEW" },
  { name = "unterliegende_malo",  check = "MALO" },
  { name = "referenz_melo",       check = "MELO" },
]
"#;
        let table = Settings::from_toml(toml).unwrap().single_table().unwrap();
        let declared: Vec<_> = table
            .attribute_columns()
            .iter()
            .map(|f| (f.name().as_str(), crate::config::declared_value_check(f)))
            .collect();
        assert_eq!(
            declared,
            vec![
                ("bilanzkreis", Some("EIC:X")),
                ("bilanzierungsgebiet", Some("EIC:Y")),
                ("any_eic", Some("EIC")),
                ("lieferant", Some("BDEW")),
                ("unterliegende_malo", Some("MALO")),
                ("referenz_melo", Some("MELO")),
            ]
        );
    }

    #[test]
    fn an_object_type_a_file_cannot_enforce_is_refused_by_name() {
        // A refinement this build does not know must not degrade to the
        // unrefined check it does know: a column declared as holding party codes
        // and silently accepting any EIC is the one outcome the declaration
        // exists to rule out.
        let err = Settings::from_toml(
            r#"
[[tables]]
name = "readings"
extra_columns = [{ name = "bilanzkreis", check = "EIC:Q" }]
"#,
        )
        .expect("parses")
        .validate()
        .expect_err("Q is not a listed object type")
        .to_string();
        assert!(err.contains("EIC:Q"), "{err}");
        assert!(
            err.contains("EIC:X"),
            "the message names what is accepted: {err}"
        );
    }

    #[test]
    fn every_value_check_the_crate_knows_is_declarable_from_a_file() {
        // The two lists are the same list. A scheme added to `ValueCheck` and
        // not reachable from TOML would break that claim silently — the file
        // would report it as unsupported, which is indistinguishable from a
        // typo.
        for scheme in crate::config::ValueCheck::ALL {
            let toml = format!(
                "[[tables]]\nname = \"readings\"\nextra_columns = [{{ name = \"c\", check = \"{scheme}\" }}]\n"
            );
            let table = Settings::from_toml(&toml)
                .unwrap_or_else(|e| panic!("{scheme} is not declarable from a file: {e}"))
                .single_table()
                .expect("one table");
            assert_eq!(
                crate::config::declared_value_check(&table.attribute_columns()[0]),
                Some(scheme.as_str())
            );
        }
    }

    #[test]
    fn a_column_cannot_be_both_a_vocabulary_and_an_identifier_scheme() {
        // A closed set of codes and an open check-character-validated scheme
        // are two different claims about one column, and there is no order in
        // which both can hold.
        let toml = r#"
[[tables]]
name = "readings"
extra_columns = [{ name = "bilanzkreis", check = "EIC", values = ["A", "B"] }]
"#;
        let err = Settings::from_toml(toml)
            .unwrap()
            .single_table()
            .unwrap_err()
            .to_string();
        assert!(err.contains("bilanzkreis"), "{err}");
    }

    #[test]
    fn an_unsupported_check_names_the_ones_that_exist() {
        let toml = r#"
[[tables]]
name = "readings"
extra_columns = [{ name = "iban", check = "IBAN" }]
"#;
        let err = Settings::from_toml(toml)
            .unwrap()
            .single_table()
            .unwrap_err()
            .to_string();
        assert!(err.contains("IBAN"), "{err}");
        assert!(err.contains("EIC"), "{err}");
    }

    #[test]
    fn a_suppression_key_is_a_secret_and_never_reaches_a_log() {
        // Configuration is exactly what a service dumps into its startup log,
        // and this one carries a key that must outlive every erasure. The
        // `Debug` impl is hand-written for the same reason `HotSettings`'s is.
        let settings = Settings::from_toml(
            r#"
[privacy]
erasure_secret = "0123456789abcdef0123456789abcdef"

[[tables]]
name = "readings"
subject_column = "subject_ref"
"#,
        )
        .expect("parses");
        let rendered = format!("{:?}", settings.privacy);
        assert!(!rendered.contains("0123456789"), "{rendered}");
        assert!(rendered.contains("***"), "{rendered}");
        assert!(format!("{settings:?}").contains("***"));
    }

    #[tokio::test]
    async fn a_short_suppression_key_is_refused_where_it_is_used() {
        // A short key makes the suppression oracle brute-forceable, which is the
        // one thing the construction exists to prevent. `SubjectRegistry` says
        // so; this checks the file front end does not route around it.
        //
        // The pool is lazy and never connects — the length check runs before the
        // registry touches it — so this needs no database, only a runtime for
        // the lazy pool to be constructed in.
        let pool = crate::Database::connect_lazy_with(
            "postgresql://localhost/unused",
            &crate::DatabaseOptions::new(),
        )
        .expect("lazy pool");
        let err = PrivacySettings {
            erasure_secret: Some("too short".to_string()),
            ..PrivacySettings::default()
        }
        .registry(pool.clone())
        .expect_err("32 bytes at least")
        .to_string();
        assert!(err.contains("32 bytes"), "{err}");

        // And `meterstore check` refuses it too, with no database at all — a key
        // discovered too short at the first process start is discovered in a
        // deploy rather than in CI.
        let err = Settings::from_toml(
            r#"
[privacy]
erasure_secret = "too short"

[[tables]]
name = "readings"
subject_column = "subject_ref"
"#,
        )
        .expect("parses")
        .validate()
        .expect_err("32 bytes at least")
        .to_string();
        assert!(err.contains("erasure_secret"), "{err}");
        assert!(err.contains("32"), "{err}");

        // And the two shapes that are accepted: a long enough key enables
        // suppression, no key at all leaves erasure working and not sticking.
        let suppressing = PrivacySettings {
            erasure_secret: Some("0123456789abcdef0123456789abcdef".to_string()),
            ..PrivacySettings::default()
        }
        .registry(pool.clone())
        .expect("32 bytes");
        assert!(suppressing.suppresses_reregistration());
        assert!(
            !PrivacySettings::default()
                .registry(pool)
                .expect("no key is a valid configuration")
                .suppresses_reregistration()
        );
    }

    #[tokio::test]
    async fn rotating_the_erasure_key_keeps_the_outgoing_one_reading() {
        // A tombstone is `HMAC(key, identifier)` and the identifier was
        // destroyed with it, so it can never be re-keyed. Replacing the key
        // without retiring the old one stops every earlier erasure from being
        // recognised, and no ring can undo that — only report it — so the file
        // has to be able to say both.
        let pool = crate::Database::connect_lazy_with(
            "postgresql://localhost/unused",
            &crate::DatabaseOptions::new(),
        )
        .expect("lazy pool");
        let settings = Settings::from_toml(
            r#"
[privacy]
erasure_secret = "0123456789abcdef0123456789abcdef"
retired_erasure_secrets = ["fedcba9876543210fedcba9876543210"]

[[tables]]
name = "readings"
subject_column = "subject_ref"
"#,
        )
        .expect("parses");
        settings.validate().expect("both keys are long enough");

        let registry = settings.privacy.registry(pool.clone()).expect("ring");
        assert!(registry.suppresses_reregistration());
        assert_eq!(registry.erasure_key_count(), 2);

        // A retired key is held to the same floor: it is the *older* tombstones
        // it covers, so it is exactly the ones worth inverting.
        let err = Settings::from_toml(
            r#"
[privacy]
erasure_secret = "0123456789abcdef0123456789abcdef"
retired_erasure_secrets = ["short"]

[[tables]]
name = "readings"
subject_column = "subject_ref"
"#,
        )
        .expect("parses")
        .validate()
        .expect_err("a weak retired key is still a weak key")
        .to_string();
        assert!(err.contains("retired_erasure_secrets[0]"), "{err}");

        // And a ring with nothing to write with is a botched rotation: the
        // outgoing key was moved and the incoming one never arrived, so every
        // erasure from now on records no tombstone at all.
        let err = Settings::from_toml(
            r#"
[privacy]
retired_erasure_secrets = ["0123456789abcdef0123456789abcdef"]

[[tables]]
name = "readings"
subject_column = "subject_ref"
"#,
        )
        .expect("parses")
        .validate()
        .expect_err("retired keys cannot write")
        .to_string();
        assert!(err.contains("erasure_secret"), "{err}");
    }

    #[test]
    fn a_deployment_with_no_subject_column_needs_no_privacy_section() {
        // The commonest configuration. A registry built anyway would create two
        // tables in a database with no use for them.
        let settings = Settings::from_toml(
            r#"
[[tables]]
name = "readings"
"#,
        )
        .expect("parses");
        assert!(settings.privacy.erasure_secret.is_none());
    }

    #[test]
    fn a_subject_column_declared_as_identity_is_refused() {
        // In the merge key it looks harmless and is not: a correction whose
        // reference was re-derived gets a different key and fails to supersede.
        let toml = r#"
[[tables]]
name = "readings"
subject_column = "subject_ref"
extra_columns = [{ name = "subject_ref", identity = true }]
"#;
        let err = Settings::from_toml(toml)
            .unwrap()
            .single_table()
            .unwrap_err()
            .to_string();
        assert!(err.contains("merge key"), "{err}");
    }

    #[test]
    fn a_separate_partition_step_is_not_a_setting() {
        // The partition granularity *is* `archival_step`, so a file naming a
        // second key for it must fail rather than read as an accepted setting
        // that changes nothing.
        let toml = r#"
[[tables]]
name = "readings"
[tables.hot]
partition_step = "1w"
"#;
        let err = Settings::from_toml(toml).unwrap_err().to_string();
        assert!(err.contains("partition_step"), "{err}");
    }

    #[test]
    fn an_unknown_key_is_an_error_rather_than_ignored() {
        // A typo in a setting name must not leave the default silently in force.
        let toml = r#"
[[tables]]
name = "readings"
[tables.archival]
settlment_lag = "7d"
"#;
        assert!(Settings::from_toml(toml).is_err());
    }

    #[test]
    fn a_file_with_no_tables_is_an_error() {
        assert!(
            Settings::from_toml("[hot]\nurl = \"x\"\n")
                .unwrap()
                .validate()
                .is_err()
        );
    }

    #[test]
    fn several_tables_are_not_silently_narrowed_to_the_first() {
        let toml = "[[tables]]\nname = \"electricity\"\n\n[[tables]]\nname = \"gas\"\n";
        let settings = Settings::from_toml(toml).unwrap();
        assert_eq!(settings.validate().unwrap().len(), 2);
        assert!(settings.single_table().is_err());
    }

    #[test]
    fn durations_parse_the_way_operators_write_them() {
        assert_eq!(
            parse_duration("250ms").unwrap(),
            SignedDuration::from_millis(250)
        );
        assert_eq!(
            parse_duration("30s").unwrap(),
            SignedDuration::from_secs(30)
        );
        assert_eq!(
            parse_duration("15m").unwrap(),
            SignedDuration::from_mins(15)
        );
        assert_eq!(parse_duration("6h").unwrap(), SignedDuration::from_hours(6));
        assert_eq!(
            parse_duration("7d").unwrap(),
            SignedDuration::from_hours(24 * 7)
        );
        assert_eq!(
            parse_duration("2w").unwrap(),
            SignedDuration::from_hours(24 * 7 * 2)
        );
        assert_eq!(
            parse_duration("10y").unwrap(),
            SignedDuration::from_hours(24 * 3_650)
        );
    }

    #[test]
    fn a_duration_with_no_unit_is_rejected() {
        // `settlement_lag = 7` is ambiguous, and guessing days or seconds gets it
        // wrong by five orders of magnitude either way.
        assert!(parse_duration("7").is_err());
        assert!(parse_duration("7 fortnights").is_err());
    }

    #[test]
    fn the_hot_section_carries_a_ddl_lock_timeout() {
        // A file that says nothing gets the same default `PostgresHot` has, and
        // one that says something gets that. Both matter: this is the setting
        // that decides whether a background archival can stall ingest.
        let quiet: Settings = toml::from_str(
            r#"
            [hot]
            url = "postgresql://localhost/meterstore"
            [[tables]]
            name = "readings_versions"
            "#,
        )
        .unwrap();
        assert_eq!(quiet.hot.ddl_lock_timeout.0, SignedDuration::from_secs(3));

        let stated: Settings = toml::from_str(
            r#"
            [hot]
            url = "postgresql://localhost/meterstore"
            ddl_lock_timeout = "750ms"
            [[tables]]
            name = "readings_versions"
            "#,
        )
        .unwrap();
        assert_eq!(
            stated.hot.ddl_lock_timeout.0,
            SignedDuration::from_millis(750)
        );

        // And it survives a round trip, so normalising a hand-written file does
        // not quietly drop it.
        let text = stated.to_toml().unwrap();
        let back = Settings::from_toml(&text).unwrap();
        assert_eq!(
            back.hot.ddl_lock_timeout.0,
            SignedDuration::from_millis(750)
        );
    }

    #[test]
    fn durations_round_trip_through_the_file_format() {
        for text in ["250ms", "30s", "15m", "6h", "7d", "2w", "10y"] {
            let parsed = parse_duration(text).unwrap();
            assert_eq!(
                parse_duration(&format_duration(parsed)).unwrap(),
                parsed,
                "{text} did not round-trip"
            );
        }
    }

    #[test]
    fn settings_round_trip_through_toml() {
        let original = Settings::from_toml(EXAMPLE).unwrap();
        let rendered = original.to_toml().unwrap();
        let reparsed = Settings::from_toml(&rendered).unwrap();
        assert_eq!(
            reparsed.single_table().unwrap().merge_key(),
            original.single_table().unwrap().merge_key()
        );
    }

    #[test]
    fn environment_variables_are_interpolated() {
        // `CARGO_PKG_NAME` is set in the environment cargo runs tests in, so the
        // test needs no `set_var` — which this crate forbids anyway, since it
        // requires `unsafe` and is unsound alongside other threads.
        let settings =
            Settings::from_toml("[hot]\nurl = \"postgresql://${CARGO_PKG_NAME}\"\n").unwrap();
        assert_eq!(settings.hot.url, "postgresql://meterstore");
    }

    #[test]
    fn interpolation_handles_several_variables_and_surrounding_text() {
        let settings = Settings::from_toml(
            "[cold]\nwarehouse = \"s3://${CARGO_PKG_NAME}/${CARGO_PKG_NAME}\"\n",
        )
        .unwrap();
        assert_eq!(settings.cold.warehouse, "s3://meterstore/meterstore");
    }

    #[test]
    fn a_comment_may_document_a_placeholder_without_resolving_it() {
        // The starter file this crate writes explains the interpolation in a
        // comment. Interpolating comments too would make that file unreadable by
        // any process that did not already have the variable it was describing —
        // which is every process running `meterstore init`.
        let settings = Settings::from_toml(
            "# set url = \"${METERSTORE_DEFINITELY_UNSET}\" to take it from the environment\n\
             [hot]\n\
             url = \"postgresql://${CARGO_PKG_NAME}\"  # and here it is\n",
        )
        .expect("a comment is documentation, not a reference to resolve");
        assert_eq!(settings.hot.url, "postgresql://meterstore");
    }

    #[test]
    fn a_hash_inside_a_value_is_not_a_comment() {
        // A password may contain one, and treating it as a comment would silently
        // truncate the URL.
        let settings =
            Settings::from_toml("[hot]\nurl = \"postgresql://u:p#w@host/db\"\n").unwrap();
        assert_eq!(settings.hot.url, "postgresql://u:p#w@host/db");
    }

    #[test]
    fn an_unterminated_placeholder_is_an_error() {
        assert!(Settings::from_toml("[hot]\nurl = \"${OOPS\"\n").is_err());
    }

    #[test]
    fn a_missing_environment_variable_is_an_error() {
        // Substituting an empty string would turn a typo into a connection
        // failure somewhere far from the mistake.
        let err = Settings::from_toml("[hot]\nurl = \"${METERSTORE_DEFINITELY_UNSET}\"\n")
            .unwrap_err()
            .to_string();
        assert!(err.contains("METERSTORE_DEFINITELY_UNSET"), "{err}");
    }

    #[test]
    fn a_connection_url_is_never_printed_in_full() {
        // Configuration is exactly what gets dumped into a startup log.
        let settings = Settings::from_toml(EXAMPLE).unwrap();
        let shown = format!("{:?}", settings.hot);
        assert!(!shown.contains("db.internal"), "{shown}");
        assert!(shown.contains("postgresql://<redacted>"), "{shown}");
    }

    #[test]
    fn a_coded_column_is_declarable_from_a_file() {
        // This file's claim is that it is a front end over the *same*
        // validated types, with no setting reachable from one and not the other.
        // no setting is reachable from the builder and not from here.
        let toml = r#"
[[tables]]
name = "readings"
extra_columns = [{ name = "ingest_source", values = ["MSCONS", "SMGW"] }]
"#;
        let config = Settings::from_toml(toml).unwrap().single_table().unwrap();
        let column = config
            .attribute_columns()
            .iter()
            .find(|f| f.name() == "ingest_source")
            .expect("declared");

        assert_eq!(
            column
                .metadata()
                .get(crate::config::CHECK_VALUES_KEY)
                .map(String::as_str),
            Some("MSCONS,SMGW"),
            "the vocabulary must reach the field the hot-table DDL reads"
        );
    }

    #[test]
    fn a_vocabulary_that_could_not_survive_the_ddl_is_refused() {
        // The set is carried comma-delimited in field metadata, so a code
        // containing one would silently become two codes.
        for bad in [r#"values = ["A,B"]"#, "values = []"] {
            let toml = format!(
                r#"
[[tables]]
name = "readings"
extra_columns = [{{ name = "ingest_source", {bad} }}]
"#
            );
            assert!(
                Settings::from_toml(&toml).unwrap().single_table().is_err(),
                "{bad} was accepted"
            );
        }
    }

    #[test]
    fn a_non_string_extra_column_is_rejected_with_a_reason() {
        let toml = r#"
[[tables]]
name = "readings"
extra_columns = [{ name = "reading_count", type = "int64" }]
"#;
        let err = Settings::from_toml(toml)
            .unwrap()
            .single_table()
            .unwrap_err()
            .to_string();
        assert!(err.contains("string"), "{err}");
    }
}
