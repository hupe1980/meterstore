//! Constructing the cold tier: an Iceberg `SqlCatalog` over PostgreSQL, backed by
//! an object store chosen from the warehouse URI.
//!
//! [`IcebergCold`] deliberately takes a pre-built
//! `Arc<dyn Catalog>`, so a deployment can bring a REST catalog, Glue, or anything
//! else. But the *common* deployment — a `SqlCatalog` on the same PostgreSQL that
//! backs the hot tier, over an object-store warehouse — is the same wiring every
//! time: pick the storage backend from the URI scheme, forward object-store
//! credentials into the catalog properties, and bound the catalog's metadata pool.
//!
//! That wiring lives here rather than in each application, because it is
//! infrastructure this crate already owns the dependencies for: a caller of
//! [`IcebergSqlCatalog::build`] depends on neither `iceberg-catalog-sql` nor
//! `iceberg-storage-opendal`.
//!
//! [`S3TablesCatalog`] does the same for AWS S3 Tables, behind the `s3tables`
//! feature. It is a second constructor rather than a variant of the first because
//! S3 Tables has no warehouse URI and no credential properties to forward: the
//! table bucket *is* the warehouse, named by ARN, and the AWS SDK resolves
//! credentials from the ambient chain.
//!
//! # Object-store backends are features
//!
//! `file://` and `memory://` are always available, through `iceberg`'s own
//! `LocalFsStorageFactory` and `MemoryStorageFactory`. The cloud backends are
//! behind `object-store-s3`, `object-store-gcs` and `object-store-azure` (or
//! `object-store-all`), and they are the only thing that pulls OpenDAL — which
//! costs an XML parser, a second HTTP client and a second TLS stack, none of
//! which a warehouse on local disk has any use for. A warehouse whose scheme
//! needs a backend that was not compiled in is a clear error at construction,
//! not a silent fallback.

use std::sync::Arc;

// Every catalogue backend is a feature, so with none of them selected the only
// thing left in this module is `ColdTier` — which names `Catalog` and nothing
// else. The rest would be unused imports, and CI builds each feature set with
// `-D warnings`.
#[cfg(any(
    feature = "sql-catalog",
    feature = "rest-catalog",
    feature = "s3tables"
))]
use std::collections::HashMap;

use iceberg::Catalog;
#[cfg(any(
    feature = "sql-catalog",
    feature = "rest-catalog",
    feature = "s3tables"
))]
use iceberg::{CatalogBuilder, NamespaceIdent};
#[cfg(feature = "sql-catalog")]
use iceberg_catalog_sql::{
    SQL_CATALOG_PROP_BIND_STYLE, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE, SqlBindStyle,
    SqlCatalogBuilder,
};

use crate::error::{Error, Result};

use super::IcebergCold;

/// Object-store credentials for an S3-family warehouse.
///
/// Consulted only for S3 and S3-compatible schemes (`s3://`, `minio://`, `r2://`);
/// `file://` / `memory://` / `gs://` / `abfss://` ignore it. Fields left `None`
/// fall back to the platform's standard credential chain — environment variables,
/// an EC2 / IRSA instance role — which is the recommended production path (no
/// secrets in config). Explicit keys exist for S3-compatible stores without an
/// instance role (MinIO, Ceph, R2, LocalStack). GCS and Azure authenticate purely
/// through their platform chains (ADC / managed identity), so they take no fields
/// here.
///
/// `Debug` is hand-written: [`secret_access_key`](Self::secret_access_key) is a
/// credential, and a warehouse configuration is what a service dumps into a
/// startup log or attaches to a connection error.
///
/// It is redacted but **not zeroized**, unlike the erasure key in
/// [`SubjectRegistry`](crate::erasure::SubjectRegistry). An explicit key is
/// forwarded into the object store's own client configuration, which holds it for
/// the life of the process — so wiping this struct's copy would suggest a
/// protection that does not hold. The credential chain is the answer that
/// actually keeps a key out of the process: environment, instance role, IRSA.
#[derive(Clone, Default)]
pub struct WarehouseAuth {
    /// S3 region, or `client.region`.
    pub region: Option<String>,
    /// S3-compatible endpoint override; its presence switches on path-style addressing.
    pub endpoint: Option<String>,
    /// S3 access key ID (omit to use the instance-role / env credential chain).
    pub access_key_id: Option<String>,
    /// S3 secret access key (omit to use the credential chain).
    pub secret_access_key: Option<String>,
}

impl std::fmt::Debug for WarehouseAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WarehouseAuth")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            // Present-or-not rather than the value. The access key id is not a
            // secret on its own, but a pair of them in one log line is.
            .field("access_key_id", &self.access_key_id.is_some())
            .field("secret_access_key", &self.secret_access_key.is_some())
            .finish()
    }
}

/// The `://` scheme of a warehouse URI (`file` when there is none).
fn warehouse_scheme(warehouse_uri: &str) -> &str {
    warehouse_uri
        .split_once("://")
        .map_or("file", |(scheme, _)| scheme)
}

/// Whether a scheme is S3 or S3-compatible.
#[cfg(any(feature = "sql-catalog", feature = "rest-catalog"))]
fn is_s3_scheme(scheme: &str) -> bool {
    matches!(scheme, "s3" | "s3a" | "s3n" | "minio" | "r2")
}

/// The storage backend for a warehouse URI, chosen by scheme.
///
/// A scheme whose backend feature was not compiled in is an error rather than a
/// silent fallback to the local filesystem, which would write a "cloud" warehouse
/// to disk and fail only later, obscurely.
///
/// Both refusals are [`Error::Config`](crate::Error::Config) rather than
/// `Storage`, and the difference is not cosmetic: `Storage` is
/// [retryable](crate::Error::is_retryable), so a supervisor reading the CLI's
/// exit code would restart-loop forever on a scheme this build can never
/// support. Neither of these changes on a retry.
pub(crate) fn warehouse_factory(
    warehouse_uri: &str,
) -> Result<Arc<dyn iceberg::io::StorageFactory>> {
    let scheme = warehouse_scheme(warehouse_uri);
    Ok(match scheme {
        // `iceberg`'s own, not OpenDAL's. The two behave identically here and the
        // dependency does not: OpenDAL reaches this crate only through the cloud
        // backends, so routing the always-available schemes through the built-ins
        // is what lets `iceberg-storage-opendal` be optional at all.
        "file" => Arc::new(iceberg::io::LocalFsStorageFactory),
        "memory" => Arc::new(iceberg::io::MemoryStorageFactory),
        "s3" | "s3a" | "s3n" | "minio" | "r2" => {
            #[cfg(feature = "object-store-s3")]
            {
                Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::S3 {
                    customized_credential_load: None,
                })
            }
            #[cfg(not(feature = "object-store-s3"))]
            return Err(Error::config(format!(
                "warehouse scheme {scheme:?} needs the meterstore `object-store-s3` feature, which was not compiled in"
            )));
        }
        "gs" | "gcs" => {
            #[cfg(feature = "object-store-gcs")]
            {
                Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::Gcs)
            }
            #[cfg(not(feature = "object-store-gcs"))]
            return Err(Error::config(format!(
                "warehouse scheme {scheme:?} needs the meterstore `object-store-gcs` feature, which was not compiled in"
            )));
        }
        "abfss" | "abfs" | "azdls" => {
            #[cfg(feature = "object-store-azure")]
            {
                Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::Azdls)
            }
            #[cfg(not(feature = "object-store-azure"))]
            return Err(Error::config(format!(
                "warehouse scheme {scheme:?} needs the meterstore `object-store-azure` feature, which was not compiled in"
            )));
        }
        other => {
            return Err(Error::config(format!(
                "unsupported warehouse scheme {other:?}: the warehouse is file://, \
                 memory://, s3://, gs:// or abfss://"
            )));
        }
    })
}

/// Inject S3-family credential/endpoint props (the `SqlCatalog` forwards catalog
/// props to the FileIO, so these reach the S3 operator). No-op for non-S3 schemes.
#[cfg(any(feature = "sql-catalog", feature = "rest-catalog"))]
fn apply_warehouse_auth(
    props: &mut HashMap<String, String>,
    warehouse_uri: &str,
    auth: &WarehouseAuth,
) {
    use iceberg::io::{
        CLIENT_REGION, S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION,
        S3_SECRET_ACCESS_KEY,
    };
    if !is_s3_scheme(warehouse_scheme(warehouse_uri)) {
        return;
    }
    if let Some(region) = &auth.region {
        props.insert(S3_REGION.into(), region.clone());
        props.insert(CLIENT_REGION.into(), region.clone());
    }
    if let Some(endpoint) = &auth.endpoint {
        props.insert(S3_ENDPOINT.into(), endpoint.clone());
        // A custom endpoint means an S3-compatible store (MinIO, Ceph, R2), which
        // addresses buckets path-style rather than virtual-hosted.
        props.insert(S3_PATH_STYLE_ACCESS.into(), "true".into());
    }
    if let Some(key) = &auth.access_key_id {
        props.insert(S3_ACCESS_KEY_ID.into(), key.clone());
    }
    if let Some(secret) = &auth.secret_access_key {
        props.insert(S3_SECRET_ACCESS_KEY.into(), secret.clone());
    }
}

/// Builds an [`IcebergCold`] cold tier backed by a SQL catalog. Requires the `sql-catalog` feature.
///
/// The catalog's metadata lives in `database_url` (normally the same PostgreSQL as
/// the hot tier), and the table files in `warehouse_uri`'s object store. Pass it to
/// [`build`](Self::build).
///
/// `Debug` is hand-written for the same reason [`WarehouseAuth`]'s is:
/// `database_url` is a PostgreSQL connection URL and therefore carries a
/// password — usually the *same* password as the hot tier's, since the
/// recommended deployment puts the catalogue on the same database.
#[derive(Clone)]
#[cfg(feature = "sql-catalog")]
pub struct IcebergSqlCatalog<'a> {
    /// PostgreSQL URL for the catalog's own metadata (create/load table).
    pub database_url: &'a str,
    /// Object-store warehouse URI; its scheme selects the backend.
    pub warehouse_uri: &'a str,
    /// Catalog name (the `SqlCatalog` metadata namespace key).
    pub catalog_name: &'a str,
    /// Iceberg namespace the tables live in.
    pub namespace: &'a str,
    /// Target Parquet file size in the cold tier, in bytes.
    pub file_target_bytes: usize,
    /// Upper bound on the catalog's *metadata* connection pool.
    ///
    /// The `SqlCatalog` opens its own PostgreSQL pool for create/load-table only —
    /// low concurrency. Bound it small so several catalogs plus the application's
    /// own pool and the hot tier do not exhaust PostgreSQL's connection slots; the
    /// `SqlCatalog` default is 10.
    pub metadata_pool_max_connections: u32,
    /// Object-store credentials (consulted for S3-family schemes only).
    pub auth: &'a WarehouseAuth,
}

#[cfg(feature = "sql-catalog")]
impl std::fmt::Debug for IcebergSqlCatalog<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergSqlCatalog")
            .field("database_url", &crate::error::redacted(self.database_url))
            // The warehouse URI names a bucket rather than carrying a
            // credential, so it stays legible — it is the field an operator
            // reads this for.
            .field("warehouse_uri", &self.warehouse_uri)
            .field("catalog_name", &self.catalog_name)
            .field("namespace", &self.namespace)
            .field("file_target_bytes", &self.file_target_bytes)
            .field(
                "metadata_pool_max_connections",
                &self.metadata_pool_max_connections,
            )
            .field("auth", &self.auth)
            .finish()
    }
}

#[cfg(feature = "sql-catalog")]
impl IcebergSqlCatalog<'_> {
    /// Build the cold tier: a `SqlCatalog` over PostgreSQL, a storage backend
    /// chosen from the warehouse scheme, and an [`IcebergCold`] writing into
    /// the namespace.
    pub async fn build(&self) -> Result<ColdTier> {
        let storage = |e: iceberg::Error| Error::Storage(e.to_string());

        // Credential/endpoint props ride in the catalog props, which the SqlCatalog
        // forwards to the FileIO.
        let mut props = HashMap::from([
            (
                SQL_CATALOG_PROP_URI.to_string(),
                crate::tls::require_tls(
                    self.database_url,
                    std::env::var("PGSSLMODE").ok().as_deref(),
                )?,
            ),
            (
                SQL_CATALOG_PROP_WAREHOUSE.to_string(),
                self.warehouse_uri.to_string(),
            ),
            (
                SQL_CATALOG_PROP_BIND_STYLE.to_string(),
                SqlBindStyle::DollarNumeric.to_string(),
            ),
            (
                "pool.max-connections".to_string(),
                self.metadata_pool_max_connections.to_string(),
            ),
        ]);
        apply_warehouse_auth(&mut props, self.warehouse_uri, self.auth);

        let catalog: Arc<dyn Catalog> = Arc::new(
            SqlCatalogBuilder::default()
                .with_storage_factory(warehouse_factory(self.warehouse_uri)?)
                .load(self.catalog_name, props)
                .await
                .map_err(storage)?,
        );
        let cold = Arc::new(IcebergCold::new(
            Arc::clone(&catalog),
            NamespaceIdent::new(self.namespace.to_string()),
            self.file_target_bytes,
        ));
        Ok(ColdTier { cold, catalog })
    }
}

/// The cold tier on an **Iceberg REST catalog** — Polaris, Lakekeeper, Nessie,
/// Gravitino, or any other implementation of the spec.
///
/// Built here for the reason the SQL catalogue is: the wiring is infrastructure
/// this crate already owns the dependencies for, and every application repeating
/// it is a place for it to drift. It applies with more force here, because a REST
/// catalogue is the **default** shape —
/// [`CatalogKind::Rest`](crate::settings::CatalogKind::Rest) is what a
/// configuration file that says nothing selects.
///
/// # Credentials are the deployment's
///
/// The REST spec's own authentication — a bearer token, an OAuth2 client — goes
/// through `props`, under the client's own names: `token`, or `credential` (as
/// `client_id:client_secret`) with `oauth2-server-uri` and `scope`. A
/// configuration file states them as `[cold.properties]`, each value taken from
/// the environment.
///
/// Object-store credentials stay the *engine's* either way: the catalogue hands
/// out locations, not keys.
///
/// ```no_run
/// # use meterstore::cold::IcebergRestCatalog;
/// # async fn example() -> meterstore::Result<()> {
/// let cold = IcebergRestCatalog {
///     uri: "https://catalog.internal",
///     ca_file: None,
///     warehouse_uri: "s3://edm/meterstore",
///     namespace: "metering",
///     file_target_bytes: 512 * 1024 * 1024,
///     auth: Default::default(),
///     props: [("credential".into(), std::env::var("CATALOG_CREDENTIAL").unwrap())].into(),
/// }
/// .build()
/// .await?;
/// # let _ = cold;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "rest-catalog")]
#[derive(Clone, Default)]
pub struct IcebergRestCatalog<'a> {
    /// PEM trust bundle for this HTTPS client. Replaces the platform roots.
    pub ca_file: Option<&'a std::path::Path>,
    /// The catalogue endpoint.
    pub uri: &'a str,
    /// Warehouse root; its scheme selects the object-store backend.
    ///
    /// A REST catalogue usually knows its own warehouse, in which case this
    /// names *which* one to a server hosting several. It still selects this
    /// process's object-store backend, so its scheme has to be one the build
    /// compiled in.
    pub warehouse_uri: &'a str,
    /// Iceberg namespace the tables live in.
    pub namespace: &'a str,
    /// Target Parquet file size in the cold tier, in bytes.
    pub file_target_bytes: usize,
    /// Object-store region, endpoint and keys, for an S3-family warehouse.
    pub auth: WarehouseAuth,
    /// Extra catalogue properties, passed through verbatim.
    pub props: HashMap<String, String>,
}

#[cfg(feature = "rest-catalog")]
impl std::fmt::Debug for IcebergRestCatalog<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IcebergRestCatalog")
            .field("private_ca", &self.ca_file.is_some())
            .field("file_target_bytes", &self.file_target_bytes)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "rest-catalog")]
impl IcebergRestCatalog<'_> {
    /// Everything the client is configured with. The fields win over `props`.
    fn client_props(&self) -> HashMap<String, String> {
        use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE};

        let mut props = self.props.clone();
        apply_warehouse_auth(&mut props, self.warehouse_uri, &self.auth);
        props.insert(REST_CATALOG_PROP_URI.to_string(), self.uri.to_string());
        if !self.warehouse_uri.is_empty() {
            props.insert(
                REST_CATALOG_PROP_WAREHOUSE.to_string(),
                self.warehouse_uri.to_string(),
            );
        }
        props
    }

    /// Build the cold tier over a REST catalogue.
    pub async fn build(&self) -> Result<ColdTier> {
        use iceberg_catalog_rest::RestCatalogBuilder;

        if self.uri.trim().is_empty() {
            return Err(Error::config(
                "a REST catalog needs a uri: the endpoint is the whole of how the \
                 catalogue is reached",
            ));
        }

        validate_rest_endpoint(self.uri)?;
        let catalog: Arc<dyn Catalog> = Arc::new(
            RestCatalogBuilder::default()
                .with_client(https_client(self.ca_file)?)
                // Chosen from the warehouse scheme exactly as for the SQL
                // catalogue: a scheme whose feature was not compiled in is an
                // error here rather than a "cloud" warehouse on local disk.
                .with_storage_factory(warehouse_factory(self.warehouse_uri)?)
                .load("meterstore", self.client_props())
                .await
                .map_err(|e| Error::Storage(e.to_string()))?,
        );

        let cold = Arc::new(IcebergCold::new(
            Arc::clone(&catalog),
            NamespaceIdent::new(self.namespace.to_string()),
            self.file_target_bytes,
        ));
        Ok(ColdTier { cold, catalog })
    }
}

#[cfg(feature = "rest-catalog")]
pub(crate) fn validate_rest_endpoint(uri: &str) -> Result<()> {
    let endpoint = url::Url::parse(uri)
        .map_err(|_| Error::config("[cold] uri must be an HTTPS catalog endpoint"))?;
    if endpoint.scheme() != "https"
        || endpoint.host().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
    {
        return Err(Error::config(
            "[cold] uri must be an HTTPS catalog endpoint without credentials, query or fragment",
        ));
    }
    Ok(())
}

#[cfg(feature = "rest-catalog")]
pub(crate) fn rest_roots(path: &std::path::Path) -> Result<rustls::RootCertStore> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let bytes = std::fs::read(path)
        .map_err(|e| Error::config(format!("[cold] ca_file cannot be read: {e}")))?;
    let invalid = || Error::config("[cold] ca_file must contain valid PEM CA certificates");
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(&bytes) {
        roots
            .add(cert.map_err(|_| invalid())?)
            .map_err(|_| invalid())?;
    }
    if roots.is_empty() {
        return Err(invalid());
    }
    Ok(roots)
}

// Catalogue configuration can supply a new URI. Enforce HTTPS on each request.
#[cfg(feature = "rest-catalog")]
fn https_client(path: Option<&std::path::Path>) -> Result<reqwest::Client> {
    use rustls_platform_verifier::BuilderVerifierExt;
    let tls = |e: rustls::Error| Error::config(format!("REST catalogue TLS: {e}"));
    let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(tls)?;
    let config = match path {
        Some(file) => builder.with_root_certificates(rest_roots(file)?),
        None => builder.with_platform_verifier().map_err(tls)?,
    }
    .with_no_client_auth();
    reqwest::Client::builder()
        .https_only(true)
        .use_preconfigured_tls(config)
        .build()
        .map_err(|e| Error::config(format!("REST catalogue HTTP client: {e}")))
}

/// The cold tier on **AWS S3 Tables**.
///
/// # Which of the two S3 Tables interfaces this is
///
/// S3 Tables can be reached two ways, and only one of them works from Rust:
///
/// - Its **Iceberg REST endpoint**, which authenticates with SigV4. That signs
///   each request over its method, path, query, headers, body hash and timestamp,
///   and `iceberg-catalog-rest` neither signs nor offers a hook to — its
///   `with_client` takes a concrete `reqwest::Client`, which has no per-request
///   interceptor. Unavailable.
/// - Its **native API**, through the AWS SDK, which signs for itself. That is
///   this, via `iceberg-catalog-s3tables`.
///
/// The distinction matters because searching for SigV4 support in the REST
/// catalogue finds nothing and suggests the whole target is blocked. It is not.
///
/// # Credentials
///
/// Taken from the ambient AWS chain — environment, profile, instance metadata,
/// IRSA — like any other AWS SDK client. There is deliberately no credential
/// field here: a store that accepted an access key would be a second place for
/// one to live, and the chain already handles every deployment shape.
///
/// ```no_run
/// # use meterstore::cold::S3TablesCatalog;
/// # async fn example() -> meterstore::Result<()> {
/// let cold = S3TablesCatalog {
///     table_bucket_arn: "arn:aws:s3tables:eu-central-1:123456789012:bucket/edm",
///     namespace: "metering",
///     file_target_bytes: 512 * 1024 * 1024,
///     endpoint_url: None,
///     region: Some("eu-central-1"),
/// }
/// .build()
/// .await?;
/// # let _ = cold;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "s3tables")]
#[derive(Debug)]
pub struct S3TablesCatalog<'a> {
    /// The table bucket, as its ARN.
    ///
    /// `arn:aws:s3tables:<region>:<account>:bucket/<name>`. This is the warehouse:
    /// S3 Tables owns the object layout, so there is no warehouse URI to give.
    pub table_bucket_arn: &'a str,
    /// Iceberg namespace the tables live in.
    pub namespace: &'a str,
    /// Target Parquet file size in the cold tier, in bytes.
    pub file_target_bytes: usize,
    /// Override the service endpoint.
    ///
    /// For a local mock — LocalStack, MinIO's S3 Tables emulation. `None` uses
    /// the real regional endpoint.
    pub endpoint_url: Option<&'a str>,
    /// AWS region, when the ambient configuration does not supply one.
    pub region: Option<&'a str>,
}

#[cfg(feature = "s3tables")]
impl S3TablesCatalog<'_> {
    /// Build the cold tier over an S3 Tables table bucket.
    pub async fn build(&self) -> Result<ColdTier> {
        use iceberg_catalog_s3tables::{
            S3TABLES_CATALOG_PROP_ENDPOINT_URL, S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN,
            S3TablesCatalogBuilder,
        };

        if !self.table_bucket_arn.starts_with("arn:") {
            return Err(Error::config(format!(
                "table_bucket_arn {:?} is not an ARN. S3 Tables names a warehouse by \
                 bucket ARN rather than by URI: \
                 arn:aws:s3tables:<region>:<account>:bucket/<name>",
                self.table_bucket_arn
            )));
        }

        let mut props = HashMap::from([(
            S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
            self.table_bucket_arn.to_string(),
        )]);
        if let Some(endpoint) = self.endpoint_url {
            props.insert(
                S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
                endpoint.to_string(),
            );
        }
        if let Some(region) = self.region {
            // A literal because the constant behind it lives in the catalogue
            // crate's private `utils` module; only the two above are exported.
            props.insert("region_name".to_string(), region.to_string());
        }

        let catalog: Arc<dyn Catalog> = Arc::new(
            S3TablesCatalogBuilder::default()
                .load("s3tables", props)
                .await
                .map_err(|e| Error::Storage(e.to_string()))?,
        );

        let cold = Arc::new(IcebergCold::new(
            Arc::clone(&catalog),
            NamespaceIdent::new(self.namespace.to_string()),
            self.file_target_bytes,
        ));
        Ok(ColdTier { cold, catalog })
    }
}

/// A constructed Iceberg cold tier and the catalog handle behind it.
///
/// [`cold`](Self::cold) is what a [`MeterStore`](crate::MeterStore) is built over;
/// [`catalog_facade`](Self::catalog_facade) exposes the same catalog to external
/// engines as a read-only Iceberg REST endpoint. The raw `Arc<dyn Catalog>` stays
/// private, so a caller never has to name — or depend on — `iceberg` itself.
pub struct ColdTier {
    cold: Arc<IcebergCold>,
    // Read only by `catalog_facade`; without that feature the handle is still held
    // (it is what keeps the catalog alive) but has no consumer.
    #[cfg_attr(not(feature = "catalog-facade"), allow(dead_code))]
    catalog: Arc<dyn Catalog>,
}

impl std::fmt::Debug for ColdTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColdTier")
            .field("cold", &self.cold)
            .finish_non_exhaustive()
    }
}

impl ColdTier {
    /// The cold tier, for [`MeterStore::builder`](crate::MeterStore::builder).
    #[must_use]
    pub fn cold(&self) -> Arc<IcebergCold> {
        Arc::clone(&self.cold)
    }

    /// A read-only Iceberg REST catalog façade over this tier, for external engines
    /// (Spark, Trino, DuckDB, PyIceberg).
    ///
    /// This is what a **SQL-catalog** deployment needs: the metadata pointer lives
    /// in PostgreSQL and no `version-hint.text` is written beside the files, so an
    /// engine pointed at the bare warehouse directory has to guess. A deployment
    /// already on a REST catalogue or on S3 Tables has an endpoint engines
    /// understand, and needs nothing here.
    ///
    /// **Confined to this tier's namespace.** A SQL catalogue is a table in a
    /// database and a database is a thing organisations share, so serving every
    /// namespace it happens to hold would put an unauthenticated read of somebody
    /// else's table metadata on a socket. Anything outside answers `404`;
    /// [`CatalogFacade::new`](crate::serve::CatalogFacade::new) serves the whole
    /// catalogue for a caller that means it.
    #[cfg(feature = "catalog-facade")]
    #[must_use]
    pub fn catalog_facade(&self) -> crate::serve::CatalogFacade {
        crate::serve::CatalogFacade::in_namespace(
            Arc::clone(&self.catalog),
            self.cold.namespace().clone(),
        )
    }
}

#[cfg(test)]
mod tests {
    /// The SQL catalogue's driver, runtime and TLS backend are this crate's
    /// declaration (`sqlx-catalog` in `Cargo.toml`): `iceberg-catalog-sql`
    /// names its `sqlx` with `any` alone and installs whatever drivers the build
    /// enabled. With `sslmode=require` the PostgreSQL driver refuses before
    /// writing a byte unless TLS is compiled in, so an SSLRequest reaching the
    /// socket proves all three: the driver is registered, a runtime drives it,
    /// and it can speak TLS.
    #[cfg(feature = "sql-catalog")]
    #[tokio::test]
    async fn the_sql_catalogue_sqlx_speaks_postgres_and_asks_for_tls() {
        use sqlx_catalog::Connection;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut request = [0u8; 8];
            socket.read_exact(&mut request).await.expect("read");
            // `N`: this server does not speak TLS, which ends the attempt.
            socket.write_all(b"N").await.expect("write");
            request
        });

        sqlx_catalog::any::install_default_drivers();
        let url = format!("postgres://probe@127.0.0.1:{port}/probe?sslmode=require");
        let client = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            sqlx_catalog::AnyConnection::connect(&url),
        )
        .await
        .expect("the client neither connected nor failed")
        .expect_err("a server that declines TLS cannot satisfy sslmode=require");

        let request = tokio::time::timeout(std::time::Duration::from_secs(5), server)
            .await
            .unwrap_or_else(|_| panic!("no SSLRequest reached the socket: {client}"))
            .expect("server task");
        assert_eq!(
            request,
            [0, 0, 0, 8, 4, 210, 22, 47],
            "the catalogue's driver sent no SSLRequest: {client}"
        );
        assert!(
            client.to_string().contains("does not support TLS"),
            "{client}"
        );
    }

    #[cfg(feature = "rest-catalog")]
    #[test]
    fn the_rest_client_speaks_tls_without_a_process_default_provider() {
        // No `CryptoProvider` is installed as the process default here, which
        // is the state a deployment linking two providers is in: the client
        // must name its own.
        super::https_client(None).expect("an HTTPS-capable client");
    }

    use super::*;

    #[cfg(feature = "sql-catalog")]
    #[test]
    fn neither_the_password_nor_the_secret_key_reaches_a_log_line() {
        // Configuration is exactly what a service dumps at startup and exactly
        // what an error context carries. The hot tier's connection URL and the
        // subject registry's erasure key were both hand-written for that reason;
        // these two derived `Debug` and were the third and fourth places a
        // credential could reach a log — the *primary* constructor a deployment
        // writes, holding the same PostgreSQL password as the hot tier.
        let auth = WarehouseAuth {
            region: Some("eu-central-1".into()),
            endpoint: Some("https://minio.internal".into()),
            access_key_id: Some("AKIAIOSFODNN7EXAMPLE".into()),
            secret_access_key: Some("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".into()),
        };
        let catalog = IcebergSqlCatalog {
            database_url: "postgresql://edm:hunter2@db.internal/prod",
            warehouse_uri: "s3://edm/meterstore",
            catalog_name: "meterstore",
            namespace: "metering",
            file_target_bytes: 1,
            metadata_pool_max_connections: 4,
            auth: &auth,
        };

        let shown = format!("{catalog:?}");
        for secret in [
            "hunter2",
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        ] {
            assert!(!shown.contains(secret), "{secret} leaked: {shown}");
        }

        // The shape survives, because that is the half an operator needs.
        assert!(shown.contains("postgresql://<redacted>"), "{shown}");
        assert!(shown.contains("s3://edm/meterstore"), "{shown}");
        assert!(shown.contains("eu-central-1"), "{shown}");
        assert!(shown.contains("secret_access_key: true"), "{shown}");

        // And an absent credential says so rather than showing an empty string.
        let empty = format!("{:?}", WarehouseAuth::default());
        assert!(empty.contains("secret_access_key: false"), "{empty}");
    }

    #[cfg(feature = "rest-catalog")]
    #[test]
    fn a_rest_catalog_reaches_the_configured_object_store() {
        // The client opens the data files itself, so a region or an endpoint it
        // is not given is one it cannot reach.
        let props = IcebergRestCatalog {
            uri: "https://catalog.internal",
            warehouse_uri: "s3://edm/meterstore",
            auth: WarehouseAuth {
                region: Some("eu-central-1".into()),
                endpoint: Some("https://minio.internal".into()),
                ..Default::default()
            },
            props: [("token".into(), "t".into()), ("uri".into(), "x".into())].into(),
            ..Default::default()
        }
        .client_props();
        let get = |key: &str| props.get(key).map(String::as_str);
        assert_eq!(get(iceberg::io::S3_REGION), Some("eu-central-1"));
        assert_eq!(
            get(iceberg::io::S3_ENDPOINT),
            Some("https://minio.internal")
        );
        assert_eq!(get("token"), Some("t"));
        assert_eq!(get("uri"), Some("https://catalog.internal"));
    }

    #[cfg(feature = "rest-catalog")]
    #[tokio::test]
    async fn a_rest_catalog_without_an_endpoint_says_which_setting_is_missing() {
        // The client's own refusal is "Catalog uri is required", which names
        // neither the section nor the fact that a REST catalogue *is* its
        // endpoint. This is the default catalogue kind, so it is the one a
        // half-filled configuration file reaches first.
        let err = IcebergRestCatalog {
            ca_file: None,
            uri: "   ",
            warehouse_uri: "s3://edm/meterstore",
            namespace: "metering",
            file_target_bytes: 1,
            auth: Default::default(),
            props: Default::default(),
        }
        .build()
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("uri"), "{err}");
        assert!(err.contains("endpoint"), "{err}");
    }

    #[cfg(feature = "rest-catalog")]
    #[tokio::test]
    async fn a_rest_catalog_still_refuses_a_warehouse_it_cannot_open() {
        // The scheme selects *this process's* object-store backend whichever
        // catalogue hands out the locations, so a backend the build did not
        // compile in is an error here rather than a "cloud" warehouse silently
        // written to local disk.
        let err = IcebergRestCatalog {
            ca_file: None,
            uri: "https://catalog.internal",
            warehouse_uri: "ftp://host/warehouse",
            namespace: "metering",
            file_target_bytes: 1,
            auth: Default::default(),
            props: Default::default(),
        }
        .build()
        .await
        .unwrap_err()
        .to_string();
        assert!(err.contains("ftp"), "{err}");
    }

    #[test]
    fn scheme_defaults_to_file_when_absent() {
        assert_eq!(warehouse_scheme("/var/lib/warehouse"), "file");
        assert_eq!(warehouse_scheme("file:///tmp/wh"), "file");
        assert_eq!(warehouse_scheme("s3://bucket/prefix"), "s3");
        assert_eq!(warehouse_scheme("gs://bucket"), "gs");
        assert_eq!(warehouse_scheme("memory://"), "memory");
    }

    #[test]
    fn the_always_on_backends_build_without_a_feature() {
        // file:// and memory:// are the baseline, so these succeed in any build.
        assert!(warehouse_factory("file:///tmp/wh").is_ok());
        assert!(warehouse_factory("memory://").is_ok());
    }

    #[test]
    fn a_scheme_this_build_cannot_serve_is_a_configuration_error() {
        // Not a local fallback, which would write a "cloud" warehouse to disk and
        // fail only later, obscurely — and not a `Storage` error either.
        //
        // `Storage` is retryable, and the CLI maps a retryable error to exit 75
        // (EX_TEMPFAIL), so a supervisor would restart-loop forever on a scheme
        // this binary can never support. Neither refusal changes on a retry.
        let unknown = warehouse_factory("ftp://host/wh").unwrap_err();
        assert!(unknown.to_string().contains("ftp"), "{unknown}");
        assert!(
            !unknown.is_retryable(),
            "an unsupported scheme never becomes supported: {unknown}"
        );

        // The same for a scheme whose backend feature was not compiled in. In an
        // `--all-features` build every one of them is, so this asserts the
        // reachable half: whatever the feature set, the refusal is not
        // retryable.
        for uri in ["s3://bucket/wh", "gs://bucket/wh", "abfss://c@a/wh"] {
            if let Err(e) = warehouse_factory(uri) {
                assert!(!e.is_retryable(), "{uri}: {e}");
                assert!(e.to_string().contains("feature"), "{uri}: {e}");
            }
        }
    }

    #[cfg(feature = "sql-catalog")]
    #[test]
    fn auth_props_are_injected_only_for_s3_schemes() {
        use iceberg::io::{S3_ACCESS_KEY_ID, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION};

        let auth = WarehouseAuth {
            region: Some("eu-central-1".into()),
            endpoint: Some("http://minio:9000".into()),
            access_key_id: Some("AK".into()),
            secret_access_key: Some("SK".into()),
        };

        let mut s3 = HashMap::new();
        apply_warehouse_auth(&mut s3, "s3://bucket", &auth);
        assert_eq!(s3.get(S3_REGION).map(String::as_str), Some("eu-central-1"));
        assert_eq!(
            s3.get(S3_ENDPOINT).map(String::as_str),
            Some("http://minio:9000")
        );
        // A custom endpoint switches on path-style addressing.
        assert_eq!(
            s3.get(S3_PATH_STYLE_ACCESS).map(String::as_str),
            Some("true")
        );
        assert!(s3.contains_key(S3_ACCESS_KEY_ID));

        // A file warehouse ignores the credentials entirely.
        let mut file = HashMap::new();
        apply_warehouse_auth(&mut file, "file:///tmp/wh", &auth);
        assert!(file.is_empty(), "no S3 props for a file warehouse");
    }

    /// A warehouse URI where an ARN belongs is the mistake this API invites:
    /// every other catalogue here is configured with a URI, and S3 Tables is the
    /// one that is not. Caught here it names the shape; passed through, it
    /// surfaces as an opaque AWS SDK error several layers down.
    #[cfg(feature = "s3tables")]
    #[tokio::test]
    async fn a_table_bucket_uri_is_rejected_as_the_arn_it_is_not() {
        let err = S3TablesCatalog {
            table_bucket_arn: "s3://edm/warehouse",
            namespace: "metering",
            file_target_bytes: 1024,
            endpoint_url: None,
            region: None,
        }
        .build()
        .await
        .expect_err("a URI is not an ARN");

        let msg = err.to_string();
        assert!(
            msg.contains("arn:aws:s3tables:"),
            "must name the shape: {msg}"
        );
    }
}
