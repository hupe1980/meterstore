//! # MeterStore
//!
//! Query recent PostgreSQL readings and settled Apache Iceberg history with
//! one SQL statement. The [tiering watermark](watermark) routes each interval
//! by start time. Corrections append versions. The logical view returns the
//! winning version for each reading.
//!
//! ## Choose an API
//!
//! | Task | Entry point |
//! |---|---|
//! | Open tables from TOML | [`settings::Settings::connect`] |
//! | Write deliveries or corrections | [`MeterStore::append`], [`MeterStore::correct_if_current`] |
//! | Query both tiers | [`MeterStore::query`], [`MeterStore::stream`], [`MeterStore::sql`] |
//! | Read a channel or check for gaps | [`MeterStore::series`], [`MeterStore::completeness`] |
//! | Reproduce an archived settlement | [`MeterStore::as_of`] |
//! | Query several tables | [`MeterCatalog`] |
//! | Limit access to a table or identity | [`MeterCatalog::isolated`], [`MeterCatalog::scoped`] |
//! | Count mappings due for expiry | [`MeterCatalog::preview_mapping_expiry`] |
//!
//! ## Measurement identity
//!
//! [`config::TimeModel`] distinguishes interval quantities from point-in-time
//! register readings. Point tables include the measuring location in their
//! merge key by default. [`metering`] supplies identifiers, units and calendars.
//! Use the stored `balancing_day` for settlement grouping, including the gas
//! day that starts at 06:00 local time.
//!
//! ## Deployment
//!
//! The default features support SQL and HTTPS REST Iceberg catalogs. Enable
//! `s3tables` for AWS S3 Tables, `flight` for unified Flight SQL queries,
//! `catalog-facade` for read-only Iceberg REST access or `cli` for the binary.
//!
//! Configure [`SubjectRegistry::with_namespace`] per privacy domain. Registry
//! scope applies to mappings and audit history. Scope SQL access separately.
//! Expiry removes the mapping and leaves location identifiers in readings.
//!
//! ## Handling failures
//!
//! Use [`Error::is_retryable`] for transient failures. [`Error::IntegrityViolation`]
//! rejects a delivery the producer must correct. [`Error::InvariantViolated`]
//! reports inconsistent stored state requiring operator attention.
//!
//! [Getting started](https://hupe1980.github.io/meterstore/docs/getting-started/)
//! · [Operator guides](https://hupe1980.github.io/meterstore/docs/)
//! · [Examples and test coverage](https://github.com/hupe1980/meterstore#status)

#![forbid(unsafe_code)]
#![warn(missing_docs, clippy::all)]

/// Arrow, re-exported from DataFusion.
///
/// Use this path to share DataFusion's `RecordBatch` type.
pub use datafusion::arrow;

mod backoff;
#[cfg(feature = "cli")]
pub mod cli;
pub mod cold;
pub mod config;
pub mod database;
pub mod delivery;
pub mod encode;
pub mod erasure;
pub mod error;
pub mod evolution;
pub mod hot;
pub mod observe;
mod pgtime;
pub mod planner;
pub mod serve;
pub mod session;
pub mod settings;
pub mod statement;
#[cfg(feature = "testkit")]
pub mod testkit;
pub mod tiering;

/// An instant from an RFC 3339 literal, for tests: `ts("2026-07-20T00:00Z")`.
#[cfg(test)]
pub(crate) fn ts(text: &str) -> jiff::Timestamp {
    text.parse().expect("a literal instant")
}
mod tls;
pub mod version;
pub mod watermark;

#[cfg(feature = "rest-catalog")]
pub use cold::IcebergRestCatalog;
#[cfg(feature = "sql-catalog")]
pub use cold::IcebergSqlCatalog;
#[cfg(feature = "s3tables")]
pub use cold::S3TablesCatalog;
pub use cold::{ColdTier, IcebergCold, WarehouseAuth};
pub use config::{
    CHECK_VALUES_KEY, EicType, ReplayField, TableConfig, TimeModel, VALUE_CHECK_KEY,
    ValidatedTableConfig, ValueCheck, checked_column, coded_column, declared_value_check,
};
pub use database::{Database, DatabaseOptions};
pub use delivery::{
    MeasurementSeries, MeasurementSource, ProvenanceEntry, ProvenanceEventType, VirtualMeterKind,
};
pub use encode::{StoredReadings, canonical_obis, parse_malo, parse_melo};
pub use erasure::{
    DEFAULT_ERASURE_LIMIT, ErasureCascade, ErasureQuery, ErasureRecord, ErasureTrigger,
    MIN_ERASURE_SECRET_BYTES, MIN_REFERENCE_TOKEN_CHARS, MappingExpiryPreview,
    OrphanedSuppressions, Retention, SubjectRef, SubjectRegistration, SubjectRegistry,
    SuppressionLift, SweepOutcome, retention_epoch,
};
pub use error::{Error, Result, Slot};
pub use evolution::{Compatibility, SchemaChange};
pub use hot::PostgresHot;
pub use planner::{
    ReadMode, Resolution, SnapshotSelector, TierSplit, TieredTableProvider, TimeRange,
    balancing_day, balancing_day_bounds, balancing_day_length, balancing_month,
    balancing_month_bounds, bilanzierungsmonat, day_boundary, expected_intervals_in_balancing_day,
};
pub use session::{
    AttributeAudit, Completeness, CompletenessDay, CompletenessQuery, HotWriter, Maintenance,
    MaintenanceOutcome, MeterCatalog, MeterCatalogBuilder, MeterStore, MeterStoreBuilder,
    QueryDescription, QueryResult, RETENTION_LABEL, ReadingsQuery, ResolvedSeries, SeriesQuery,
    SqlSurface, StoreAdmin, TableMaintenance,
};
pub use settings::{Deployment, PrivacySettings, Settings};
pub use statement::{ApplicationRows, ApplicationStatement, OUTCOME_RELATION, SqlValue};
pub use tiering::{ArchivalOutcome, Archiver, ColdStore, HotStore, SnapshotInfo};
pub use version::{ScopedVersion, Version, VersionScope};
pub use watermark::{Tier, TieringWatermark};

/// What a caller has to **write**, and nothing it merely receives.
///
/// A type that only ever comes back from a method needs no import: methods are
/// called on it and its name is inferred. A type that appears in a `let`
/// annotation, a struct literal, a builder argument or a trait bound has to be
/// named, and those are what this carries.
///
/// Everything else is reachable at its own path — `meterstore::Archiver`,
/// `meterstore::planner::balancing_day`, `meterstore::QueryResult` — which is one
/// line to import on the rare occasion it is needed, against sixty names in scope
/// on every occasion it is not.
pub mod prelude {
    #[cfg(feature = "rest-catalog")]
    pub use crate::cold::IcebergRestCatalog;
    #[cfg(feature = "sql-catalog")]
    pub use crate::cold::IcebergSqlCatalog;
    #[cfg(feature = "s3tables")]
    pub use crate::cold::S3TablesCatalog;
    pub use crate::cold::{ColdTier, IcebergCold, WarehouseAuth};
    pub use crate::config::{
        EicType, ReplayField, TableConfig, TimeModel, ValidatedTableConfig, ValueCheck,
        checked_column, coded_column,
    };
    pub use crate::database::{Database, DatabaseOptions};
    pub use crate::delivery::{MeasurementSeries, MeasurementSource};
    pub use crate::encode::{StoredReadings, StoredSeries};
    pub use crate::erasure::{
        ErasureCascade, ErasureQuery, Retention, SubjectRef, SubjectRegistry,
    };
    pub use crate::error::{Error, Result};
    pub use crate::hot::PostgresHot;
    pub use crate::planner::{ReadMode, SnapshotSelector, TimeRange};
    pub use crate::session::{MeterCatalog, MeterStore};
    pub use crate::settings::Settings;
    pub use crate::tiering::{ColdStore, HotStore};
    pub use crate::version::{Version, VersionScope};
    pub use crate::watermark::TieringWatermark;
}
