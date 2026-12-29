//! Every integration suite, as one test binary.
//!
//! Cargo compiles each top-level file in `tests/` into its own test binary.
//! With this crate's dependency graph (DataFusion, Arrow, Iceberg, sqlx,
//! tonic, axum), each linked executable is roughly 360 MB in a debug build,
//! largely because of debug information. Twenty-two such binaries consume
//! around 8 GB of disk, enough to exhaust a GitHub Actions runner.
//!
//! The resulting failure is not a tidy "no space left on device":
//! `rust-lld` typically crashes with a bus error while extending the output
//! file, which can easily be mistaken for a linker bug.
//!
//! Placing the suites under `tests/it/` makes them modules of a single
//! integration test crate instead. Each suite keeps its own `#![cfg]` gates,
//! fixtures, and test names, while the dependency graph is linked only once.

mod api_surface;
mod application_rows;
mod archival_end_to_end;
mod calendar_delegation;
mod catalog_facade;
mod checked_columns;
mod claims;
mod cli;
mod cold_partitioning;
mod cold_pushdown;
mod commodities;
mod completeness_end_to_end;
mod concurrency;
mod conditional_commit;
mod containers;
mod displacement;
mod doc_conventions;
mod engine_errors;
mod erasure;
mod flight_sql;
mod foreign_catalog;
mod hot_only;
mod hot_postgres;
mod hot_writer;
mod intent_settling;
mod interop;
mod interop_adbc;
mod interop_duckdb;
mod interop_pyiceberg;
mod measured;
mod multi_table;
mod purge_table;
mod query_end_to_end;
mod reproducibility_end_to_end;
mod schema_evolution;
mod send_futures;
mod settings_deployment;
mod sharing_months;
mod stored_form;
mod sub_quarter_hour;
mod subject_erasure_store;
mod tenant_isolation;
mod tiering_oracle;
mod tls;
mod transaction_time;
mod typed_reads;
mod wire_format;
mod zaehlerstandsgang;

/// A connection pool of the test's own, for SQL the store does not issue —
/// fixture setup and assertions about what PostgreSQL holds. The store opens
/// its own through `meterstore::Database`; this one shares only the URL.
#[cfg(feature = "testkit")]
fn fixture_pool(url: &str) -> sqlx::PgPool {
    sqlx::PgPool::connect_lazy(url).expect("a well-formed URL")
}

/// An instant from an RFC 3339 literal: `ts("2026-07-20T00:00Z")`.
#[allow(dead_code)]
pub fn ts(text: &str) -> jiff::Timestamp {
    text.parse().expect("a literal instant")
}

/// A `jiff::Timestamp` as a `timestamptz` parameter or result, for SQL a test
/// issues on its own pool.
///
/// Written from PostgreSQL's documented binary form rather than borrowed from
/// the crate, so a test that reads back through the store and writes through
/// this checks the store's codec against a second derivation of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pg(pub jiff::Timestamp);

/// 2000-01-01T00:00:00Z, PostgreSQL's epoch, in Unix seconds.
const PG_EPOCH_SECONDS: i64 = 946_684_800;

impl sqlx::Type<sqlx::Postgres> for Pg {
    fn type_info() -> sqlx::postgres::PgTypeInfo {
        sqlx::postgres::PgTypeInfo::with_name("timestamptz")
    }
}

impl sqlx::Encode<'_, sqlx::Postgres> for Pg {
    fn encode_by_ref(
        &self,
        buf: &mut sqlx::postgres::PgArgumentBuffer,
    ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
        let seconds = self.0.as_second() - PG_EPOCH_SECONDS;
        let micros = seconds * 1_000_000 + i64::from(self.0.subsec_microsecond());
        sqlx::Encode::<sqlx::Postgres>::encode(micros, buf)
    }
}

impl<'r> sqlx::Decode<'r, sqlx::Postgres> for Pg {
    fn decode(value: sqlx::postgres::PgValueRef<'r>) -> Result<Self, sqlx::error::BoxDynError> {
        let micros = <i64 as sqlx::Decode<sqlx::Postgres>>::decode(value)?;
        let unix = micros.div_euclid(1_000_000) + PG_EPOCH_SECONDS;
        let nanos = (micros.rem_euclid(1_000_000) * 1_000) as i32;
        Ok(Self(jiff::Timestamp::new(unix, nanos)?))
    }
}
