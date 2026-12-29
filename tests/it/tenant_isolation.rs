//! Identity columns, end to end against real PostgreSQL and Iceberg.
//!
//! A tenant discriminator has to make two readings *different readings*. If it
//! were an attribute rather than part of the identity, two tenants reporting the
//! same measuring point would share a merge key and one tenant's correction
//! would supersede the other's reading — a cross-tenant data leak with no error
//! anywhere.

// Real infrastructure, so the fixtures live behind `testkit` like every other
// suite that needs them: `testkit::postgres` is what shares one container
// across the binary instead of starting one per test.
#![cfg(feature = "testkit")]

use metering::series::interval::Sparte;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use meterstore::arrow::datatypes::{DataType, Field};
use meterstore::cold::IcebergCold;
use meterstore::config::TableConfig;
use meterstore::encode::StoredSeries;
use meterstore::hot::PostgresHot;
use meterstore::tiering::store::{ColdStore, HotStore, WriteHints, stream_of};
use meterstore::{MeterStore, ScopedVersion, Version, VersionScope};

use crate::ts;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent};
use iceberg_catalog_sql::{
    SQL_CATALOG_PROP_BIND_STYLE, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE, SqlBindStyle,
    SqlCatalogBuilder,
};
use jiff::SignedDuration;
use jiff::Timestamp;
use meterstore::delivery::{MeasurementSeries, MeasurementSource};

const TABLE: &str = "readings_versions";
const D20: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z
const D21: Timestamp = Timestamp::constant(1784592000, 0); // 2026-07-21T00:00Z

/// A store whose readings are identified by tenant as well as measuring point.
async fn store_with_tenant_identity() -> (MeterStore, tempfile::TempDir) {
    store_with_columns(|config| config).await
}

async fn store_with_columns(
    extend: impl FnOnce(TableConfig) -> TableConfig,
) -> (MeterStore, tempfile::TempDir) {
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    store_on(&url, extend).await
}

/// [`store_with_columns`] on a database the caller also reaches, for the
/// application's own tables.
async fn store_on(
    url: &str,
    extend: impl FnOnce(TableConfig) -> TableConfig,
) -> (MeterStore, tempfile::TempDir) {
    let url = url.to_owned();

    let database = meterstore::Database::connect(&url).await.expect("database");
    let hot = Arc::new(PostgresHot::new(database));

    let warehouse = tempfile::tempdir().expect("warehouse");
    let catalog = SqlCatalogBuilder::default()
        .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
        .load(
            "meterstore",
            std::collections::HashMap::from([
                (SQL_CATALOG_PROP_URI.to_string(), url.clone()),
                (
                    SQL_CATALOG_PROP_WAREHOUSE.to_string(),
                    format!("file://{}", warehouse.path().display()),
                ),
                (
                    SQL_CATALOG_PROP_BIND_STYLE.to_string(),
                    SqlBindStyle::DollarNumeric.to_string(),
                ),
            ]),
        )
        .await
        .expect("catalog");
    let cold = Arc::new(IcebergCold::new(
        Arc::new(catalog) as Arc<dyn Catalog>,
        NamespaceIdent::new("metering".to_string()),
        8 * 1024 * 1024,
    ));

    let config = extend(
        TableConfig::new(TABLE)
            .settlement_lag(SignedDuration::from_hours(24))
            .identity_column(Field::new("tenant", DataType::Utf8, false))
            // A coded attribute column: its vocabulary is enforced by a DB CHECK.
            .attribute_column(meterstore::coded_column(
                "bilanzkreis",
                &["BK-1", "BK-2"],
                true,
            )),
    )
    .build()
    .expect("config");

    // One call creates both tiers with a consistent key and schema.
    let hot_dyn: Arc<dyn HotStore> = hot.clone();
    let cold_dyn: Arc<dyn ColdStore> = cold.clone();
    hot_dyn.create_tables(&config).await.expect("hot table");
    cold_dyn.create_tables(&config).await.expect("cold table");
    hot.ensure_partitions(TABLE, D20, D21, SignedDuration::from_hours(24))
        .await
        .expect("partitions");

    let store = MeterStore::builder()
        .hot(hot_dyn)
        .cold(
            cold_dyn,
            cold.table_provider(TABLE).await.expect("provider"),
        )
        .table(config)
        .build()
        .await
        .expect("store");

    (store, warehouse)
}

/// Archive what is due at `now`, as a schedule would: a run that defers on the
/// DDL lock timeout or loses the lease changed nothing and is repeated.
///
/// A deferred run is not a failure — detaching a partition gives up rather
/// than queue an `ACCESS EXCLUSIVE` lock behind live statements — so a test
/// that archives right after concurrent writes must not read one deferral as
/// "archived".
async fn archive_settled(store: &MeterStore, now: Timestamp) {
    for _ in 0..50 {
        let outcomes = store.admin().archive(now, 4).await.expect("archive");
        if !outcomes.iter().any(|o| o.deferred || o.lease_contended) {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("archival deferred on every attempt for five seconds");
}

/// A reading for one tenant at a given version and value.
/// Gas under a code `metering` reads no unit from, a temperature's, so the unit
/// is the delivery's to state and two deliveries can differ in it alone.
fn gas_without_a_named_unit(stored: &mut StoredSeries) {
    let code: metering::ObisCode = "7-0:41.0.0".parse().unwrap();
    assert_eq!(code.unit(), None);
    stored.sparte = Sparte::Gas;
    stored.series.obis_code = Some(code);
    for interval in &mut stored.series.intervals {
        *interval = interval.clone().with_obis(code);
    }
}

fn reading(tenant: &str, kwh: i64, version: u128) -> StoredSeries {
    reading_at(D20, tenant, kwh, version)
}

fn reading_at(at: Timestamp, tenant: &str, kwh: i64, version: u128) -> StoredSeries {
    let interval = metering::series::interval::MeterInterval::new(
        at,
        at + SignedDuration::from_mins(15),
        rust_decimal::Decimal::new(kwh, 0),
        metering::QualityFlag::Measured,
    )
    .expect("a non-empty interval")
    .with_obis("1-0:1.8.0".parse().unwrap());
    let series = MeasurementSeries::new(
        "11111111115".parse().unwrap(),
        "1-0:1.8.0".parse().ok(),
        vec![interval],
        MeasurementSource::ManualEntry {
            operator_id: "test".to_string(),
            reason: "fixture".to_string(),
        },
        ts("2026-07-27T06:00Z"),
    );

    StoredSeries::new(
        series,
        ScopedVersion::new(
            VersionScope::for_interval("9900000000003", at, Sparte::Strom).unwrap(),
            Version::new(version).unwrap(),
        ),
        ts("2026-07-27T06:00Z"),
    )
    .with_extra("tenant", ScalarValue::Utf8(Some(tenant.to_string())))
    .with_extra("bilanzkreis", ScalarValue::Utf8(Some("BK-1".to_string())))
}

async fn sum_kwh(store: &MeterStore, sql: &str) -> i64 {
    use datafusion::arrow::array::AsArray;
    let batches = store.sql(sql).await.unwrap().collect().await.unwrap();
    batches[0]
        .column(0)
        .as_primitive::<datafusion::arrow::datatypes::Int64Type>()
        .value(0)
}

#[tokio::test]
async fn resolved_deliveries_keep_each_slots_version_and_source_attributes() {
    let (store, _warehouse) = store_with_tenant_identity().await;
    let first = reading("a", 10, 1);
    let mut next = reading_at(D21, "a", 20, 2)
        .with_extra("bilanzkreis", ScalarValue::Utf8(Some("BK-2".into())));
    next.recorded_at += SignedDuration::from_hours(1);
    store
        .append(&[first.clone(), next.clone(), reading("b", 99, 7)])
        .await
        .unwrap();
    let scoped = store.scoped("tenant", "a").await.unwrap();

    // The same export spans both tiers after the first day settles.
    for archived in [false, true] {
        if archived {
            archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
        }
        let deliveries = scoped
            .series("11111111115")
            .unwrap()
            .range(D20, D21 + SignedDuration::from_hours(24))
            .collect_deliveries()
            .await
            .unwrap();
        assert_eq!(deliveries.len(), 2);
        for (actual, expected) in deliveries.iter().zip([&first, &next]) {
            assert_eq!(actual.version, expected.version);
            assert_eq!(actual.extra, expected.extra);
            assert_eq!(actual.recorded_at, expected.recorded_at);
            assert_eq!(actual.series.intervals, expected.series.intervals);
        }
    }
}

#[tokio::test]
async fn one_tenants_correction_does_not_supersede_anothers_reading() {
    let (store, _w) = store_with_tenant_identity().await;

    // Same MaLo, same interval, two tenants. B's version is higher.
    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();
    store
        .append(&[reading("b", 40, 20_260_725_000_002)])
        .await
        .unwrap();

    let total = sum_kwh(&store, "SELECT CAST(SUM(value) AS BIGINT) FROM readings").await;
    assert_eq!(total, 50, "both tenants' readings survive: 10 + 40");

    let rows = sum_kwh(&store, "SELECT COUNT(*) FROM readings").await;
    assert_eq!(rows, 2, "two readings, not one");
}

#[tokio::test]
async fn a_correction_within_one_tenant_still_supersedes() {
    // The identity column must not break resolution, only scope it.
    let (store, _w) = store_with_tenant_identity().await;

    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();
    store
        .append(&[reading("a", 40, 20_260_725_000_002)])
        .await
        .unwrap();

    let total = sum_kwh(&store, "SELECT CAST(SUM(value) AS BIGINT) FROM readings").await;
    assert_eq!(total, 40, "the correction wins within a tenant");
}

#[tokio::test]
async fn a_query_can_filter_by_tenant() {
    let (store, _w) = store_with_tenant_identity().await;

    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();
    store
        .append(&[reading("b", 40, 20_260_720_000_001)])
        .await
        .unwrap();

    let only_a = sum_kwh(
        &store,
        "SELECT CAST(SUM(value) AS BIGINT) FROM readings WHERE tenant = 'a'",
    )
    .await;
    assert_eq!(only_a, 10);
}

#[tokio::test]
async fn attribute_columns_round_trip_without_joining_the_identity() {
    let (store, _w) = store_with_tenant_identity().await;
    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();

    let batches = store
        .sql("SELECT bilanzkreis FROM readings")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    use datafusion::arrow::array::AsArray;
    assert_eq!(batches[0].column(0).as_string::<i32>().value(0), "BK-1");
}

#[tokio::test]
async fn collect_resolved_recovers_attribute_columns_on_the_typed_read() {
    // A `MeasurementSeries` carries neither the commodity nor the deployment's
    // declared columns, so a caller reconstructing domain rows would have to
    // hard-code them back. `collect_resolved` folds them from the newest
    // contributing delivery instead.
    let (store, _w) = store_with_tenant_identity().await;
    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();

    let resolved = store
        .series("11111111115")
        .unwrap()
        .column_eq("tenant", ScalarValue::Utf8(Some("a".to_string())))
        .unwrap()
        .range(D20, D21)
        .collect_resolved()
        .await
        .unwrap()
        .expect("the range holds a reading");

    assert_eq!(
        resolved.extra.get("bilanzkreis"),
        Some(&ScalarValue::Utf8(Some("BK-1".to_string()))),
        "the attribute column survives the typed read"
    );
    assert_eq!(
        resolved.extra.get("tenant"),
        Some(&ScalarValue::Utf8(Some("a".to_string()))),
        "the identity column is recovered too"
    );
    assert_eq!(resolved.series.intervals.len(), 1);
}

#[tokio::test]
async fn an_unscoped_typed_read_refuses_to_fold_two_tenants() {
    // `series()` filters by measuring point, two tenants report the same one,
    // and version resolution leaves a row per tenant per interval — so a fold
    // would produce a `MeasurementSeries` with two intervals at every instant.
    // `aggregate` sums them: the month doubles, with one tenant's readings
    // inside the other's series.
    let (store, _w) = store_with_tenant_identity().await;
    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();
    store
        .append(&[reading("b", 25, 20_260_720_000_001)])
        .await
        .unwrap();

    let err = store
        .series("11111111115")
        .unwrap()
        .range(D20, D21)
        .collect()
        .await
        .expect_err("a series that spans tenants is not a series")
        .to_string();
    assert!(err.contains("two readings"), "{err}");
    assert!(err.contains("tenant="), "{err}");

    // Naming the tenant is the whole of the fix, and it returns that tenant's
    // reading rather than the sum of both.
    let scoped = store
        .series("11111111115")
        .unwrap()
        .column_eq("tenant", ScalarValue::Utf8(Some("a".to_string())))
        .unwrap()
        .range(D20, D21)
        .collect()
        .await
        .unwrap()
        .expect("tenant a has a reading");
    assert_eq!(scoped.intervals.len(), 1);
    assert_eq!(
        scoped.intervals[0].value(),
        rust_decimal::Decimal::new(10, 0)
    );

    // …and so is scoping the session, which is what a service exposing SQL uses.
    let confined = store.scoped("tenant", "b").await.unwrap();
    let only_b = confined
        .series("11111111115")
        .unwrap()
        .range(D20, D21)
        .collect()
        .await
        .unwrap()
        .expect("tenant b has a reading");
    assert_eq!(
        only_b.intervals[0].value(),
        rust_decimal::Decimal::new(25, 0)
    );
}

#[tokio::test]
async fn caller_supplied_sql_cannot_step_outside_the_query_surface() {
    // A row scope is enforced inside a table provider, so it can only confine
    // statements that go *through* one. DataFusion's SQL surface is wider than
    // `SELECT`, and three of its statements never touch a provider at all:
    //
    //   CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '<warehouse>/…'
    //
    // reads the cold tier's own Parquet — every tenant's rows, unscoped — and
    // `ctx.sql` *executes* DDL while planning it, so it is one round trip from
    // any surface that runs caller-supplied SQL. `COPY … TO` is the same door in
    // the other direction.
    let (store, warehouse) = store_with_tenant_identity().await;
    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();

    let scoped = store.scoped("tenant", "a").await.unwrap();
    let escape = warehouse.path().join("escape.parquet");

    for sql in [
        format!(
            "CREATE EXTERNAL TABLE leak STORED AS PARQUET LOCATION '{}'",
            warehouse.path().display()
        ),
        format!(
            "COPY (SELECT 1 AS a) TO '{}' STORED AS PARQUET",
            escape.display()
        ),
        "CREATE TABLE leak2 AS SELECT 1 AS a".to_string(),
        "INSERT INTO readings_versions SELECT * FROM readings_versions".to_string(),
        "DROP TABLE readings".to_string(),
        "SET datafusion.execution.batch_size = 1".to_string(),
        // The wrapper that made a root-only check useless: planning a COPY is
        // what performs it, so EXPLAIN does not make it harmless.
        format!(
            "EXPLAIN COPY (SELECT 1 AS a) TO '{}' STORED AS PARQUET",
            escape.display()
        ),
    ] {
        let err = scoped
            .query(&sql)
            .await
            .err()
            .unwrap_or_else(|| panic!("{sql} was accepted"));
        assert!(
            err.to_string().contains("not accepted here"),
            "{sql} failed for the wrong reason: {err}"
        );
    }

    assert!(!escape.exists(), "no statement may write a file");

    // And an ordinary query still works, scoped.
    let rows = scoped
        .query("SELECT COUNT(*) AS n FROM readings")
        .await
        .expect("a query is a query")
        .to_json()
        .unwrap();
    assert_eq!(rows[0]["n"].as_i64(), Some(1));

    // `EXPLAIN SELECT` is a read, and stays available.
    assert!(scoped.query("EXPLAIN SELECT 1").await.is_ok());
}

#[tokio::test]
async fn a_missing_identity_value_is_rejected_rather_than_defaulted() {
    // Silently writing a null tenant would merge readings across tenants.
    let (store, _w) = store_with_tenant_identity().await;

    let mut incomplete = reading("a", 10, 20_260_720_000_001);
    incomplete.extra.remove("tenant");

    assert!(
        store.append(&[incomplete]).await.is_err(),
        "a declared identity column must have a value"
    );
}

#[tokio::test]
async fn identity_columns_survive_archival_into_the_cold_tier() {
    // Extra columns are threaded end to end — encoder, both
    // tables, the `ON CONFLICT` target, the scan projection and the resolution
    // `PARTITION BY`. The **archival** scan was missed, and it is the one path
    // that carries them from PostgreSQL into Iceberg. A tenant discriminator
    // that vanishes on archival makes every historical row unattributable, and
    // merges two tenants' history into one merge key.
    let (store, _w) = store_with_tenant_identity().await;

    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();
    store
        .append(&[reading("b", 40, 20_260_725_000_002)])
        .await
        .unwrap();

    // Seed the watermark at the start of the day, so the first window archived
    // is D20 itself. Without this the archiver starts at the epoch and spends
    // its window budget on empty 1970 days, and the test proves nothing.
    store
        .admin()
        .cold_store()
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            meterstore::watermark::ArchivalWindow::new(D20 - SignedDuration::from_hours(24), D20)
                .unwrap(),
            SignedDuration::from_hours(24),
            D20,
        )
        .await
        .expect("seed watermark");

    archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
    assert_eq!(
        store.watermark().await.unwrap().get(),
        D21,
        "the whole day must be in the cold tier"
    );

    let total = sum_kwh(&store, "SELECT CAST(SUM(value) AS BIGINT) FROM readings").await;
    assert_eq!(total, 50, "both tenants' readings must survive archival");

    let tenants = sum_kwh(
        &store,
        "SELECT COUNT(DISTINCT tenant) FROM readings WHERE tenant IS NOT NULL",
    )
    .await;
    assert_eq!(tenants, 2, "the discriminator must reach Iceberg");
}

#[tokio::test]
async fn the_overlap_exclusion_is_scoped_to_a_tenant() {
    // The failure a constraint built from the *core* merge key rather than the
    // actual primary key would produce: two operators reporting the same MaLo
    // and the same interval are two readings, and rejecting the second as an
    // overlap would be cross-tenant interference dressed up as data validation.
    let (store, _w) = store_with_tenant_identity().await;

    for tenant in ["9900000000003", "9900000000029"] {
        store
            .append(&[reading(tenant, 10, 20_260_720_000_001)])
            .await
            .unwrap_or_else(|e| panic!("{tenant} must be storable alongside the other: {e}"));
    }

    let result = store
        .query("SELECT COUNT(*) FROM readings")
        .await
        .expect("query");
    use meterstore::arrow::array::AsArray;
    let n = result.batches()[0]
        .column(0)
        .as_primitive::<meterstore::arrow::datatypes::Int64Type>()
        .value(0);
    assert_eq!(n, 2, "both tenants' readings survive");
}

#[tokio::test]
async fn a_coded_attribute_column_refuses_a_value_outside_its_vocabulary() {
    // `bilanzkreis` is declared with `coded_column(&["BK-1", "BK-2"])`, so a value
    // outside that set must fail at the DB CHECK, not be stored and read back as an
    // unknown code — the same guarantee sparte/unit/quality already carry.
    let (store, _w) = store_with_tenant_identity().await;

    let bad = reading("a", 10, 20_260_720_000_001).with_extra(
        "bilanzkreis",
        ScalarValue::Utf8(Some("BK-BOGUS".to_string())),
    );
    assert!(
        store.append(&[bad]).await.is_err(),
        "a bilanzkreis outside the coded vocabulary must be rejected"
    );

    // An allowed value still writes.
    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .expect("an allowed bilanzkreis must insert");
}

// ── A session confined to one tenant ─────────────────────────────────────────

#[tokio::test]
async fn an_export_under_another_tenants_scope_is_empty() {
    // A location's history handed to an eligible party [MsbG § 61 Abs. 1] goes
    // through the scope of whoever asked. Asked under the wrong tenant it holds
    // no rows — not an error, which would confirm the location exists there —
    // and the same holds once the rows have moved to the cold tier.
    let (store, _w) = store_with_tenant_identity().await;
    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .expect("tenant a");
    let (own, other) = (
        store.scoped("tenant", "a").await.expect("scope a"),
        store.scoped("tenant", "b").await.expect("scope b"),
    );

    for archived in [false, true] {
        if archived {
            archive_settled(&store, D20 + SignedDuration::from_hours(24)).await;
        }
        let export = |session: &MeterStore| {
            let session = session.clone();
            async move {
                session
                    .series("11111111115")
                    .expect("malo")
                    .export()
                    .await
                    .expect("an export, empty or not")
                    .num_rows()
            }
        };
        assert_eq!(export(&own).await, 1, "archived: {archived}");
        assert_eq!(export(&other).await, 0, "archived: {archived}");
    }
}

#[tokio::test]
async fn an_export_holds_one_partys_rows_as_known_at_the_instant_it_states() {
    // The file leaves the store: it names no tenant, so two tenants' readings of
    // one Marktlokation would read as duplicated intervals in one customer's hands.
    let (store, _w) = store_with_tenant_identity().await;
    let mut later = reading("a", 11, 20_260_720_000_002);
    later.recorded_at = Timestamp::now() + SignedDuration::from_hours(1);
    store
        .append(&[
            reading("a", 10, 20_260_720_000_001),
            reading("b", 99, 20_260_720_000_001),
            later,
        ])
        .await
        .expect("append");

    let err = store
        .series("11111111115")
        .expect("malo")
        .export()
        .await
        .expect_err("an unscoped export would merge two tenants");
    assert!(
        matches!(err, meterstore::Error::Config(_)) && err.to_string().contains("tenant"),
        "{err}"
    );

    let own = store
        .series("11111111115")
        .expect("malo")
        .column_eq("tenant", ScalarValue::Utf8(Some("a".to_string())))
        .expect("tenant is declared")
        .export()
        .await
        .expect("one party's history");
    let mut csv = Vec::new();
    own.write_csv(&mut csv).expect("csv");
    let csv = String::from_utf8(csv).expect("utf-8");
    assert_eq!(csv.lines().count(), 2, "a header and one interval: {csv}");
    // The correction is recorded after the `known_at` the file states, so
    // `as_known_at(known_at)` answers with the value before it.
    assert!(csv.contains("20260720000001"), "{csv}");
}

#[tokio::test]
async fn an_export_refuses_a_session_that_reads_one_tier() {
    // `known_at` says what the rows answer to. A cold-only session would hand
    // over a history missing the recent window under today's date, and a
    // hot-only one the reverse — both files would misstate themselves.
    let (store, _w) = store_with_tenant_identity().await;
    for mode in [
        meterstore::planner::ReadMode::Historical,
        meterstore::planner::ReadMode::Operational,
    ] {
        let one_tier = store.in_read_mode(mode).await.expect("session");
        let err = one_tier
            .series("11111111115")
            .expect("malo")
            .export()
            .await
            .expect_err("an export reads both tiers");
        assert!(
            matches!(err, meterstore::Error::Config(_)) && err.to_string().contains("as_known_at"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn a_scoped_session_confines_caller_supplied_sql_to_one_tenant() {
    // The point: `query` runs SQL the caller wrote, so a service exposing an
    // ad-hoc SQL endpoint has no way to add a tenant predicate — and a
    // deny-list of relation names is a boundary that holds until someone adds a
    // table. The predicate is injected into the plan instead, below the
    // projection, so no statement can omit it.
    let (store, _w) = store_with_tenant_identity().await;

    store
        .append(&[
            reading("a", 10, 20_260_720_000_001),
            reading("b", 99, 20_260_720_000_001),
        ])
        .await
        .expect("both tenants");

    let unscoped = count(&store, "SELECT COUNT(*) FROM readings").await;
    assert_eq!(unscoped, 2, "both tenants are there to be found");

    let scoped = store.scoped("tenant", "a").await.expect("scope");
    assert_eq!(count(&scoped, "SELECT COUNT(*) FROM readings").await, 1);

    // The raw audit relation is confined too — a caller reaching past the
    // resolved view must not step outside the scope.
    assert_eq!(
        count(&scoped, "SELECT COUNT(*) FROM readings_versions").await,
        1
    );

    // And a statement that names the other tenant explicitly still cannot see
    // it: the enforced predicate is conjoined with whatever the caller wrote.
    assert_eq!(
        count(&scoped, "SELECT COUNT(*) FROM readings WHERE tenant = 'b'").await,
        0,
        "a caller cannot select its way out of the scope"
    );

    // Nor by unioning, aliasing or sub-selecting around it.
    assert_eq!(
        count(
            &scoped,
            "SELECT COUNT(*) FROM (SELECT * FROM readings UNION ALL SELECT * FROM readings) t"
        )
        .await,
        2,
        "the scope applies to each scan, so the union is two scoped scans"
    );

    // The value the scoped session returns is the scoped tenant's.
    let total = count(&scoped, "SELECT CAST(SUM(value) AS BIGINT) FROM readings").await;
    assert_eq!(total, 10, "tenant b's 99 is not in this session at all");
}

/// A scope decides which rows a caller's expressions are evaluated on, not only
/// which rows come back: an expression that fails on another tenant's row names
/// that row's value in its error, and a filter's metrics count rows the caller
/// may not know exist.
#[tokio::test]
async fn a_scoped_sessions_expressions_never_see_another_tenants_rows() {
    let (store, _w) = store_with_tenant_identity().await;
    store
        .append(&[
            reading("a", 10, 20_260_720_000_001),
            reading("b", 99, 20_260_720_000_001),
        ])
        .await
        .expect("both tenants");
    let scoped = store.scoped("tenant", "a").await.expect("scope");

    for relation in ["readings_versions", "readings"] {
        for probe in [
            // Fails on every row that is not tenant a's, naming a value of it.
            "CASE WHEN tenant <> 'a' THEN CAST(malo_id AS INT) ELSE 0 END > 0",
            "CASE WHEN tenant <> 'a' THEN CAST(tenant AS INT) ELSE 0 END > 0",
        ] {
            let sql = format!("SELECT COUNT(*) FROM {relation} WHERE {probe}");
            match scoped.query(&sql).await {
                Ok(_) => assert_eq!(count(&scoped, &sql).await, 0, "{sql}"),
                Err(error) => panic!("{sql} was evaluated on another tenant's row: {error}"),
            }
        }
        let error = scoped
            .query(&format!("EXPLAIN ANALYZE SELECT * FROM {relation}"))
            .await
            .expect_err("its row counts cover every tenant in range");
        assert!(error.to_string().contains("EXPLAIN ANALYZE"), "{error}");
    }

    // Nothing to protect in an unscoped session, where it is the tuning tool.
    store
        .query("EXPLAIN ANALYZE SELECT * FROM readings")
        .await
        .expect("an unscoped session may measure its own query");
}

#[tokio::test]
async fn scoping_composes_and_does_not_come_off() {
    let (store, _w) = store_with_tenant_identity().await;
    store
        .append(&[
            reading("a", 10, 20_260_720_000_001),
            reading("b", 99, 20_260_720_000_001),
        ])
        .await
        .expect("both tenants");

    let scoped = store.scoped("tenant", "a").await.expect("scope");

    // A transaction-time read derived from a scoped store stays scoped: a
    // boundary a derived session drops is not a boundary.
    let then = scoped
        .as_known_at(ts("2027-01-01T00:00Z"))
        .await
        .expect("as_known_at");
    assert_eq!(count(&then, "SELECT COUNT(*) FROM readings").await, 1);
    assert_eq!(then.row_scope().len(), 1);

    // A scoped handle cannot be re-pointed at another tenant. That is the
    // escalation the scope exists to prevent: hand this store to less-trusted
    // code and it must not be able to widen itself.
    let err = scoped.scoped("tenant", "b").await.unwrap_err().to_string();
    assert!(err.contains("already scoped"), "{err}");
    assert!(err.contains("narrows"), "{err}");

    // Re-scoping to the same value is idempotent rather than an error.
    let same = scoped.scoped("tenant", "a").await.expect("idempotent");
    assert_eq!(count(&same, "SELECT COUNT(*) FROM readings").await, 1);

    // And the store it was derived from is unaffected.
    let other = store.scoped("tenant", "b").await.expect("scope b");
    assert_eq!(count(&other, "SELECT COUNT(*) FROM readings").await, 1);
}

#[tokio::test]
async fn only_a_merge_key_column_can_scope_a_session() {
    // Not taste: a merge-key column partitions *readings*, so filtering before
    // or after version resolution gives the same winner. An attribute column
    // would slice through one reading's version history, so a scoped read would
    // resolve to a different value rather than returning fewer rows.
    //
    // The rule is stated over the merge key rather than over the word
    // "identity", because a table that identifies a reading by its Messlokation
    // puts a *core* column in the key and must be scopable on it too.
    let (store, _w) = store_with_tenant_identity().await;

    let err = store
        .scoped("bilanzkreis", "BK-1")
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("merge key"), "{err}");
    assert!(
        err.contains("tenant"),
        "the message names what is available: {err}"
    );

    assert!(store.scoped("no_such_column", "x").await.is_err());
    assert!(store.scoped("malo_id", "41373559241").await.is_err());
}

#[tokio::test]
async fn a_scoped_handle_writes_only_inside_its_scope() {
    // A scope confines what a handle reaches, writes included. Refused before
    // anything is written, so the refusal is the whole effect.
    let (store, _w) = store_with_tenant_identity().await;
    let scoped = store.scoped("tenant", "a").await.expect("scope");

    let err = scoped
        .append(&[reading("b", 99, 20_260_720_000_001)])
        .await
        .expect_err("a tenant-a handle writing tenant b");
    assert!(matches!(err, meterstore::Error::Config(_)), "{err:?}");
    assert_eq!(count(&store, "SELECT COUNT(*) FROM readings").await, 0);

    let err = scoped
        .hot_writer()
        .await
        .expect("writer")
        .append(&[reading("b", 99, 20_260_720_000_001)])
        .await
        .expect_err("the bulk writer is confined too");
    assert!(matches!(err, meterstore::Error::Config(_)), "{err:?}");

    scoped
        .append(&[reading("a", 99, 20_260_720_000_001)])
        .await
        .expect("its own tenant");
    assert_eq!(count(&scoped, "SELECT COUNT(*) FROM readings").await, 1);
}

#[tokio::test]
async fn a_scoped_handle_cannot_store_another_tenants_cold_row_twice() {
    // A late correction is reconciled against what the session sees. A tenant-a
    // handle sees none of tenant b's stored rows, so a redelivered tenant-b
    // reading would find nothing and be written a second time.
    let (store, _w) = store_with_tenant_identity().await;
    store
        .append(&[reading("b", 40, 20_260_720_000_001)])
        .await
        .expect("tenant b");
    store
        .admin()
        .cold_store()
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            meterstore::watermark::ArchivalWindow::new(D20 - SignedDuration::from_hours(24), D20)
                .unwrap(),
            SignedDuration::from_hours(24),
            D20,
        )
        .await
        .expect("seed watermark");
    archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;

    let scoped = store.scoped("tenant", "a").await.expect("scope");
    scoped
        .append(&[reading("b", 40, 20_260_720_000_001)])
        .await
        .expect_err("outside the scope");

    assert_eq!(
        count(
            &store,
            "SELECT COUNT(*) FROM readings_versions WHERE tenant = 'b'"
        )
        .await,
        1
    );
}

/// A scalar `i64` from a query against `store`.
async fn count(store: &MeterStore, sql: &str) -> i64 {
    use meterstore::arrow::array::AsArray;
    let result = store.query(sql).await.expect("query");
    result.batches()[0]
        .column(0)
        .as_primitive::<meterstore::arrow::datatypes::Int64Type>()
        .value(0)
}

/// The audit that finds the mistake this whole suite exists to prevent, *after*
/// it has been made.
///
/// Declaring a tenant discriminator as an attribute is legal, writes succeed, and
/// nothing raises an error — so the only way to detect it is to ask the stored
/// rows whether the column behaves like identity. Here `tenant` is correctly an
/// identity column and `bilanzkreis` an attribute, so the report is the clean
/// one; the counts are what an operator compares against.
#[tokio::test]
async fn the_attribute_audit_reads_the_declaration_back_off_the_data() {
    let (store, _w) = store_with_tenant_identity().await;

    // Two tenants, one measuring point and interval. `tenant` is in the merge
    // key, so these are two keys rather than one.
    store
        .append(&[reading("a", 10, 20_260_720_000_001)])
        .await
        .unwrap();
    store
        .append(&[reading("b", 40, 20_260_725_000_002)])
        .await
        .unwrap();

    let audit = store
        .admin()
        .audit_attribute_column("bilanzkreis")
        .await
        .unwrap();
    assert_eq!(audit.merge_keys, 2);
    assert_eq!(audit.merge_keys_with_several_values, 0);
    assert_eq!(audit.widest, 1);
    assert!(audit.is_measurable());
    assert_eq!(audit.repetition_ratio(), 0.0);

    // A correction restating the attribute is the ordinary case a real attribute
    // column produces, and it must not read as a mis-declaration on its own.
    let mut restated = reading("a", 11, 20_260_726_000_003);
    restated = restated.with_extra("bilanzkreis", ScalarValue::Utf8(Some("BK-2".to_string())));
    store.append(&[restated]).await.unwrap();

    let audit = store
        .admin()
        .audit_attribute_column("bilanzkreis")
        .await
        .unwrap();
    assert_eq!(
        audit.merge_keys, 2,
        "still two keys — a correction is not one"
    );
    assert_eq!(
        audit.merge_keys_with_several_values, 1,
        "tenant a's key now carries both Bilanzkreise across its versions"
    );
    assert_eq!(audit.widest, 2);
    assert_eq!(audit.repetition_ratio(), 0.5);

    // An identity column has nothing to answer, and a typo must not come back
    // clean: both are refused rather than reported.
    for name in ["tenant", "malo_id", "no_such_column"] {
        assert!(
            store.admin().audit_attribute_column(name).await.is_err(),
            "{name} is not a declared attribute column"
        );
    }

    // And the sweep over every declared attribute column reaches the same answer.
    let all = store.admin().audit_attribute_columns().await.unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].column, "bilanzkreis");
    assert_eq!(all[0].merge_keys_with_several_values, 1);
}

/// A settlement price belongs to the versioned assertion, while the billing
/// group remains a descriptive attribute. A replay compares only the former.
#[tokio::test]
async fn assertion_attributes_identify_replays_on_both_tiers() {
    use meterstore::session::Effect;

    let (store, _warehouse) = store_with_columns(|config| {
        config.assertion_column(Field::new("spot", DataType::Utf8, true))
    })
    .await;
    let site = store.scoped("tenant", "ems").await.unwrap();
    let original = reading("ems", 10, 1);
    let mut priced =
        reading("ems", 10, 2).with_extra("spot", ScalarValue::Utf8(Some("-1.25".into())));
    priced.recorded_at += SignedDuration::from_hours(1);
    let duplicate = original
        .clone()
        .with_extra("bilanzkreis", ScalarValue::Utf8(Some("BK-2".into())));
    let null_to_zero = original
        .clone()
        .with_extra("spot", ScalarValue::Utf8(Some("0".into())));
    let price_to_zero = priced
        .clone()
        .with_extra("spot", ScalarValue::Utf8(Some("0".into())));
    let conflict = |err: meterstore::Error| {
        assert!(err.to_string().contains("spot"), "{err}");
        assert!(
            matches!(err, meterstore::Error::IntegrityViolation { ref constraint, .. } if constraint.as_deref() == Some("version_identifies_one_assertion")),
            "{err}"
        );
    };
    site.append(std::slice::from_ref(&original)).await.unwrap();
    assert_eq!(
        site.append(std::slice::from_ref(&duplicate))
            .await
            .unwrap()
            .hot_rows,
        0
    );
    conflict(
        site.append(std::slice::from_ref(&null_to_zero))
            .await
            .unwrap_err(),
    );

    let writer = site.hot_writer().await.unwrap();
    // The insert and its conflict check share one transaction. A valid version
    // beside a conflicting replay cannot leak through the bulk writer.
    conflict(
        writer
            .append(&[priced.clone(), null_to_zero.clone()])
            .await
            .unwrap_err(),
    );
    let only = site.append(std::slice::from_ref(&priced)).await.unwrap();
    assert_eq!(only.hot_rows, 1);
    assert_eq!(
        only.displacements[0]
            .superseded
            .as_ref()
            .unwrap()
            .assertion_attributes["spot"],
        None
    );
    assert_eq!(
        only.displacements[0].written.assertion_attributes["spot"].as_deref(),
        Some("-1.25")
    );
    conflict(
        site.append(std::slice::from_ref(&price_to_zero))
            .await
            .unwrap_err(),
    );

    archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
    for replay in [&original, &priced] {
        let result = site.append(std::slice::from_ref(replay)).await.unwrap();
        assert_eq!((result.hot_rows, result.cold_rows), (0, 0));
        assert_eq!(result.displacements[0].effect, Effect::Duplicate);
    }
    conflict(site.append(&[null_to_zero]).await.unwrap_err());
    conflict(
        site.append(std::slice::from_ref(&price_to_zero))
            .await
            .unwrap_err(),
    );

    let mut zero = price_to_zero;
    zero.version = priced.version.next().unwrap();
    zero.recorded_at += SignedDuration::from_hours(1);
    assert_eq!(
        site.append(std::slice::from_ref(&zero))
            .await
            .unwrap()
            .cold_rows,
        1
    );

    for (at, predicate) in [
        (original.recorded_at, "spot IS NULL"),
        (priced.recorded_at, "spot = '-1.25'"),
        (zero.recorded_at, "spot = '0'"),
    ] {
        let historical = site.as_known_at(at).await.unwrap();
        assert_eq!(
            sum_kwh(
                &historical,
                &format!("SELECT COUNT(*) FROM readings WHERE {predicate}")
            )
            .await,
            1
        );
    }

    // Reasserting an older version's price over the current winner, which
    // differs only in that attribute, authors a new version above it.
    let mut reapplied = priced;
    reapplied.version = zero.version.clone();
    let reapplied = site.correct_if_current(&[reapplied]).await.unwrap();
    assert_eq!(reapplied[0].effect, Effect::Superseded);
    assert_eq!(
        sum_kwh(&site, "SELECT COUNT(*) FROM readings WHERE spot = '-1.25'").await,
        1
    );
}

#[tokio::test]
async fn single_tier_rejection_and_retry_preserve_both_visible_histories() {
    let (store, _warehouse) = store_with_columns(|c| c.require_single_tier(true)).await;
    let scoped = store.scoped("tenant", "a").await.unwrap();
    let originals = [reading_at(D20, "a", 10, 1), reading_at(D21, "a", 20, 1)];
    assert_eq!(scoped.append(&originals).await.unwrap().hot_rows, 2);
    archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
    assert_eq!(store.watermark().await.unwrap().get(), D21);

    let both = r#"SELECT "from", version, value FROM readings_versions ORDER BY "from", version"#;
    let before = scoped.query(both).await.unwrap().to_json().unwrap();
    assert_eq!(before.len(), 2);
    let mixed = [reading_at(D21, "a", 21, 4), reading_at(D20, "a", 11, 1)];
    for _ in 0..2 {
        let error = scoped.append(&mixed).await.unwrap_err();
        assert!(!error.is_retryable());
        assert!(
            matches!(error, meterstore::Error::MixedTierBatch { table, watermark }
            if table == TABLE && watermark.get() == D21)
        );
        assert_eq!(scoped.query(both).await.unwrap().to_json().unwrap(), before);
    }

    let writer = scoped.hot_writer().await.unwrap();
    assert!(matches!(
        writer.append(&mixed).await,
        Err(meterstore::Error::MixedTierBatch { .. })
    ));
    assert_eq!(scoped.query(both).await.unwrap().to_json().unwrap(), before);

    assert_eq!(
        scoped
            .append(&[reading_at(D20, "a", 11, 2)])
            .await
            .unwrap()
            .cold_rows,
        1
    );
    assert_eq!(scoped.append(&mixed[..1]).await.unwrap().hot_rows, 1);
}

/// A conditional write over two intervals preserves each delivery's timestamp
/// and matches checked identities in the spelling they are stored in.
#[tokio::test]
async fn conditional_writes_preserve_identity_and_transaction_time_per_delivery() {
    let (store, _warehouse) = store_with_columns(|c| {
        c.identity_column(meterstore::checked_column(
            "grid_meter",
            meterstore::ValueCheck::Melo,
            false,
        ))
    })
    .await;
    let make = |slot, version, quantity, recorded_at| {
        let mut delivery = reading("ems", quantity, version).with_extra(
            "grid_meter",
            ScalarValue::Utf8(Some(" de0001234567890123456789012345678 ".into())),
        );
        delivery.series.intervals = vec![
            metering::series::interval::MeterInterval::quarter_hour(
                slot,
                rust_decimal::Decimal::new(quantity, 0),
                metering::QualityFlag::Measured,
            )
            .unwrap(),
        ];
        delivery.recorded_at = recorded_at;
        delivery
    };
    let later_slot = D20 + SignedDuration::from_mins(15);
    store
        .append(&[make(D20, 10, 1, D21), make(later_slot, 10, 2, D21)])
        .await
        .unwrap();
    let first = D21 + SignedDuration::from_hours(1);
    let second = first + SignedDuration::from_hours(1);
    let report = store
        .correct_if_current(&[make(D20, 10, 3, first), make(later_slot, 10, 4, second)])
        .await
        .unwrap();
    assert_eq!(report.len(), 2);
    assert!(
        report
            .iter()
            .all(|d| d.effect == meterstore::session::Effect::Superseded)
    );
    let historical = store.as_known_at(first).await.unwrap();
    assert_eq!(
        sum_kwh(
            &historical,
            "SELECT CAST(SUM(value) AS BIGINT) FROM readings"
        )
        .await,
        5
    );
    assert_eq!(
        sum_kwh(&store, "SELECT CAST(SUM(value) AS BIGINT) FROM readings").await,
        7
    );
}

/// The quantity is unchanged in every delivery. Only the selected term distinguishes versions.
#[tokio::test]
async fn selected_native_terms_identify_a_replay_on_both_tiers() {
    use metering::{MeterInterval, QualityFlag, Unit};
    use meterstore::{ReplayField, session::Effect};

    let (store, _warehouse) = store_with_columns(|c| {
        c.assert_on(ReplayField::Quality)
            .assert_on(ReplayField::Span)
            .assert_on(ReplayField::Unit)
    })
    .await;
    let mut original = reading("gas", 10, 1);
    gas_without_a_named_unit(&mut original);
    let interval = &original.series.intervals[0];
    let with_interval = |end, quality| {
        let mut delivery = original.clone();
        delivery.series.resolution = None;
        delivery.series.intervals =
            vec![MeterInterval::new(interval.from(), end, interval.value(), quality).unwrap()];
        delivery
    };
    let changes = [
        (
            "quality",
            with_interval(interval.to(), QualityFlag::Estimated),
        ),
        (
            "to",
            with_interval(
                interval.to() + SignedDuration::from_micros(1),
                interval.quality(),
            ),
        ),
        ("unit", original.clone().in_unit(Unit::CubicMetre)),
    ];
    let same_end = with_interval(
        interval.to() + SignedDuration::from_nanos(1),
        interval.quality(),
    );
    store.append(std::slice::from_ref(&original)).await.unwrap();

    for cold in [false, true] {
        if cold {
            archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
            assert!(D20 < store.watermark().await.unwrap().get());
        }
        for (field, delivery) in &changes {
            let err = store
                .append(std::slice::from_ref(delivery))
                .await
                .unwrap_err();
            assert!(
                matches!(&err, meterstore::Error::IntegrityViolation {constraint: Some(name), detail, ..}
                    if name == "version_identifies_one_assertion" && detail.contains(&format!("{field:?}"))),
                "{err}"
            );
        }
        let same = store.append(std::slice::from_ref(&same_end)).await.unwrap();
        assert_eq!(same.displacements[0].effect, Effect::Duplicate);
        assert_eq!(same.total(), 0);

        // An otherwise insertable version alongside a conflict rolls back.
        let conflict = &[reading("another", 10, 1), changes[0].1.clone()];
        if cold {
            assert!(store.append(conflict).await.is_err());
        } else {
            assert!(
                store
                    .hot_writer()
                    .await
                    .unwrap()
                    .append(conflict)
                    .await
                    .is_err()
            );
        }
        assert_eq!(
            sum_kwh(
                &store,
                "SELECT COUNT(*) FROM readings_versions WHERE tenant = 'another'"
            )
            .await,
            0
        );
    }
}

#[tokio::test]
async fn selecting_quality_leaves_unit_and_span_descriptive() {
    use metering::{MeterInterval, Unit};
    let (store, _warehouse) =
        store_with_columns(|c| c.assert_on(meterstore::ReplayField::Quality)).await;
    let mut original = reading("gas", 10, 1);
    gas_without_a_named_unit(&mut original);
    store.append(std::slice::from_ref(&original)).await.unwrap();
    let mut changed = original.in_unit(Unit::CubicMetre);
    changed.series.resolution = None;
    let interval = &changed.series.intervals[0];
    changed.series.intervals = vec![
        MeterInterval::new(
            interval.from(),
            interval.to() + SignedDuration::from_secs(1),
            interval.value(),
            interval.quality(),
        )
        .unwrap(),
    ];
    for cold in [false, true] {
        if cold {
            archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
        }
        assert_eq!(
            store
                .append(std::slice::from_ref(&changed))
                .await
                .unwrap()
                .total(),
            0
        );
    }
}

/// Exactly one correction consumes a slot's current scoped version. Two
/// contenders carrying the same values both succeed, and the effect says which
/// one made the transition: `Superseded` for the one that published,
/// `Duplicate` for the one that found it already published — which is also
/// what a retry after a lost acknowledgement finds. A contender with other
/// values is refused.
#[tokio::test]
async fn a_predecessor_can_be_consumed_once_per_identity_in_either_tier() {
    let (store, _warehouse) = store_with_tenant_identity().await;
    let a = store.scoped("tenant", "a").await.unwrap();
    let b = store.scoped("tenant", "b").await.unwrap();
    let original = reading("a", 10, 7);
    let mut change = reading("a", 25, 7);
    change.recorded_at += SignedDuration::from_hours(1);
    let absent = a
        .correct_if_current(std::slice::from_ref(&change))
        .await
        .unwrap_err();
    assert!(matches!(
        absent,
        meterstore::Error::PredecessorMismatch { actual: None, .. }
    ));
    store
        .append(&[original, reading("b", 20, 30)])
        .await
        .unwrap();

    let mut wrong_scope = change.clone();
    wrong_scope.version = ScopedVersion::new(
        VersionScope::for_interval("9910000000010", D20, Sparte::Strom).unwrap(),
        change.version.version(),
    );
    let wrong = a
        .correct_if_current(std::slice::from_ref(&wrong_scope))
        .await
        .unwrap_err();
    assert!(
        matches!(wrong, meterstore::Error::PredecessorMismatch { actual: Some(ref actual), .. } if actual == &change.version)
    );
    assert!(
        b.correct_if_current(std::slice::from_ref(&change))
            .await
            .is_err()
    );
    let mut empty = change.clone();
    empty.series.intervals.clear();
    assert!(
        a.correct_if_current(std::slice::from_ref(&empty))
            .await
            .is_err()
    );
    let mut multiple = change.clone();
    multiple
        .series
        .intervals
        .push(change.series.intervals[0].clone());
    assert!(
        a.correct_if_current(std::slice::from_ref(&multiple))
            .await
            .is_err()
    );

    for archived in [false, true] {
        if archived {
            archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
            assert!(store.watermark().await.unwrap().get() > D20);
        }
        let deliveries = a
            .series(change.series.malo_id)
            .unwrap()
            .range(D20, D21)
            .collect_deliveries()
            .await
            .unwrap();
        let [observed] = deliveries.as_slice() else {
            panic!("one slot")
        };
        assert_eq!(observed.version, change.version);
        let expected = observed.version.clone();
        let next = expected.next().unwrap();
        let other = store.scoped("tenant", "a").await.unwrap();
        let (left, right) = tokio::join!(
            a.correct_if_current(std::slice::from_ref(&change)),
            other.correct_if_current(std::slice::from_ref(&change))
        );
        let (mut left, mut right) = (left.unwrap(), right.unwrap());
        let (success, replay) = match (left[0].effect, right[0].effect) {
            (meterstore::session::Effect::Superseded, meterstore::session::Effect::Duplicate) => {
                (left.remove(0), right.remove(0))
            }
            (meterstore::session::Effect::Duplicate, meterstore::session::Effect::Superseded) => {
                (right.remove(0), left.remove(0))
            }
            pair => panic!("exactly one correction publishes: {pair:?}"),
        };
        assert_eq!(replay.written.version, next);
        // A contender with other values against the same predecessor is a
        // competing correction, not a replay.
        let mut competing = change.clone();
        competing.series.intervals[0] = metering::MeterInterval::new(
            change.series.intervals[0].from(),
            change.series.intervals[0].to(),
            rust_decimal::Decimal::new(99, 0),
            change.series.intervals[0].quality(),
        )
        .unwrap();
        let failure = a
            .correct_if_current(std::slice::from_ref(&competing))
            .await
            .unwrap_err();
        assert!(!failure.is_retryable());
        assert!(
            matches!(failure, meterstore::Error::PredecessorMismatch { expected: ref exp, actual: Some(ref actual), .. } if exp == &expected && actual == &next)
        );
        assert_eq!(success.effect, meterstore::session::Effect::Superseded);
        assert_eq!(success.superseded.unwrap().version, expected);
        assert_eq!(success.written.version, next);
        assert_eq!(success.written.recorded_at, change.recorded_at);
        assert_eq!(success.identity, [("tenant".to_string(), "a".to_string())]);
        let independent = reading("a", 70, next.version().get() + 2);
        a.append(std::slice::from_ref(&independent)).await.unwrap();
        change.version = next;
        let stale = a
            .correct_if_current(std::slice::from_ref(&change))
            .await
            .unwrap_err();
        assert!(
            matches!(stale, meterstore::Error::PredecessorMismatch { actual: Some(ref actual), .. } if actual == &independent.version)
        );
        change.version = independent.version;
        change.recorded_at += SignedDuration::from_hours(1);
    }
    assert_eq!(count(&b, "SELECT COUNT(*) FROM readings_versions").await, 1);
    assert_eq!(count(&a, "SELECT COUNT(*) FROM readings_versions").await, 5);
}

/// Fifteen-minute slot `n` of 20 July, for tenant `a`.
fn slot(n: i64, kwh: i64, version: u128) -> StoredSeries {
    reading_at(D20 + SignedDuration::from_mins(15 * n), "a", kwh, version)
}

/// A correction approved against several slots is published whole or not at
/// all: a predecessor that moved after the approval refuses every successor,
/// on the hot tier and below the watermark alike. Committing slot by slot
/// would leave the earlier slots corrected under an approval that no longer
/// holds, with no operation that could take them back.
#[tokio::test]
async fn a_correction_batch_lands_whole_or_not_at_all_in_either_tier() {
    let (store, _warehouse) = store_with_tenant_identity().await;
    let a = store.scoped("tenant", "a").await.unwrap();
    let originals: Vec<_> = (0..8).map(|n| slot(n, 10, 7)).collect();
    a.append(&originals).await.unwrap();
    let mut approved: Vec<_> = (0..8)
        .map(|n| {
            let mut s = slot(n, 99, 7);
            s.recorded_at += SignedDuration::from_hours(1);
            s
        })
        .collect();

    for archived in [false, true] {
        if archived {
            archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
            assert!(store.watermark().await.unwrap().get() > D20);
        }
        let rows = count(&a, "SELECT COUNT(*) FROM readings_versions").await;

        // Slot 5 moves after the approval was made.
        let moved = slot(5, 50, approved[5].version.version().get() + 2);
        a.append(std::slice::from_ref(&moved)).await.unwrap();
        let refused = a.correct_if_current(&approved).await.unwrap_err();
        assert!(!refused.is_retryable());
        match refused {
            meterstore::Error::PredecessorMismatch {
                ref slot,
                ref actual,
                ..
            } => {
                assert_eq!(
                    slot.from,
                    D20 + SignedDuration::from_mins(75),
                    "names slot 5"
                );
                assert_eq!(actual.as_ref(), Some(&moved.version));
            }
            other => panic!("expected PredecessorMismatch, got {other:?}"),
        }
        assert_eq!(
            count(&a, "SELECT COUNT(*) FROM readings_versions").await,
            rows + 1,
            "only the independent delivery was written (archived: {archived})"
        );

        // Re-approved against what slot 5 now holds, the whole day lands.
        approved[5].version = moved.version.clone();
        let written = a.correct_if_current(&approved).await.unwrap();
        assert_eq!(written.len(), 8);
        for (n, (displacement, correction)) in written.iter().zip(&approved).enumerate() {
            assert_eq!(
                displacement.from,
                D20 + SignedDuration::from_mins(15 * n as i64)
            );
            assert_eq!(
                displacement.superseded.as_ref().unwrap().version,
                correction.version
            );
            assert_eq!(
                displacement.written.version,
                correction.version.next().unwrap()
            );
        }

        // An exact repeat — a retry after a lost acknowledgement — finds the
        // day already published: every slot answered, nothing appended.
        let landed = count(&a, "SELECT COUNT(*) FROM readings_versions").await;
        let repeat = a.correct_if_current(&approved).await.unwrap();
        assert!(
            repeat
                .iter()
                .all(|d| d.effect == meterstore::session::Effect::Duplicate),
            "{repeat:?}"
        );
        assert_eq!(
            count(&a, "SELECT COUNT(*) FROM readings_versions").await,
            landed,
            "a retry appends nothing (archived: {archived})"
        );
        for (correction, displacement) in approved.iter_mut().zip(&written) {
            correction.version = displacement.written.version.clone();
            correction.recorded_at += SignedDuration::from_hours(1);
        }
    }
}

/// Of two approvals sharing a slot and its predecessor, one commits; the other
/// writes nothing, including on the slots only it named.
#[tokio::test]
async fn overlapping_correction_batches_commit_exactly_one_in_either_tier() {
    let (store, _warehouse) = store_with_tenant_identity().await;
    let a = store.scoped("tenant", "a").await.unwrap();
    let other = store.scoped("tenant", "a").await.unwrap();
    a.append(&(0..8).map(|n| slot(n, 10, 7)).collect::<Vec<_>>())
        .await
        .unwrap();
    let mut version = 7;
    for archived in [false, true] {
        if archived {
            archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
        }
        let rows = count(&a, "SELECT COUNT(*) FROM readings_versions").await;
        let left: Vec<_> = (0..5).map(|n| slot(n, 20, version)).collect();
        let right: Vec<_> = (3..8).map(|n| slot(n, 30, version)).collect();
        let (l, r) = tokio::join!(
            a.correct_if_current(&left),
            other.correct_if_current(&right)
        );
        let won = match (l, r) {
            (Ok(won), Err(lost)) | (Err(lost), Ok(won)) => {
                // A lost snapshot race is retryable; its retry finds the shared
                // slots consumed.
                assert!(matches!(
                    lost,
                    meterstore::Error::PredecessorMismatch { .. }
                        | meterstore::Error::ConcurrentWrite
                ));
                won
            }
            pair => panic!("exactly one approval must commit: {pair:?}"),
        };
        assert_eq!(won.len(), 5);
        assert_eq!(
            count(&a, "SELECT COUNT(*) FROM readings_versions").await,
            rows + 5,
            "archived: {archived}"
        );
        // Bring every slot to one version for the next round.
        version += 2;
        a.append(&(0..8).map(|n| slot(n, 10, version)).collect::<Vec<_>>())
            .await
            .unwrap();
    }
}

/// A correction the store cannot make atomic is refused before anything is
/// written: slots on both sides of the watermark, or one slot named twice.
#[tokio::test]
async fn a_correction_batch_the_store_cannot_make_atomic_is_refused() {
    let (store, _warehouse) = store_with_tenant_identity().await;
    let a = store.scoped("tenant", "a").await.unwrap();
    a.append(&[slot(0, 10, 7), slot(1, 10, 7)]).await.unwrap();

    let twice = a
        .correct_if_current(&[slot(0, 20, 7), slot(0, 30, 7)])
        .await
        .unwrap_err();
    assert!(
        matches!(twice, meterstore::Error::Encode { .. }),
        "{twice:?}"
    );
    assert!(matches!(
        a.correct_if_current(&[]).await,
        Err(meterstore::Error::Encode { .. })
    ));

    // Every series passes the session's scope, not only the first: a second
    // tenant's slot inside tenant a's approval writes nothing for either.
    let before = count(&store, "SELECT COUNT(*) FROM readings_versions").await;
    let foreign = a
        .correct_if_current(&[slot(1, 20, 7), reading_at(D20, "b", 20, 7)])
        .await
        .unwrap_err();
    // The scope refusal, before any predecessor is read.
    assert!(
        matches!(foreign, meterstore::Error::Config(_)),
        "{foreign:?}"
    );
    assert_eq!(
        count(&store, "SELECT COUNT(*) FROM readings_versions").await,
        before
    );

    archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
    let watermark = store.watermark().await.unwrap().get();
    let hot = reading_at(watermark, "a", 10, 7);
    a.append(std::slice::from_ref(&hot)).await.unwrap();
    let rows = count(&a, "SELECT COUNT(*) FROM readings_versions").await;
    let mixed = a
        .correct_if_current(&[slot(0, 20, 7), reading_at(watermark, "a", 20, 7)])
        .await
        .unwrap_err();
    assert!(
        matches!(mixed, meterstore::Error::MixedTierBatch { .. }),
        "{mixed:?}"
    );
    assert_eq!(
        count(&a, "SELECT COUNT(*) FROM readings_versions").await,
        rows
    );
}

#[tokio::test]
async fn tenant_settlement_rehearsal() {
    use meterstore::planner::SnapshotSelector;
    use meterstore::{Database, ErasureQuery, SubjectRegistry};
    for dedicated in [false, true] {
        let url = meterstore::testkit::postgres::fresh_database()
            .await
            .unwrap();
        if dedicated {
            let sql = sqlx::PgPool::connect(&url).await.unwrap();
            sqlx::query("CREATE SCHEMA north")
                .execute(&sql)
                .await
                .unwrap();
            sqlx::query("CREATE SCHEMA south")
                .execute(&sql)
                .await
                .unwrap();
        }
        let registry = async |tenant: &str, rotate: bool| {
            let dsn = if dedicated {
                format!("{url}&options=-csearch_path%3D{tenant}")
            } else {
                url.clone()
            };
            let db = Database::connect(&dsn).await.unwrap();
            let registry = if rotate {
                SubjectRegistry::with_erasure_keys(db, &[&[2; 32], &[1; 32]]).unwrap()
            } else {
                SubjectRegistry::with_erasure_secret(db, &[1; 32]).unwrap()
            };
            let registry = if dedicated {
                registry
            } else {
                registry.with_namespace(tenant).unwrap()
            };
            registry.create_tables().await.unwrap();
            registry
        };
        let north = registry("north", false).await;
        let south = registry("south", false).await;
        north.register_in_epoch("same", 2026).await.unwrap();
        let other = south.register_in_epoch("same", 2026).await.unwrap();
        let (store, _warehouse) = store_with_tenant_identity().await;
        let original = || reading("north", 10, 20_260_720_000_001);
        store
            .append(&[original(), reading("south", 30, 20_260_720_000_001)])
            .await
            .unwrap();
        store.append(&[original()]).await.unwrap();
        archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
        assert_eq!(store.watermark().await.unwrap().get(), D21);
        let id = store.admin().snapshots().await.unwrap()[0].snapshot_id;
        let mut correction = reading("north", 12, 20_260_728_000_002);
        correction.recorded_at = ts("2026-07-28T06:00Z");
        store.append(&[correction]).await.unwrap();
        let request = ts("2026-07-29T00:00Z");
        north
            .erase_all("same", "request", "operator", request)
            .await
            .unwrap();
        let pending = north
            .erase_all(
                "pending",
                "request",
                "operator",
                request + SignedDuration::from_secs(1),
            )
            .await
            .unwrap();
        south
            .erase_all(
                "pending",
                "request",
                "operator",
                request + SignedDuration::from_secs(2),
            )
            .await
            .unwrap();
        let rotated = registry("north", true).await;
        assert_eq!(
            rotated
                .erasures(&ErasureQuery::new().limit(1))
                .await
                .unwrap(),
            pending
        );
        assert!(
            rotated
                .lift_suppression(
                    "pending",
                    "approved",
                    "operator",
                    request + SignedDuration::from_secs(3)
                )
                .await
                .unwrap()
        );
        assert!(rotated.is_suppressed("same").await.unwrap());
        assert!(!rotated.is_suppressed("pending").await.unwrap());
        assert!(south.is_suppressed("pending").await.unwrap());
        assert_eq!(
            south.resolve(&other).await.unwrap().as_deref(),
            Some("same")
        );
        assert!(rotated.resolve(&other).await.unwrap().is_none());
        let sum = "SELECT SUM(value)::BIGINT FROM readings";
        let mut total = 0;
        for (tenant, early, current, versions) in [("north", 10, 12, 2), ("south", 30, 30, 1)] {
            let local = store.scoped("tenant", tenant).await.unwrap();
            let pinned = local.as_of(SnapshotSelector::Id(id), None).await.unwrap();
            let known = local.as_known_at(ts("2026-07-27T12:00Z")).await.unwrap();
            assert_eq!(sum_kwh(&pinned, sum).await, early);
            assert_eq!(sum_kwh(&known, sum).await, early);
            let actual = sum_kwh(&local, sum).await;
            assert_eq!(actual, current);
            total += actual;
            assert_eq!(
                count(&local, "SELECT COUNT(*) FROM readings_versions").await,
                versions
            );
            assert_eq!(count(&local, "SELECT COUNT(*) FROM readings").await, 1);
            assert_eq!(
            count(
                &local,
                r#"SELECT COUNT(*) FROM readings WHERE "from" = TIMESTAMP '2026-07-20 00:15:00'"#
            )
            .await,
            0
        );
            println!(
                "{}",
                serde_json::json!({
                    "dedicated_schema":dedicated, "tenant":tenant,
                    "expected":current, "actual":actual, "snapshot":id.to_string(),
                    "missing_slots":[1], "complete":false
                })
            );
        }
        assert_eq!(total, 42);
    }
}

/// A correction is answered by its own successor wherever that row sits in the
/// reading's history. A crash between the store's commit and the application's
/// leaves a correction to re-submit; by then another may have superseded it,
/// and refusing the re-submission would tell the application that a change
/// which was current for a while never happened.
#[tokio::test]
async fn a_landed_correction_is_duplicate_after_a_later_one_in_either_tier() {
    use meterstore::session::Effect;
    let (store, _warehouse) = store_with_tenant_identity().await;
    let a = store.scoped("tenant", "a").await.unwrap();
    a.append(&[slot(0, 10, 7), slot(1, 10, 7)]).await.unwrap();

    for (n, archived) in [(0, false), (1, true)] {
        if archived {
            archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
            assert!(store.watermark().await.unwrap().get() > D20);
        }
        let mut approved = slot(n, 20, 7);
        approved.recorded_at += SignedDuration::from_hours(1);
        let first = a
            .correct_if_current(std::slice::from_ref(&approved))
            .await
            .unwrap();
        assert_eq!(first[0].effect, Effect::Superseded);

        // Another correction lands on top before the first is re-submitted.
        a.append(&[slot(n, 30, 9)]).await.unwrap();
        let rows = count(&a, "SELECT COUNT(*) FROM readings_versions").await;

        let again = a.correct_if_current(&[approved]).await.unwrap();
        assert_eq!(again[0].effect, Effect::Duplicate, "archived: {archived}");
        assert_eq!(again[0].written.version.version().get(), 8);
        assert_eq!(
            count(&a, "SELECT COUNT(*) FROM readings_versions").await,
            rows,
            "nothing written (archived: {archived})"
        );
        assert_eq!(
            count(
                &a,
                &format!(
                    "SELECT CAST(SUM(value) AS BIGINT) FROM readings WHERE \"from\" = \
                     TIMESTAMP '2026-07-20T00:{:02}:00Z'",
                    15 * n
                ),
            )
            .await,
            30,
            "the later correction is still current"
        );
    }
}

/// A correction below the watermark commits its application statements
/// exactly once, exactly when it is published — through a failing statement,
/// a crash on either side of the Iceberg commit, and a recovery racing the
/// writer.
#[tokio::test]
async fn a_cold_correction_commits_its_statements_exactly_once() {
    use meterstore::ApplicationStatement;
    use meterstore::session::Effect;
    use meterstore::testkit::{Interrupt, interrupt_cold_statements};
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let (store, _warehouse) = store_on(&url, |config| config).await;
    let pool = crate::fixture_pool(&url);
    sqlx::query("CREATE TABLE audit (note TEXT NOT NULL CHECK (note <> 'reject'), slots BIGINT)")
        .execute(&pool)
        .await
        .unwrap();
    let a = store.scoped("tenant", "a").await.unwrap();
    a.append(&(0..5).map(|n| slot(n, 10, 7)).collect::<Vec<_>>())
        .await
        .unwrap();
    archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;

    let audit = |note: &str| {
        ApplicationStatement::new(
            "INSERT INTO audit SELECT $1, count(*) FROM meterstore_written WHERE effect = 'SUPERSEDED'",
        )
        .unwrap()
        .bind(note)
    };
    let notes = || async {
        sqlx::query_as::<_, (String, i64)>("SELECT note, slots FROM audit ORDER BY note")
            .fetch_all(&pool)
            .await
            .unwrap()
    };
    let pending = || async {
        store
            .admin()
            .hot_store()
            .pending_intents(TABLE)
            .await
            .unwrap()
            .len()
    };
    let versions = || async { count(&a, "SELECT COUNT(*) FROM readings_versions").await };
    let approve = |n| {
        let mut s = slot(n, 20, 7);
        s.recorded_at += SignedDuration::from_hours(1);
        s
    };

    // A failing statement refuses the correction before Iceberg sees it.
    let before = versions().await;
    a.correct_if_current_with(&[approve(0)], &[audit("reject")])
        .await
        .expect_err("the audit violates its CHECK");
    assert_eq!(versions().await, before);
    assert!(notes().await.is_empty());
    assert_eq!(pending().await, 0);

    // Published, with its row.
    a.correct_if_current_with(&[approve(0)], &[audit("anna")])
        .await
        .unwrap();
    assert_eq!(notes().await, [("anna".to_string(), 1)]);
    assert_eq!(pending().await, 0);

    // A crash after the commit: published, statements pending; recovery runs
    // them once, and the re-submission is answered without running them again.
    interrupt_cold_statements(&store, Interrupt::AfterCommit);
    a.correct_if_current_with(&[approve(1)], &[audit("ben")])
        .await
        .expect_err("interrupted");
    assert_eq!(versions().await, before + 2);
    assert_eq!(pending().await, 1);
    assert_eq!(store.resolve_intents().await.unwrap(), 1);
    assert_eq!(store.resolve_intents().await.unwrap(), 0);
    let again = a
        .correct_if_current_with(&[approve(1)], &[audit("ben-again")])
        .await
        .unwrap();
    assert_eq!(again[0].effect, Effect::Duplicate);
    assert_eq!(
        notes().await,
        [("anna".to_string(), 1), ("ben".to_string(), 1)]
    );

    // A crash before the commit: nothing published, nothing run.
    interrupt_cold_statements(&store, Interrupt::BeforeCommit);
    a.correct_if_current_with(&[approve(2)], &[audit("cara")])
        .await
        .expect_err("interrupted");
    assert_eq!(versions().await, before + 2);
    assert_eq!(store.resolve_intents().await.unwrap(), 1);
    assert_eq!(notes().await.len(), 2);
    a.correct_if_current_with(&[approve(2)], &[audit("cara")])
        .await
        .unwrap();
    assert_eq!(notes().await.len(), 3);

    // Recovery waits for the writer's lease rather than decide its intent.
    interrupt_cold_statements(&store, Interrupt::AfterCommit);
    a.correct_if_current_with(&[approve(3)], &[audit("dan")])
        .await
        .expect_err("interrupted");
    let lease = store
        .admin()
        .hot_store()
        .cold_append_lease(TABLE)
        .await
        .unwrap();
    let waiting = tokio::time::timeout(
        std::time::Duration::from_millis(300),
        store.resolve_intents(),
    )
    .await;
    assert!(
        waiting.is_err(),
        "recovery decided an intent under a held lease"
    );
    assert_eq!(pending().await, 1);
    lease.release().await.unwrap();
    assert_eq!(store.resolve_intents().await.unwrap(), 1);
    assert_eq!(notes().await.len(), 4);

    // An intent whose base snapshot history cannot reach is reported, never
    // guessed.
    sqlx::query(
        r#"INSERT INTO meterstore_intents (commit_id, "table", base_snapshot, statements, outcome, namespace, subjects)
           VALUES ('lost', $1, 1, '[]', '[]', '', '{}')"#,
    )
    .bind(TABLE)
    .execute(&pool)
    .await
    .unwrap();
    let err = store.resolve_intents().await.unwrap_err();
    assert!(
        matches!(err, meterstore::Error::InvariantViolated { ref detail, .. } if detail.contains("lost")),
        "{err}"
    );
}

/// An interrupt stops only the store it was armed on. Tests run concurrently
/// in one process and two of them may name the same table in their own
/// databases: an interrupt keyed by table name would stop the other test's
/// correction and leave its own unconsumed.
#[tokio::test]
async fn an_interrupt_stops_only_the_store_it_was_armed_on() {
    use meterstore::testkit::{Interrupt, interrupt_cold_statements};
    let mut stores = Vec::new();
    for _ in 0..2 {
        let url = meterstore::testkit::postgres::fresh_database()
            .await
            .expect("postgres");
        let (store, warehouse) = store_on(&url, |config| config).await;
        let a = store.scoped("tenant", "a").await.unwrap();
        a.append(&[slot(0, 10, 7)]).await.unwrap();
        archive_settled(&store, D21 + SignedDuration::from_hours(24)).await;
        stores.push((store, a, warehouse));
    }
    let approve = || {
        let mut s = slot(0, 20, 7);
        s.recorded_at += SignedDuration::from_hours(1);
        s
    };

    interrupt_cold_statements(&stores[1].0, Interrupt::BeforeCommit);
    stores[0]
        .1
        .correct_if_current(&[approve()])
        .await
        .expect("the interrupt was armed on the other store");
    stores[1]
        .1
        .correct_if_current(&[approve()])
        .await
        .expect_err("the interrupt was armed on this store");
}
