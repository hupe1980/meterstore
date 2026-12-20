//! An application's own rows, committed in the store's write transaction.
//!
//! The row an application writes because of a write — a receipt, the audit
//! record of a correction — is evidence only if it cannot exist without the
//! readings, nor they without it. These tests inject the failure where two
//! transactions would split: after the store's insert, before the commit.

#![cfg(feature = "testkit")]

use crate::{Pg, ts};
use jiff::{SignedDuration, Timestamp};
use metering::QualityFlag;
use metering::series::interval::MeterInterval;
use meterstore::delivery::{MeasurementSeries, MeasurementSource};
use meterstore::encode::StoredSeries;
use meterstore::testkit::TestHarness;
use meterstore::{ApplicationStatement, Error, MeterStore};
use rust_decimal::Decimal;

const START: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z

fn reading_at(at: Timestamp, kwh: i64, version: u128) -> StoredSeries {
    let mut series = MeasurementSeries::new(
        "12345678905".parse().unwrap(),
        "1-0:1.8.0".parse().ok(),
        vec![
            MeterInterval::new(
                at,
                at + SignedDuration::from_mins(15),
                Decimal::new(kwh, 0),
                QualityFlag::Measured,
            )
            .unwrap()
            .with_obis("1-0:1.8.0".parse().unwrap()),
        ],
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().unwrap(),
        },
        ts("2026-07-26T06:00Z"),
    );
    series.resolution = Some(metering::Resolution::QUARTER_HOUR);
    StoredSeries::new(
        series,
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval("9900000000003", at, metering::Sparte::Strom)
                .unwrap(),
            meterstore::Version::new(version).unwrap(),
        ),
        ts("2026-07-26T06:00Z"),
    )
}

/// A store, and the application's table beside it. The `CHECK` is the
/// injected failure: a receipt named `reject` violates it after the readings
/// were inserted.
async fn store() -> (TestHarness, MeterStore, sqlx::PgPool) {
    let harness = TestHarness::start().await.expect("harness");
    harness
        .ensure_partitions(START, START + SignedDuration::from_hours(24 * 2))
        .await
        .expect("partitions");
    harness.seed_watermark(START).await.expect("watermark");
    let store = harness.store().await.expect("store");
    let pool = crate::fixture_pool(harness.url());
    sqlx::query(
        "CREATE TABLE receipts (
             message_ref TEXT NOT NULL CHECK (message_ref <> 'reject'),
             kwh NUMERIC, slots BIGINT, approved BOOLEAN, at TIMESTAMPTZ, note TEXT)",
    )
    .execute(&pool)
    .await
    .expect("the application's table");
    (harness, store, pool)
}

fn receipt(message_ref: &str) -> ApplicationStatement {
    ApplicationStatement::new(
        "INSERT INTO receipts (message_ref, kwh, slots, approved, at, note)
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .unwrap()
    .bind(message_ref)
    .bind(Decimal::new(12_345, 3))
    .bind(1_i64)
    .bind(true)
    .bind(ts("2026-07-26T06:00Z"))
    .bind(None::<String>)
}

async fn receipts(pool: &sqlx::PgPool) -> Vec<String> {
    sqlx::query_scalar("SELECT message_ref FROM receipts ORDER BY message_ref")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn stored(store: &MeterStore) -> usize {
    store
        .series("12345678905")
        .unwrap()
        .intervals()
        .await
        .unwrap()
        .len()
}

#[tokio::test]
async fn a_receipt_commits_with_the_readings_or_neither_does() {
    let (_h, store, pool) = store().await;

    // The failure after the insert, before the commit: neither survives.
    let err = store
        .append_with(&[reading_at(START, 10, 1)], &[receipt("reject")])
        .await
        .expect_err("the receipt violates its CHECK");
    assert!(err.to_string().contains("nothing was written"), "{err}");
    assert_eq!(
        stored(&store).await,
        0,
        "the readings went with the receipt"
    );
    assert!(receipts(&pool).await.is_empty());

    // Without it, both — and every value type arrives as itself.
    let outcome = store
        .append_with(&[reading_at(START, 10, 1)], &[receipt("MSCONS-1")])
        .await
        .expect("append_with");
    assert_eq!(outcome.hot_rows, 1);
    assert_eq!(stored(&store).await, 1);
    let row: (String, Decimal, i64, bool, Pg, Option<String>) =
        sqlx::query_as("SELECT message_ref, kwh, slots, approved, at, note FROM receipts")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row.0, "MSCONS-1");
    assert_eq!(row.1, Decimal::new(12_345, 3));
    assert_eq!((row.2, row.3), (1, true));
    assert_eq!(row.4.0, ts("2026-07-26T06:00Z"));
    assert_eq!(row.5, None);
}

#[tokio::test]
async fn a_write_that_cannot_share_one_transaction_is_refused_before_it_starts() {
    let (h, store, pool) = store().await;

    // A placeholder without a value costs no round trip.
    let short =
        ApplicationStatement::new("INSERT INTO receipts (message_ref) VALUES ($1)").unwrap();
    let err = store
        .append_with(&[reading_at(START, 10, 1)], &[short])
        .await
        .expect_err("unbound $1");
    assert!(matches!(err, Error::Config(_)), "{err}");

    // Below the watermark is Iceberg, which shares no transaction.
    h.seed_watermark(START + SignedDuration::from_hours(1))
        .await
        .expect("advance");
    let store = h.store().await.expect("store");
    let err = store
        .append_with(&[reading_at(START, 10, 1)], &[receipt("cold")])
        .await
        .expect_err("a cold interval");
    assert!(matches!(err, Error::Config(_)), "{err}");
    let err = store
        .append_with(
            &[
                reading_at(START, 10, 1),
                reading_at(START + SignedDuration::from_hours(2), 10, 1),
            ],
            &[receipt("mixed")],
        )
        .await
        .expect_err("one cold, one hot");
    assert!(matches!(err, Error::MixedTierBatch { .. }), "{err}");

    assert!(receipts(&pool).await.is_empty());
    assert_eq!(stored(&store).await, 0);
}

#[tokio::test]
async fn an_audit_row_commits_only_with_the_correction_it_records() {
    let (_h, store, pool) = store().await;
    store
        .append(&[reading_at(START, 10, 20_260_720_000_001)])
        .await
        .expect("the reviewed value");
    let approved = reading_at(START, 12, 20_260_720_000_001);

    let audit = |by: &str| {
        ApplicationStatement::new("INSERT INTO receipts (message_ref, kwh) VALUES ($1, $2)")
            .unwrap()
            .bind(by)
            .bind(Decimal::new(12, 0))
    };
    store
        .correct_if_current_with(
            std::slice::from_ref(&approved),
            &[audit("approved-by-anna")],
        )
        .await
        .expect("the predecessor holds");
    assert_eq!(receipts(&pool).await, ["approved-by-anna"]);

    // The same approval again — a retry after a lost acknowledgement finds it
    // already published: answered, nothing written, and no second audit row
    // claiming a second transition.
    let retried = store
        .correct_if_current_with(std::slice::from_ref(&approved), &[audit("approved-twice")])
        .await
        .expect("already published");
    assert_eq!(retried[0].effect, meterstore::session::Effect::Duplicate);
    assert_eq!(receipts(&pool).await, ["approved-by-anna"]);
    assert_eq!(stored(&store).await, 1, "the current value, once");

    // Other values against the same predecessor: someone else's correction.
    let err = store
        .correct_if_current_with(
            &[reading_at(START, 13, 20_260_720_000_001)],
            &[audit("approved-by-ben")],
        )
        .await
        .expect_err("stale");
    assert!(matches!(err, Error::PredecessorMismatch { .. }), "{err}");
    assert_eq!(receipts(&pool).await, ["approved-by-anna"]);
}

/// A register reading `metering` formed after the Zählerstand chain is
/// evidence only with its provenance log, so a Point table takes statements
/// as an interval table does — here on a store without a warehouse.
#[tokio::test]
async fn a_register_reading_commits_with_its_log_or_neither_does() {
    use metering::series::interval::Sparte;
    use metering::series::reading::MeterReading;
    use meterstore::config::{TableConfig, TimeModel};
    use meterstore::encode::StoredReadings;
    use std::sync::Arc;

    const TABLE: &str = "meter_reads_versions";
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let hot = Arc::new(meterstore::hot::PostgresHot::new(
        meterstore::Database::connect(&url).await.expect("database"),
    ));
    let store = MeterStore::builder()
        .hot(Arc::clone(&hot) as Arc<dyn meterstore::HotStore>)
        .without_warehouse()
        .table(
            TableConfig::new(TABLE)
                .identify_by_melo(true)
                .time_model(TimeModel::Point)
                .build()
                .expect("config"),
        )
        .build()
        .await
        .expect("store");
    store.admin().create_tables().await.expect("tables");
    meterstore::HotStore::ensure_partitions(
        hot.as_ref(),
        TABLE,
        START,
        START + SignedDuration::from_hours(24 * 2),
        SignedDuration::from_hours(24),
    )
    .await
    .expect("partitions");
    let pool = crate::fixture_pool(&url);
    sqlx::query(
        "CREATE TABLE substitute_log (procedure TEXT NOT NULL CHECK (procedure <> 'reject'))",
    )
    .execute(&pool)
    .await
    .expect("the application's table");

    let readings = StoredReadings::new(
        "12345678905".parse().unwrap(),
        "1-0:1.8.0".parse().unwrap(),
        Sparte::Strom,
        vec![MeterReading {
            at: START,
            value: Decimal::new(1_000, 0),
            quality: QualityFlag::Substituted,
            obis_code: None,
        }],
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().unwrap(),
        },
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval("9900000000003", START, Sparte::Strom).unwrap(),
            meterstore::Version::new(1).unwrap(),
        ),
        ts("2026-07-27T06:00Z"),
    )
    .with_melo_id("DE0001234567890123456789012345678".parse().unwrap());
    let log = |procedure: &str| {
        ApplicationStatement::new("INSERT INTO substitute_log VALUES ($1)")
            .unwrap()
            .bind(procedure)
    };
    let count = || async {
        store
            .query(&format!("SELECT count(*) AS n FROM {TABLE}"))
            .await
            .unwrap()
            .to_json()
            .unwrap()
    };

    store
        .append_readings_with(std::slice::from_ref(&readings), &[log("reject")])
        .await
        .expect_err("the log violates its CHECK");
    assert_eq!(count().await, [serde_json::json!({"n": 0})]);

    let outcome = store
        .append_readings_with(&[readings], &[log("MVE024")])
        .await
        .expect("append_readings_with");
    assert_eq!(outcome.hot_rows, 1);
    assert_eq!(count().await, [serde_json::json!({"n": 1})]);
    let logged: Vec<String> = sqlx::query_scalar("SELECT procedure FROM substitute_log")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(logged, ["MVE024"]);
}
