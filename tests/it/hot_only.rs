//! A deployment on PostgreSQL alone: `[cold] catalog = "none"`.
//!
//! What it must do is everything a store does except archive, across a
//! restart, leaving nothing in a catalogue; what it must not do is pretend to
//! archive — a window detached for a commit that cannot happen is a window no
//! query reads.

#![cfg(feature = "testkit")]

use jiff::{SignedDuration, Timestamp};
use metering::QualityFlag;
use metering::series::interval::{MeterInterval, Sparte};
use meterstore::delivery::{MeasurementSeries, MeasurementSource};
use meterstore::{Error, MeterStore, Settings};

const START: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z
const MALO: &str = "12345678905";

fn hot_only(url: &str) -> String {
    format!(
        r#"
[hot]
url = "{url}"

[cold]
catalog = "none"

[[tables]]
name = "readings_versions"

[tables.archival]
settlement_lag = "1d"
archival_step = "1d"
"#
    )
}

fn with_warehouse(url: &str, warehouse: &std::path::Path) -> String {
    format!(
        r#"
[hot]
url = "{url}"

[cold]
catalog = "sql"
uri = "{url}"
warehouse = "file://{}"

[[tables]]
name = "readings_versions"

[tables.archival]
settlement_lag = "1d"
archival_step = "1d"
"#,
        warehouse.display()
    )
}

async fn open(file: &str) -> MeterStore {
    Settings::from_toml(file)
        .expect("parse")
        .connect()
        .await
        .expect("connect")
        .store()
        .await
        .expect("store")
}

fn day_of_readings() -> meterstore::encode::StoredSeries {
    let intervals = (0..96)
        .map(|i| {
            let from = START + SignedDuration::from_mins(15 * i);
            MeterInterval::new(
                from,
                from + SignedDuration::from_mins(15),
                rust_decimal::Decimal::new(i, 0),
                QualityFlag::Measured,
            )
            .unwrap()
            .with_obis("1-0:1.8.0".parse().unwrap())
        })
        .collect();
    meterstore::encode::StoredSeries::new(
        MeasurementSeries::new(
            MALO.parse().unwrap(),
            "1-0:1.8.0".parse().ok(),
            intervals,
            MeasurementSource::Mscons {
                pid: 13_005,
                message_ref: None,
                sender_mp_id: "9900000000003".parse().unwrap(),
            },
            START,
        ),
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval("9900000000003", START, Sparte::Strom).unwrap(),
            meterstore::Version::new(20_260_720_000_001).unwrap(),
        ),
        START,
    )
}

async fn read(store: &MeterStore) -> usize {
    store
        .series(MALO)
        .unwrap()
        .range(START, START + SignedDuration::from_hours(24))
        .intervals()
        .await
        .unwrap()
        .len()
}

/// Partitions attached to the table: a detached one holds rows no query reads.
async fn attached(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_inherits WHERE inhparent = 'readings_versions'::regclass",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

#[tokio::test]
async fn a_store_without_a_warehouse_works_restarts_and_refuses_to_archive() {
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let pool = crate::fixture_pool(&url);

    // Opening creates nothing, and with no catalogue to consult the hot table
    // is what says the deployment was never created.
    let error = Settings::from_toml(&hot_only(&url))
        .expect("parse")
        .connect()
        .await
        .expect("connect")
        .open()
        .await
        .expect_err("nothing was created");
    assert!(
        matches!(error, meterstore::Error::Config(_))
            && error.to_string().contains("meterstore create"),
        "{error}"
    );

    let store = open(&hot_only(&url)).await;
    store.append(&[day_of_readings()]).await.expect("append");
    assert_eq!(read(&store).await, 96);
    let rows = store
        .query("SELECT count(*) AS n FROM readings")
        .await
        .expect("SQL")
        .to_json()
        .expect("json");
    assert_eq!(rows, [serde_json::json!({"n": 96})]);
    let report = store
        .completeness(START, START + SignedDuration::from_hours(24))
        .await
        .expect("completeness reads PostgreSQL alone");
    assert_eq!(report.len(), 1, "one channel: {report:?}");
    assert_eq!(report[0].actual, 96, "{report:?}");

    // The maintenance cycle still supplies the write frontier with partitions;
    // it only skips archival and expiry.
    let later = START + SignedDuration::from_hours(24 * 30);
    let cycle = store
        .admin()
        .maintenance()
        .run_once(later)
        .await
        .expect("maintenance");
    assert!(cycle.healthy(), "{cycle:?}");
    assert_eq!(cycle.rows_archived(), 0);
    let status = store.admin().status(later).await.unwrap();
    assert!(!status.warehouse);
    assert_eq!(
        status.watermark_lag_seconds, None,
        "no boundary moves, so no lag"
    );
    assert!(status.healthy);

    // A second process: nothing to clean, everything still there, and no
    // catalogue was ever written.
    drop(store);
    let store = open(&hot_only(&url)).await;
    assert_eq!(read(&store).await, 96);
    let catalogue: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables WHERE table_name LIKE 'iceberg%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        catalogue, 0,
        "a store without a warehouse writes no catalogue"
    );

    // Archival refuses, first: not retryable, and every partition still
    // attached, so every row is still read.
    let before = attached(&pool).await;
    assert!(before > 0);
    let err = store
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 10), 16)
        .await
        .expect_err("nothing to archive into");
    assert!(matches!(err, Error::Config(_)), "{err}");
    assert!(!err.is_retryable());
    assert!(err.to_string().contains("warehouse"), "{err}");
    assert_eq!(attached(&pool).await, before);
    assert_eq!(read(&store).await, 96);

    // A warehouse later is the ordinary first archival.
    let warehouse = tempfile::tempdir().unwrap();
    let archiving = open(&with_warehouse(&url, warehouse.path())).await;
    let outcomes = archiving
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 10), 16)
        .await
        .expect("archive");
    assert_eq!(outcomes.iter().map(|o| o.rows).sum::<u64>(), 96);
    assert_eq!(read(&archiving).await, 96, "now from Iceberg");
    let status = archiving
        .admin()
        .status(START + SignedDuration::from_hours(24 * 10))
        .await
        .unwrap();
    assert!(status.warehouse && status.watermark_lag_seconds.is_some());
}
