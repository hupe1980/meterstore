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

/// `reading_at` named against `predecessor`, as a conditional write takes it:
/// `0` for an empty slot.
fn expecting(at: Timestamp, kwh: i64, predecessor: u128) -> StoredSeries {
    let mut series = reading_at(at, kwh, 1);
    series.version = meterstore::ScopedVersion::new(
        series.version.scope().clone(),
        meterstore::Version::new(predecessor).unwrap(),
    );
    series
}

/// One audit row per slot, from two arrays: one round trip for a whole day.
fn substitute_log() -> ApplicationStatement {
    ApplicationStatement::new(
        "INSERT INTO receipts (message_ref, kwh) SELECT * FROM unnest($1::text[], $2::numeric[])",
    )
    .unwrap()
    .bind(vec!["gap", "fault"])
    .bind(vec![Decimal::new(7, 0), Decimal::new(8, 0)])
}

/// A day's substitutes are gaps and replacements of faulty values, computed
/// together from one reviewed state, so they publish together with their log.
#[tokio::test]
async fn a_days_substitutes_fill_gaps_and_replace_faults_in_one_commit() {
    use meterstore::session::Effect;
    let (_h, store, pool) = store().await;
    let fault_at = START + SignedDuration::from_mins(15);
    store
        .append(&[reading_at(fault_at, 900, 20_260_720_000_005)])
        .await
        .expect("the faulty delivery");

    let written = store
        .correct_if_current_with(
            &[
                expecting(START, 7, 0),
                expecting(fault_at, 8, 20_260_720_000_005),
            ],
            &[substitute_log()],
        )
        .await
        .expect("one commit");

    // The gap's substitute is the lowest stored version, the replacement one
    // above the version it replaced: both rank below anything sent later.
    assert_eq!(
        written
            .iter()
            .map(|d| (d.effect, d.written.version.version().get()))
            .collect::<Vec<_>>(),
        [
            (Effect::Inserted, 1),
            (Effect::Superseded, 20_260_720_000_006)
        ]
    );
    assert_eq!(receipts(&pool).await, ["fault", "gap"]);
}

/// A measured value that reached a gap after the substitution run refuses the
/// whole run: the other substitutes were computed from neighbours that no
/// longer hold, and none of the log may claim them.
#[tokio::test]
async fn a_measurement_in_the_gap_refuses_every_substitute() {
    let (_h, store, pool) = store().await;
    let fault_at = START + SignedDuration::from_mins(15);
    store
        .append(&[reading_at(fault_at, 900, 20_260_720_000_005)])
        .await
        .expect("the faulty delivery");
    store
        .append(&[reading_at(START, 10, 1_787_637_600_123)])
        .await
        .expect("the measurement, after the review");

    let err = store
        .correct_if_current_with(
            &[
                expecting(START, 7, 0),
                expecting(fault_at, 8, 20_260_720_000_005),
            ],
            &[substitute_log()],
        )
        .await
        .expect_err("the gap is no longer empty");
    match err {
        Error::PredecessorMismatch { slot, actual, .. } => {
            assert_eq!(slot.from, START);
            assert_eq!(actual.unwrap().version().get(), 1_787_637_600_123);
        }
        other => panic!("expected PredecessorMismatch, got {other:?}"),
    }
    assert!(receipts(&pool).await.is_empty());
    assert_eq!(stored(&store).await, 2, "only the two deliveries");
}

/// The audit a delivery owes is about what the write did — which slots it
/// superseded, and what they held — so a statement reads that outcome rather
/// than guessing it beforehand.
#[tokio::test]
async fn an_audit_row_per_superseded_slot_from_the_write_outcome() {
    let (_h, store, pool) = store().await;
    store
        .append(&[reading_at(START, 10, 20_260_720_000_001)])
        .await
        .expect("the first delivery");

    let audit = ApplicationStatement::new(
        "INSERT INTO receipts (message_ref, kwh, at)
         SELECT effect, prior_value, \"from\"
           FROM meterstore_written WHERE effect = 'SUPERSEDED'",
    )
    .unwrap();
    store
        .append_with(
            &[
                reading_at(START, 12, 20_260_720_000_002),
                reading_at(START + SignedDuration::from_mins(15), 5, 20_260_720_000_001),
            ],
            &[audit],
        )
        .await
        .expect("append_with");

    let rows: Vec<(String, Decimal, Pg)> =
        sqlx::query_as("SELECT message_ref, kwh, at FROM receipts")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(rows.len(), 1, "the inserted slot superseded nothing");
    assert_eq!(rows[0].0, "SUPERSEDED");
    assert_eq!(rows[0].1, Decimal::new(10, 0));
    assert_eq!(rows[0].2.0, START);
}

/// The outcome relation is per transaction: on a pooled connection the next
/// write's statements see only that write.
#[tokio::test]
async fn the_outcome_relation_holds_one_write() {
    let (_h, store, pool) = store().await;
    let count = |name: &str| {
        ApplicationStatement::new(
            "INSERT INTO receipts (message_ref, slots) SELECT $1, count(*) FROM meterstore_written",
        )
        .unwrap()
        .bind(name)
    };
    for (n, name) in ["first", "second", "third"].into_iter().enumerate() {
        let at = START + SignedDuration::from_mins(15 * n as i64);
        store
            .append_with(&[reading_at(at, 10, 1)], &[count(name)])
            .await
            .expect("append_with");
    }
    let slots: Vec<i64> = sqlx::query_scalar("SELECT slots FROM receipts ORDER BY message_ref")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(slots, [1, 1, 1]);
}

/// A session holding `mode` on `relation` until the returned connection is
/// closed. Dropped, it would go back to the pool with its transaction open.
async fn holding(
    pool: &sqlx::PgPool,
    relation: &str,
    mode: &str,
) -> sqlx::pool::PoolConnection<sqlx::Postgres> {
    let mut conn = pool.acquire().await.expect("connection");
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"LOCK TABLE "{relation}" IN {mode} MODE"#
    )))
    .execute(&mut *conn)
    .await
    .expect("lock");
    conn
}

/// How many hot relations the table has, partitions included.
async fn relations(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM pg_class WHERE relname LIKE $1")
        .bind(format!("{}%", TestHarness::TABLE))
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn writers_into_a_new_window_do_not_wait_for_each_other() {
    // The first batch of a day has every worker writing into a window with no
    // partition. Its creation must not hold a lock past its own DDL: the
    // first writer's transaction here outlasts the store's lock timeout, and
    // a second writer into the same window must not queue behind it.
    let (_h, store, pool) = store().await;
    let fresh = START + SignedDuration::from_hours(24 * 3);
    let slow = ApplicationStatement::new("SELECT pg_sleep(4)").unwrap();

    let first = {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .append_with(&[reading_at(fresh, 10, 1)], &[slow])
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    store
        .append_with(
            &[reading_at(fresh + SignedDuration::from_mins(15), 11, 1)],
            &[receipt("MSCONS-2")],
        )
        .await
        .expect("the second writer does not wait for the first one's commit");
    first.await.unwrap().expect("the first writer");
    assert_eq!(stored(&store).await, 2);
    assert_eq!(receipts(&pool).await, ["MSCONS-2"]);
}

#[tokio::test]
async fn a_declined_lock_is_a_lock_timeout_wherever_the_write_waits() {
    let (_h, store, pool) = store().await;

    // On the readings: an INSERT waits for ROW EXCLUSIVE.
    let held = holding(&pool, TestHarness::TABLE, "EXCLUSIVE").await;
    let err = store
        .append_with(&[reading_at(START, 10, 1)], &[receipt("MSCONS-1")])
        .await
        .expect_err("the table is locked");
    held.close().await.unwrap();
    assert!(
        matches!(
            &err,
            Error::LockTimeout { relation, operation, waited_ms: Some(3_000) }
                if relation == TestHarness::TABLE && operation == "write"
        ),
        "{err:?}"
    );
    assert!(err.is_retryable());

    // On the application's own table.
    let held = holding(&pool, "receipts", "EXCLUSIVE").await;
    let err = store
        .append_with(&[reading_at(START, 10, 1)], &[receipt("MSCONS-1")])
        .await
        .expect_err("the receipts table is locked");
    held.close().await.unwrap();
    assert!(
        matches!(
            &err,
            Error::LockTimeout { operation, waited_ms: Some(3_000), .. }
                if operation.starts_with("application statement")
        ),
        "{err:?}"
    );

    assert_eq!(stored(&store).await, 0, "nothing was written");
    assert!(receipts(&pool).await.is_empty());
    store
        .append_with(&[reading_at(START, 10, 1)], &[receipt("MSCONS-1")])
        .await
        .expect("the same write, repeated");
}

#[tokio::test]
async fn a_refused_statement_is_not_retryable() {
    let (_h, store, pool) = store().await;
    let err = store
        .append_with(&[reading_at(START, 10, 1)], &[receipt("reject")])
        .await
        .expect_err("the receipt violates its CHECK");
    assert!(
        matches!(&err, Error::StatementFailed { sqlstate: Some(code), .. } if code == "23514"),
        "{err:?}"
    );
    assert!(!err.is_retryable());
    // PostgreSQL's DETAIL prints the failing row; the error carries none of it.
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains("12.345"), "{text}");
    }
    assert_eq!(stored(&store).await, 0);
    assert!(receipts(&pool).await.is_empty());
}

#[tokio::test]
async fn a_repeated_write_adds_no_receipt() {
    // A caller repeats a write whose COMMIT it could not see. The rows are a
    // replay, so the statements do not run again.
    let (_h, store, pool) = store().await;
    for _ in 0..2 {
        store
            .append_with(&[reading_at(START, 10, 1)], &[receipt("MSCONS-1")])
            .await
            .expect("append_with");
    }
    assert_eq!(stored(&store).await, 1);
    assert_eq!(receipts(&pool).await, ["MSCONS-1"]);
}

#[tokio::test]
async fn no_partition_is_created_below_the_watermark() {
    // The write path reaches the hot store with a boundary that moved after
    // the store routed it: the watermark is read before anything is created.
    use meterstore::tiering::store::HotStore;

    let (h, _store, pool) = store().await;
    let window = START + SignedDuration::from_hours(24 * 3);
    h.seed_watermark(window + SignedDuration::from_hours(24))
        .await
        .expect("advance");
    let before = relations(&pool).await;
    let batch = meterstore::encode::to_record_batch(&[reading_at(window, 10, 1)]).unwrap();
    let err = h
        .hot()
        .append_single_tier(
            h.config(),
            &batch,
            h.cold().as_ref(),
            None,
            Default::default(),
        )
        .await
        .expect_err("below the watermark");
    assert!(matches!(err, Error::BoundaryMoved { .. }), "{err:?}");
    assert_eq!(relations(&pool).await, before, "no partition was created");
}

#[tokio::test]
async fn an_open_write_keeps_archival_off_its_window_and_a_taken_window_refuses_it() {
    // The write's predecessor check and its insert must see one tier. Archival
    // taking the window between them would have the check read an empty window.
    use meterstore::tiering::store::{HotStore, PartitionId};

    let (h, store, _pool) = store().await;
    let window = PartitionId::new(TestHarness::TABLE, START);
    let write = {
        let store = store.clone();
        let slow = ApplicationStatement::new("SELECT pg_sleep(4)").unwrap();
        tokio::spawn(async move {
            store
                .append_with(&[reading_at(START, 10, 1)], &[slow])
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let err = h
        .hot()
        .detach_partition(&window)
        .await
        .expect_err("the write has not committed");
    assert!(matches!(err, Error::LockTimeout { .. }), "{err:?}");
    write.await.unwrap().expect("the write");

    h.hot().detach_partition(&window).await.expect("detach");
    let batch = meterstore::encode::to_record_batch(&[reading_at(START, 11, 2)]).unwrap();
    let expected = [meterstore::ScopedVersion::new(
        meterstore::VersionScope::for_interval("9900000000003", START, metering::Sparte::Strom)
            .unwrap(),
        meterstore::Version::new(1).unwrap(),
    )];
    let err = h
        .hot()
        .append_single_tier(
            h.config(),
            &batch,
            h.cold().as_ref(),
            Some(&expected),
            Default::default(),
        )
        .await
        .expect_err("archival holds the window");
    // Not `PredecessorMismatch`: the reviewed value is still current, in a
    // window this write can no longer see.
    assert!(matches!(err, Error::BoundaryMoved { .. }), "{err:?}");
    assert!(err.is_retryable());
}

#[tokio::test]
async fn a_batch_creates_the_windows_it_reaches_and_none_between() {
    use meterstore::tiering::store::HotStore;

    let (h, store, _pool) = store().await;
    let windows = async || {
        let starts = h.hot().partition_starts(TestHarness::TABLE).await.unwrap();
        starts.expect("enumerable").len()
    };
    let before = windows().await;
    let far = |days: i64| START + SignedDuration::from_hours(24 * days);
    store
        .append(&[reading_at(far(10), 10, 1), reading_at(far(40), 11, 1)])
        .await
        .expect("a routed append");
    store
        .append_with(
            &[reading_at(far(50), 10, 1), reading_at(far(80), 11, 1)],
            &[receipt("MSCONS-1")],
        )
        .await
        .expect("a guarded append");
    let writer = store.hot_writer().await.unwrap();
    writer
        .append(&[reading_at(far(90), 10, 1), reading_at(far(120), 11, 1)])
        .await
        .expect("a bulk append");
    assert_eq!(windows().await - before, 6);
}

#[tokio::test]
async fn a_new_window_is_committed_before_the_next_one_is_created() {
    // Attaching a partition locks the parent against every other attach. Held
    // while the next window's creation lock is awaited, it deadlocks with a
    // writer that has that lock and wants the parent.
    let (_h, store, pool) = store().await;
    let first = START + SignedDuration::from_hours(24 * 3);
    let second = START + SignedDuration::from_hours(24 * 4);
    let name =
        meterstore::tiering::store::PartitionId::new(TestHarness::TABLE, second).relation_name();
    // The second window's name is claimed by an open transaction.
    let mut claim = pool.acquire().await.unwrap();
    sqlx::query("BEGIN").execute(&mut *claim).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(r#"CREATE TABLE "{name}" ()"#)))
        .execute(&mut *claim)
        .await
        .unwrap();
    let err = store
        .append_with(
            &[reading_at(first, 10, 1), reading_at(second, 11, 1)],
            &[receipt("MSCONS-1")],
        )
        .await
        .expect_err("the second window cannot be created");
    assert!(err.is_retryable(), "{err:?}");
    claim.close().await.unwrap();
    let created: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(
            meterstore::tiering::store::PartitionId::new(TestHarness::TABLE, first).relation_name(),
        )
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        created,
        "the first window's locks were held past its creation"
    );
}

#[tokio::test]
async fn overlapping_spans_at_one_version_are_refused_in_either_tier() {
    // An hour beside one of its own quarter-hours double-counts in every sum.
    // PostgreSQL refuses it by constraint; Iceberg has none to refuse it with.
    let (h, store, _pool) = store().await;
    let hour = |at: Timestamp, version| {
        let mut stored = reading_at(at, 40, version);
        let mut interval = MeterInterval::new(
            at,
            at + SignedDuration::from_hours(1),
            Decimal::new(40, 0),
            QualityFlag::Measured,
        )
        .unwrap();
        interval = interval.with_obis("1-0:1.8.0".parse().unwrap());
        stored.series.intervals = vec![interval];
        stored.series.resolution = Some(metering::Resolution::Hour);
        stored
    };
    let inside = START + SignedDuration::from_mins(30);

    for tier in ["hot", "cold"] {
        if tier == "cold" {
            h.seed_watermark(START + SignedDuration::from_hours(24))
                .await
                .expect("advance");
        }
        // A delivery of its own channel per tier, so the cold half starts empty.
        let shift = |mut s: StoredSeries| {
            if tier == "cold" {
                s.series.malo_id = "51238696781".parse().unwrap();
            }
            s
        };
        let refused = |err: Error| {
            assert!(
                matches!(
                    &err,
                    Error::IntegrityViolation { constraint: Some(c), .. }
                        if c == "spans_do_not_overlap"
                ),
                "{tier}: {err:?}"
            );
        };
        let both = [shift(hour(START, 1)), shift(reading_at(inside, 10, 1))];
        refused(store.append(&both).await.expect_err("in one delivery"));
        store.append(&both[..1]).await.expect("the hour alone");
        refused(
            store
                .append(&both[1..])
                .await
                .expect_err("against the stored hour"),
        );
        store
            .append(&[shift(reading_at(inside, 10, 2))])
            .await
            .expect("a correction is a higher version");
        store
            .append(&[shift(reading_at(
                START + SignedDuration::from_hours(1),
                10,
                1,
            ))])
            .await
            .expect("adjacent spans share no time");
    }
}
