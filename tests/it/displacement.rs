//! What a write reports about the value it displaced.
//!
//! The distinction these exist to pin: **being stored and becoming current are
//! not the same thing.** An append-only store accepts a backfill at an older
//! version and accepts a replay, and neither changes what a query returns. A
//! caller writing a correction-audit row on every accepted write would record
//! changes that did not happen.
//!
//! The reason this belongs in the store rather than in the caller is atomicity:
//! reading the prior state in a separate query races the write, and is wrong
//! exactly when two corrections arrive together — which is when an audit trail
//! is worth having.

#![cfg(feature = "testkit")]

use crate::ts;
use jiff::SignedDuration;
use jiff::Timestamp;
use metering::QualityFlag;
use metering::series::interval::MeterInterval;
use meterstore::delivery::{MeasurementSeries, MeasurementSource};
use meterstore::session::Effect;
use meterstore::testkit::TestHarness;
use rust_decimal::Decimal;

const START: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z

/// One reading, at a chosen value, version and quality.
fn reading(kwh: i64, version: u128, quality: QualityFlag) -> meterstore::encode::StoredSeries {
    reading_at(START, kwh, version, quality)
}

fn reading_at(
    at: Timestamp,
    kwh: i64,
    version: u128,
    quality: QualityFlag,
) -> meterstore::encode::StoredSeries {
    let mut series = MeasurementSeries::new(
        "12345678905".parse().unwrap(),
        "1-0:1.8.0".parse().ok(),
        vec![
            MeterInterval::new(
                at,
                at + SignedDuration::from_mins(15),
                Decimal::new(kwh, 0),
                quality,
            )
            .expect("a non-empty interval")
            .with_obis("1-0:1.8.0".parse().unwrap()),
        ],
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().expect("a valid Marktpartner-ID"),
        },
        ts("2026-07-26T06:00Z"),
    );
    series.resolution = Some(metering::Resolution::QUARTER_HOUR);

    meterstore::encode::StoredSeries::new(
        series,
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval(
                "9900000000003",
                at,
                metering::series::interval::Sparte::Strom,
            )
            .unwrap(),
            meterstore::Version::new(version).unwrap(),
        ),
        ts("2026-07-26T06:00Z"),
    )
}

async fn store() -> (TestHarness, meterstore::MeterStore) {
    let harness = TestHarness::start().await.expect("harness");
    harness
        .ensure_partitions(START, START + SignedDuration::from_hours(24 * 2))
        .await
        .expect("partitions");
    harness.seed_watermark(START).await.expect("watermark");
    let store = harness.store().await.expect("store");
    (harness, store)
}

#[tokio::test]
async fn a_first_value_reports_an_insert_and_supersedes_nothing() {
    let (_h, store) = store().await;

    let outcome = store
        .append(&[reading(10, 20_260_720_000_001, QualityFlag::Measured)])
        .await
        .expect("append");

    assert_eq!(outcome.displacements.len(), 1);
    let d = &outcome.displacements[0];
    assert_eq!(d.effect, Effect::Inserted);
    assert!(d.superseded.is_none());
    assert_eq!(d.written.value, Decimal::new(10, 0));
    assert!(d.effect.changed_current_value());
    // The interval boundaries both come off the written row: a § 60 MsbG audit row
    // built from a displacement covers `[from, to)`, not a zero-width `[from, from)`.
    assert_eq!(d.from, START);
    assert_eq!(
        d.to,
        Some(START + SignedDuration::from_mins(15)),
        "the displacement carries the interval end, not a collapse to its start"
    );
}

#[tokio::test]
async fn a_correction_reports_what_it_superseded() {
    // The § 60 Abs. 6 shape: an audit row needs the value that stopped being
    // current, and getting it from a separate query races the write.
    let (_h, store) = store().await;
    store
        .append(&[reading(10, 20_260_720_000_001, QualityFlag::Measured)])
        .await
        .expect("original");

    let outcome = store
        .append(&[reading(42, 20_260_728_000_002, QualityFlag::Corrected)])
        .await
        .expect("correction");

    let d = &outcome.displacements[0];
    assert_eq!(d.effect, Effect::Superseded);

    let prior = d
        .superseded
        .as_ref()
        .expect("the prior value must be reported");
    assert_eq!(prior.value, Decimal::new(10, 0));
    assert_eq!(prior.version.version().get(), 20_260_720_000_001);
    assert_eq!(prior.quality, QualityFlag::Measured);

    assert_eq!(d.written.value, Decimal::new(42, 0));
    assert!(d.value_changed(), "10 -> 42 is a change in the amount");
    assert_eq!(d.current().value, Decimal::new(42, 0));
}

#[tokio::test]
async fn a_backfill_behind_a_newer_version_is_shadowed_not_superseding() {
    // The case a naive design gets wrong. The row is accepted and joins the
    // audit trail, but an existing higher version still wins — so nothing a
    // query returns changed, and no correction row should be written.
    let (_h, store) = store().await;
    store
        .append(&[reading(42, 20_260_728_000_002, QualityFlag::Corrected)])
        .await
        .expect("newer arrives first");

    let outcome = store
        .append(&[reading(10, 20_260_720_000_001, QualityFlag::Measured)])
        .await
        .expect("older backfill is still accepted");

    let d = &outcome.displacements[0];
    assert_eq!(d.effect, Effect::Shadowed);
    assert!(
        !d.effect.changed_current_value(),
        "a shadowed write must not gate an audit row"
    );
    assert_eq!(
        d.current().value,
        Decimal::new(42, 0),
        "and the caller must be told what still holds"
    );
    assert!(!d.value_changed());
}

#[tokio::test]
async fn a_replay_reports_a_duplicate_rather_than_a_second_insert() {
    // Every transport worth using delivers at least once, so replay is ordinary
    // traffic — but it must not look like a new reading.
    let (_h, store) = store().await;
    let delivery = reading(10, 20_260_720_000_001, QualityFlag::Measured);

    store
        .append(std::slice::from_ref(&delivery))
        .await
        .expect("first");
    let outcome = store.append(&[delivery]).await.expect("replay");

    let d = &outcome.displacements[0];
    assert_eq!(d.effect, Effect::Duplicate);
    assert!(!d.effect.changed_current_value());
    assert_eq!(outcome.hot_rows, 0, "a replay writes nothing");
}

#[tokio::test]
async fn a_quality_change_at_an_unchanged_value_is_visible() {
    // The § 60 Abs. 2 shape: a substitute replaced by a measurement discharges
    // the obligation, and the quantity can be identical. A report carrying only
    // the value would show nothing happened.
    let (_h, store) = store().await;
    store
        .append(&[reading(10, 20_260_720_000_001, QualityFlag::Substituted)])
        .await
        .expect("substitute");

    let outcome = store
        .append(&[reading(10, 20_260_728_000_002, QualityFlag::Measured)])
        .await
        .expect("measurement");

    let d = &outcome.displacements[0];
    assert_eq!(d.effect, Effect::Superseded);
    assert!(d.quality_changed(), "SUBSTITUTED -> MEASURED");
    assert!(!d.value_changed(), "and the quantity did not move");
    assert_eq!(
        d.superseded.as_ref().unwrap().quality,
        QualityFlag::Substituted
    );
}

#[tokio::test]
async fn two_versions_in_one_batch_report_against_each_other() {
    // A batch may carry a value and its correction. The second must report the
    // first as superseded, not whatever preceded the batch — otherwise an audit
    // trail built from one delivery is internally inconsistent.
    let (_h, store) = store().await;

    let outcome = store
        .append(&[
            reading(10, 20_260_720_000_001, QualityFlag::Measured),
            reading(42, 20_260_728_000_002, QualityFlag::Corrected),
        ])
        .await
        .expect("append");

    assert_eq!(outcome.displacements.len(), 2);
    let first = &outcome.displacements[0];
    let second = &outcome.displacements[1];

    assert_eq!(first.effect, Effect::Inserted);
    assert_eq!(second.effect, Effect::Superseded);
    assert_eq!(
        second.superseded.as_ref().expect("prior").value,
        Decimal::new(10, 0),
        "the second must supersede the first, not what preceded the batch"
    );
}

#[tokio::test]
async fn the_report_matches_what_a_query_returns() {
    // The report is a convenience; `readings` stays authoritative. If they ever
    // disagreed, the convenience would be worse than no convenience.
    let (_h, store) = store().await;
    store
        .append(&[reading(10, 20_260_720_000_001, QualityFlag::Measured)])
        .await
        .expect("original");
    let outcome = store
        .append(&[reading(42, 20_260_728_000_002, QualityFlag::Corrected)])
        .await
        .expect("correction");

    let result = store
        .query("SELECT CAST(SUM(value) AS BIGINT) FROM readings")
        .await
        .expect("query");
    use meterstore::arrow::array::AsArray;
    let total = result.batches()[0]
        .column(0)
        .as_primitive::<meterstore::arrow::datatypes::Int64Type>()
        .value(0);

    assert_eq!(
        Decimal::new(total, 0),
        outcome.displacements[0].current().value,
        "the reported current value must be the one a query returns"
    );
}

// ── Values the operator authors ──────────────────────────────────────────────

#[tokio::test]
async fn an_authored_value_takes_effect_over_a_higher_stated_version() {
    // A § 60 Abs. 2 MsbG Ersatzwert replaces a FAULTY interval that arrived
    // under a real MSCONS version, so the version the operator can put on its
    // own value is *lower* than the one it has to beat. Through `append` the row
    // is stored and silently shadowed — audited, confirmed, never current.
    let (_h, store) = store().await;

    // A faulty reading arrives from the network operator at a high version.
    store
        .append(&[reading(10, 20_260_726_000_500, QualityFlag::Faulty)])
        .await
        .expect("the delivery");

    // The operator authors a substitute. Its own version is far lower.
    let authored = reading(42, 1_787_637_600_123, QualityFlag::Substituted);

    // Through `append` it is stored and silently outranked.
    let shadowed = store
        .append(std::slice::from_ref(&authored))
        .await
        .expect("append");
    assert_eq!(shadowed.displacements[0].effect, Effect::Shadowed);
    assert_eq!(
        current_value(&store).await,
        "10",
        "the plain append leaves the faulty value in force"
    );

    // Through `append_authoritative` it takes effect.
    let outcome = store
        .append_authoritative(&[authored])
        .await
        .expect("authoritative append");

    assert_eq!(outcome.displacements.len(), 1);
    let d = &outcome.displacements[0];
    assert!(
        d.effect.changed_current_value(),
        "an authored value must take effect, got {:?}",
        d.effect
    );
    assert_eq!(
        d.written.version.version().get(),
        20_260_726_000_501,
        "one above the version that held it, in that version's own scope"
    );
    assert_eq!(
        d.written.version.scope(),
        d.superseded.as_ref().unwrap().version.scope(),
        "the stored scope is continued, never re-derived"
    );
    assert_eq!(current_value(&store).await, "42");
}

#[tokio::test]
async fn re_asserting_the_value_already_in_force_writes_nothing() {
    // Idempotence. Authoring a value that already holds is a no-op, not a
    // version bump — otherwise a retried confirmation would walk the version
    // number upwards forever.
    let (_h, store) = store().await;

    let authored = reading(42, 20_260_726_000_100, QualityFlag::Substituted);
    let first = store
        .append_authoritative(std::slice::from_ref(&authored))
        .await
        .expect("first");
    assert_eq!(first.displacements[0].effect, Effect::Inserted);
    let landed = first.displacements[0].written.version.version().get();

    let again = store
        .append_authoritative(&[authored])
        .await
        .expect("second");
    assert_eq!(again.total(), 0, "nothing was written");
    assert_eq!(again.displacements[0].effect, Effect::Duplicate);
    assert_eq!(
        again.displacements[0].written.version.version().get(),
        landed,
        "the version must not creep on a replay"
    );
    assert_eq!(current_value(&store).await, "42");
}

#[tokio::test]
async fn an_authored_value_beats_a_chain_of_higher_versions() {
    // More than one round: each retry re-authors above whatever now holds.
    let (_h, store) = store().await;

    for (kwh, version) in [(10i64, 20_260_726_000_500u128), (11, 20_260_726_000_900)] {
        store
            .append(&[reading(kwh, version, QualityFlag::Measured)])
            .await
            .expect("delivery");
    }

    let outcome = store
        .append_authoritative(&[reading_at(
            START + SignedDuration::from_nanos(321),
            42,
            1,
            QualityFlag::Corrected,
        )])
        .await
        .expect("authoritative");

    assert!(outcome.displacements[0].effect.changed_current_value());
    assert_eq!(
        outcome.displacements[0].written.version.version().get(),
        20_260_726_000_901
    );
    assert_eq!(current_value(&store).await, "42");
}

#[tokio::test]
async fn a_pinned_session_cannot_author_a_value() {
    // The same posture `append` takes: every check the write path makes is a
    // query against this session, so through a pinned handle each would be
    // answered from a state that is deliberately not current.
    let (_h, store) = store().await;
    let known_at = store
        .as_known_at(ts("2026-07-26T06:00Z"))
        .await
        .expect("session");
    let err = known_at
        .append_authoritative(&[reading(42, 1, QualityFlag::Corrected)])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("append_authoritative"), "{err}");
}

#[tokio::test]
async fn interrupted_authored_round_reports_the_whole_confirmed_batch() {
    let (h, store) = store().await;
    let pool = crate::fixture_pool(h.url());
    store
        .append(&[reading(10, 5, QualityFlag::Measured)])
        .await
        .unwrap();
    // The first round lands both rows. The successor in the second round
    // reaches a real transaction which the fixture deliberately rejects.
    sqlx::query("ALTER TABLE readings_versions ADD CONSTRAINT refuse_six CHECK (version <> 6)")
        .execute(&pool)
        .await
        .unwrap();
    let adjacent = START + SignedDuration::from_mins(15);
    let batch = [
        reading(42, 1, QualityFlag::Corrected),
        reading_at(adjacent, 30, 1, QualityFlag::Measured),
    ];
    let err = store.append_authoritative(&batch).await.unwrap_err();
    assert!(!err.is_retryable());
    let meterstore::Error::PartialAppend { confirmed, source } = err else {
        panic!("expected a confirmed first round, got {err}");
    };
    assert!(
        matches!(*source, meterstore::Error::IntegrityViolation { ref constraint, .. }
        if constraint.as_deref() == Some("refuse_six")),
        "{source}"
    );
    assert_eq!((confirmed.hot_rows, confirmed.cold_rows), (2, 0));
    assert_eq!(confirmed.displacements.len(), 2);
    for (at, effect, original) in [
        (START, Effect::Shadowed, &batch[0]),
        (adjacent, Effect::Inserted, &batch[1]),
    ] {
        let report = confirmed
            .displacements
            .iter()
            .find(|d| d.from == at)
            .unwrap();
        assert_eq!(report.effect, effect);
        assert_eq!(report.written.version, original.version);
        assert_eq!(report.written.recorded_at, original.recorded_at);
    }
    let stored: Vec<(Decimal, Decimal)> =
        sqlx::query_as(r#"SELECT version, value FROM readings_versions ORDER BY "from", version"#)
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(
        stored,
        [
            (1.into(), 42.into()),
            (5.into(), 10.into()),
            (1.into(), 30.into())
        ]
    );
}

#[tokio::test]
async fn interrupted_authored_delivery_omits_the_unpublished_cold_portion() {
    let (h, store) = store().await;
    let pool = crate::fixture_pool(h.url());
    // Seed metadata remains readable. Publishing a new metadata location fails
    // after cold reconciliation has already found the candidate insert.
    sqlx::query(
        "ALTER TABLE iceberg_tables ADD CONSTRAINT refuse_catalog_update CHECK (false) NOT VALID",
    )
    .execute(&pool)
    .await
    .unwrap();
    let hot = reading(30, 1, QualityFlag::Measured);
    let cold = reading_at(
        START - SignedDuration::from_mins(15),
        42,
        1,
        QualityFlag::Corrected,
    );
    let err = store
        .append_authoritative(&[cold.clone(), hot.clone()])
        .await
        .unwrap_err();
    let meterstore::Error::PartialAppend { confirmed, source } = err else {
        panic!("expected the confirmed hot portion, got {err}");
    };
    assert!(matches!(*source, meterstore::Error::Storage(_)), "{source}");
    assert_eq!((confirmed.hot_rows, confirmed.cold_rows), (1, 0));
    assert_eq!(confirmed.displacements.len(), 1);
    assert_eq!(confirmed.displacements[0].from, START);
    assert_eq!(confirmed.displacements[0].effect, Effect::Inserted);
    let failed_alone = store
        .append_authoritative(std::slice::from_ref(&cold))
        .await
        .unwrap_err();
    assert!(
        matches!(failed_alone, meterstore::Error::Storage(_)),
        "{failed_alone}"
    );
    sqlx::query("ALTER TABLE iceberg_tables DROP CONSTRAINT refuse_catalog_update")
        .execute(&pool)
        .await
        .unwrap();
    let resumed = store.append_authoritative(&[cold, hot]).await.unwrap();
    assert_eq!((resumed.hot_rows, resumed.cold_rows), (0, 1));
    assert!(
        resumed
            .displacements
            .iter()
            .any(|d| d.from == START && d.effect == Effect::Duplicate)
    );
}

#[tokio::test]
async fn duplicate_receipts_identify_the_exact_stored_version_on_either_tier() {
    let (_h, store) = store().await;
    for at in [START, START - SignedDuration::from_mins(15)] {
        let original = reading_at(at, 30, 1, QualityFlag::Estimated);
        let mut retried = reading_at(at, 30, 1, QualityFlag::Measured);
        retried.recorded_at += SignedDuration::from_hours(1);
        retried.series.intervals[0] = MeterInterval::new(
            at,
            at + SignedDuration::from_mins(5),
            30.into(),
            QualityFlag::Measured,
        )
        .unwrap();
        let first = store
            .append(&[original.clone(), retried.clone()])
            .await
            .unwrap();
        let same_batch = first
            .displacements
            .iter()
            .find(|d| d.effect == Effect::Duplicate)
            .unwrap();
        let successor = reading_at(at, 42, 2, QualityFlag::Corrected);
        store
            .append(std::slice::from_ref(&successor))
            .await
            .unwrap();
        let again = store.append(&[retried]).await.unwrap();
        let stored = &again.displacements[0];
        assert_eq!(stored.effect, Effect::Duplicate);
        assert_eq!(stored.current().version, successor.version);
        for receipt in [same_batch, stored] {
            assert_eq!(receipt.written.version, original.version);
            assert_eq!(receipt.written.recorded_at, original.recorded_at);
            assert_eq!(receipt.written.quality, QualityFlag::Estimated);
            assert_eq!(receipt.written.to, Some(at + SignedDuration::from_mins(15)));
            assert_eq!(receipt.to, receipt.written.to);
        }
    }
}

/// The value a query currently returns for the single seeded interval.
async fn current_value(store: &meterstore::MeterStore) -> String {
    let rows = store
        .query(r#"SELECT CAST(value AS BIGINT) AS v FROM readings"#)
        .await
        .expect("query")
        .to_json()
        .expect("json");
    rows[0]["v"].to_string()
}

#[tokio::test]
async fn single_tier_hot_writes_share_the_archival_guard_with_the_insert_transaction() {
    use meterstore::tiering::store::HotStore;
    use meterstore::{Database, DatabaseOptions, PostgresHot, TableConfig};

    let cfg = TableConfig::new(TestHarness::TABLE)
        .require_single_tier(true)
        .build()
        .unwrap();
    let h = TestHarness::with_config(cfg).await.unwrap();
    h.seed_watermark(START).await.unwrap();
    let database = Database::connect_with(h.url(), &DatabaseOptions::new().max_connections(1))
        .await
        .unwrap();
    let hot = PostgresHot::new(database);
    let batch =
        meterstore::encode::to_record_batch(&[reading(10, 1, QualityFlag::Measured)]).unwrap();
    let write = || hot.append_single_tier(h.config(), &batch, h.cold().as_ref(), None, &[]);

    let lease = h
        .hot()
        .try_archive_lease(TestHarness::TABLE)
        .await
        .unwrap()
        .unwrap();
    let err = write().await.unwrap_err();
    assert!(matches!(err, meterstore::Error::LockTimeout { .. }));
    assert!(err.is_retryable());
    lease.release().await.unwrap();

    // The pool has one connection, including partition creation and validation.
    assert_eq!(write().await.unwrap()[0].effect, Effect::Inserted);
    h.store()
        .await
        .unwrap()
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 7 * 2), 1)
        .await
        .unwrap();
    // A caller routed against START. Revalidation under the insert lock sees the new owner.
    assert!(matches!(
        write().await.unwrap_err(),
        meterstore::Error::BoundaryMoved { .. }
    ));
}
