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

/// `series` restamped at `version`: the predecessor a conditional write names.
fn expecting(
    mut series: meterstore::prelude::StoredSeries,
    version: u128,
) -> meterstore::prelude::StoredSeries {
    series.version = meterstore::ScopedVersion::new(
        series.version.scope().clone(),
        meterstore::Version::new(version).unwrap(),
    );
    series
}

#[tokio::test]
async fn an_authored_value_replaces_the_version_it_reviewed() {
    // A § 60 Abs. 2 MsbG Ersatzwert replaces a FAULTY interval that arrived
    // under a real MSCONS version. An arrival-derived version is lower than the
    // one it has to beat, so through `append` the substitute is stored and
    // silently shadowed — audited, confirmed, never current.
    let (_h, store) = store().await;
    store
        .append(&[reading(10, 20_260_726_000_500, QualityFlag::Faulty)])
        .await
        .expect("the delivery");

    let authored = reading(42, 1_787_637_600_123, QualityFlag::Substituted);
    let shadowed = store
        .append(std::slice::from_ref(&authored))
        .await
        .expect("append");
    assert_eq!(shadowed.displacements[0].effect, Effect::Shadowed);
    assert_eq!(current_value(&store).await, "10");

    // Named against the version it reviewed, it takes effect one above it, in
    // that version's own scope.
    let outcome = store
        .correct_if_current(&[expecting(authored, 20_260_726_000_500)])
        .await
        .expect("conditional write");
    let d = &outcome[0];
    assert_eq!(d.effect, Effect::Superseded);
    assert_eq!(d.written.version.version().get(), 20_260_726_000_501);
    assert_eq!(
        d.written.version.scope(),
        d.superseded.as_ref().unwrap().version.scope(),
        "the stored scope is continued, never re-derived"
    );
    assert_eq!(current_value(&store).await, "42");
}

#[tokio::test]
async fn re_asserting_the_value_already_in_force_writes_nothing() {
    // A retried confirmation is answered, not re-applied: the version must not
    // creep upwards on every attempt.
    let (_h, store) = store().await;
    let authored = expecting(reading(42, 1, QualityFlag::Substituted), 0);

    let first = store
        .correct_if_current(std::slice::from_ref(&authored))
        .await
        .expect("first");
    assert_eq!(first[0].effect, Effect::Inserted);
    assert_eq!(first[0].written.version.version().get(), 1);

    let again = store.correct_if_current(&[authored]).await.expect("second");
    assert_eq!(again[0].effect, Effect::Duplicate);
    assert_eq!(again[0].written.version.version().get(), 1);
    assert_eq!(current_value(&store).await, "42");
}

#[tokio::test]
async fn a_measurement_delivered_after_an_authored_value_wins() {
    // The authored value ranks directly above what it replaced — the empty
    // slot here — so whatever the sender delivers afterwards supersedes it,
    // an arrival-derived version included. The store never makes an authored
    // value outrank data its author did not see.
    let (_h, store) = store().await;
    store
        .correct_if_current(&[expecting(reading(42, 1, QualityFlag::Substituted), 0)])
        .await
        .expect("fill");

    let measured = store
        .append(&[reading(11, 1_787_637_600_123, QualityFlag::Measured)])
        .await
        .expect("late measurement");
    assert_eq!(measured.displacements[0].effect, Effect::Superseded);
    assert_eq!(current_value(&store).await, "11");
}

#[tokio::test]
async fn a_pinned_session_cannot_author_a_value() {
    // Every check the conditional write makes is a query against this
    // session, so through a pinned handle each would be answered from a state
    // that is deliberately not current.
    let (_h, store) = store().await;
    let known_at = store
        .as_known_at(ts("2026-07-26T06:00Z"))
        .await
        .expect("session");
    let err = known_at
        .correct_if_current(&[expecting(reading(42, 1, QualityFlag::Corrected), 0)])
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("correct_if_current"), "{err}");
}

#[tokio::test]
async fn duplicate_receipts_identify_the_exact_stored_version_on_either_tier() {
    let (_h, store) = store().await;
    for at in [START, START - SignedDuration::from_mins(15)] {
        let original = reading_at(at, 30, 1, QualityFlag::Estimated);
        let mut retried = reading_at(at, 30, 1, QualityFlag::Measured);
        retried.recorded_at += SignedDuration::from_hours(1);
        retried.series.resolution = None;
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
async fn a_single_tier_write_waits_for_no_archival_of_another_window() {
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
    let write = || {
        hot.append_single_tier(
            h.config(),
            &batch,
            h.cold().as_ref(),
            None,
            Default::default(),
        )
    };

    let lease = h
        .hot()
        .try_archive_lease(TestHarness::TABLE)
        .await
        .unwrap()
        .unwrap();
    // An archival run in progress, whichever window it is on, and a pool of one
    // connection for partition creation and validation too.
    assert_eq!(write().await.unwrap()[0].effect, Effect::Inserted);
    lease.release().await.unwrap();
    h.store()
        .await
        .unwrap()
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 7 * 2), 1)
        .await
        .unwrap();
    // A caller routed against START; the boundary has moved since.
    assert!(matches!(
        write().await.unwrap_err(),
        meterstore::Error::BoundaryMoved { .. }
    ));
}
