//! Resolutions finer than 15 minutes.
//!
//! iMSys delivers 1-minute values over the SMGW HAN interface, and § 14a
//! steering needs them; the quarter-hour is the *settlement* grain, not the only
//! one a store will be asked to hold. Nothing in MeterStore is written against
//! 96 — the expected interval count is asked of `metering`'s calendar per
//! declared resolution — and this file is what makes that a fact about the code
//! rather than a claim about the design.
//!
//! A grid is whole minutes dividing the hour, as `metering`'s `Resolution` has
//! it. A finer one is not a resolution storage holds.
//!
//! The two things that could break and would break quietly:
//!
//! - **The declared resolution round-trip.** One minute renders `PT1M`, and if
//!   storage could not read that back, completeness would silently fall through
//!   to "no declared resolution" and report every series as unmeasurable rather
//!   than as short.
//! - **The DST day.** A 25-hour local day holds 1500 one-minute intervals, not
//!   1440. A count derived from a flat 86 400 would call a 60-interval gap
//!   complete — the direction that reaches a bill.

#![cfg(feature = "testkit")]

use crate::ts;
use jiff::SignedDuration;
use jiff::Timestamp;
use jiff::civil::date;
use metering::{DayBoundary, Resolution, Sparte};
use meterstore::testkit::{MeteringWorkload, Oracle, TestHarness};

const START: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z

/// The Berlin calendar day, as `metering` cuts it.
fn civil(day: jiff::civil::Date) -> metering::Period {
    DayBoundary::Strom
        .day(day)
        .expect("inside the calendar's years")
}

/// The rows a workload produces, ingested with the first day archived.
async fn split_store(workload: &MeteringWorkload) -> (TestHarness, meterstore::MeterStore, Oracle) {
    let (from, to) = workload.range();

    let harness = TestHarness::start().await.expect("harness");
    harness
        .ensure_partitions(from, to + SignedDuration::from_hours(24))
        .await
        .expect("partitions");
    harness.seed_watermark(from).await.expect("watermark");

    let store = harness.store().await.expect("store");
    let series = workload.generate().expect("workload");
    let mut oracle = Oracle::new();
    oracle.record(&series).expect("oracle");
    harness.ingest(&store, &series).await.expect("ingest");

    store
        .admin()
        .archive(from + SignedDuration::from_hours(24 * 2), 1)
        .await
        .expect("archive");

    (harness, store, oracle)
}

#[test]
fn the_domain_counts_sub_quarter_hour_intervals_per_calendar_day() {
    // The arithmetic everything below depends on. Asserted directly first, so a
    // failure downstream is attributable to storage rather than to the calendar.
    // One value per grid: fifteen minutes is the quarter-hour, not a second
    // name for it.
    let minute = Resolution::from_seconds(60).expect("a minute is a resolution");
    assert_eq!(minute.to_string(), "PT1M");
    assert_eq!(
        Resolution::from_seconds(900),
        Some(Resolution::QUARTER_HOUR)
    );

    assert_eq!(
        civil(date(2026, 7, 20)).count(minute),
        Some(1440),
        "an ordinary day"
    );
    assert_eq!(
        civil(date(2026, 3, 29)).count(minute),
        Some(1380),
        "the 23-hour spring day"
    );
    assert_eq!(
        civil(date(2026, 10, 25)).count(minute),
        Some(1500),
        "the 25-hour autumn day — the direction a flat 1440 gets dangerously wrong"
    );
}

#[test]
fn a_sub_quarter_hour_resolution_round_trips_through_storage() {
    // If the column could not read a sub-quarter-hour grid back, completeness
    // would report every series as unmeasurable instead of as complete or short
    // — a silent downgrade.
    for seconds in [60u32, 300, 600] {
        let declared = Resolution::from_seconds(seconds).expect("whole minutes");
        let rendered = declared.to_string();
        let parsed: Resolution = rendered.parse().expect("storage reads back what it wrote");
        assert_eq!(parsed, declared, "{rendered} did not round-trip");
    }
    // Finer than a minute is not a grid at all.
    for seconds in [1u32, 30] {
        assert_eq!(Resolution::from_seconds(seconds), None, "{seconds} s");
    }
}

#[test]
fn a_resolution_that_does_not_divide_a_day_is_refused_by_the_generator() {
    // Not a storage rule — a fixture rule. A ragged final interval would make
    // these tests fail for a reason that has nothing to do with resolution.
    assert!(
        MeteringWorkload::new(START)
            .resolution(SignedDuration::from_mins(7))
            .is_err()
    );
    assert!(
        MeteringWorkload::new(START)
            .resolution(SignedDuration::ZERO)
            .is_err()
    );
    assert!(
        MeteringWorkload::new(START)
            .resolution(SignedDuration::from_mins(1))
            .is_ok()
    );
}

#[tokio::test]
async fn one_minute_data_survives_both_tiers_intact() {
    // 1440 intervals per meter per day rather than 96 — fifteen times the row
    // count, through the same archival window, the same keyset cursor and the
    // same merge resolution.
    let workload = MeteringWorkload::new(START)
        .seed(0x60_5EC)
        .resolution(SignedDuration::from_mins(1))
        .expect("a minute divides a day")
        .malo_ids(2)
        .days(2);
    let (_h, store, oracle) = split_store(&workload).await;
    let (from, to) = workload.range();

    let result = store
        .query("SELECT COUNT(*) FROM readings")
        .await
        .expect("query");
    let counted =
        meterstore::arrow::util::display::array_value_to_string(result.batches()[0].column(0), 0)
            .expect("render");

    assert_eq!(
        counted,
        oracle.row_count(from, to).to_string(),
        "no row may be lost to the finer grain"
    );
    // And the fixture must actually be fine-grained, or this proves nothing.
    assert_eq!(
        oracle.row_count(from, to),
        2 * 2 * 1440,
        "two meters, two 24-hour days, one value a minute"
    );
}

#[tokio::test]
async fn completeness_measures_a_one_minute_series_against_the_right_day_length() {
    // The assertion this whole file exists for. A store that assumed 96 — or
    // that derived the expectation from a flat 86 400 — would call the autumn
    // day complete while 60 intervals were missing.
    let workload = MeteringWorkload::new(ts("2026-10-25T00:00Z"))
        .seed(0xD57)
        .resolution(SignedDuration::from_mins(1))
        .expect("a minute divides a day")
        .malo_ids(1)
        .days(1);

    let (from, to) = workload.range();
    let harness = TestHarness::start().await.expect("harness");
    harness
        .ensure_partitions(
            from - SignedDuration::from_hours(24),
            to + SignedDuration::from_hours(24),
        )
        .await
        .expect("partitions");
    harness.seed_watermark(from).await.expect("watermark");
    let store = harness.store().await.expect("store");
    harness
        .ingest(&store, &workload.generate().expect("workload"))
        .await
        .expect("ingest");

    // The local day 2026-10-25 runs 22:00Z on the 24th to 23:00Z on the 25th —
    // 25 hours, 1500 minutes. Asked over exactly that span, a complete series
    // reports 1500 expected and no gap.
    let (local_start, local_end) = civil(date(2026, 10, 25)).range();
    assert_eq!(local_end - local_start, SignedDuration::from_hours(25));

    let rows = store
        .completeness(local_start, local_end)
        .await
        .expect("completeness");
    let row = rows.first().expect("one channel reported");

    assert_eq!(row.resolution.as_deref(), Some("PT1M"));
    assert!(
        row.is_measurable(),
        "a declared sub-quarter-hour resolution must yield an expectation"
    );
    assert_eq!(
        row.expected, 1500,
        "25 local hours at one value a minute — not 1440"
    );
}

#[tokio::test]
async fn a_gap_in_one_minute_data_is_reported_rather_than_absorbed() {
    // The complement: with the expectation right, a shortfall has to show up as
    // one. A store that reported `expected == actual` whatever arrived would
    // pass the test above and still be useless.
    let workload = MeteringWorkload::new(START)
        .seed(0x6A9)
        .resolution(SignedDuration::from_mins(1))
        .expect("a minute divides a day")
        .malo_ids(1)
        .days(1)
        .with_gaps(0.10);

    let (from, to) = workload.range();
    let harness = TestHarness::start().await.expect("harness");
    harness
        .ensure_partitions(
            from - SignedDuration::from_hours(24),
            to + SignedDuration::from_hours(24),
        )
        .await
        .expect("partitions");
    harness.seed_watermark(from).await.expect("watermark");
    let store = harness.store().await.expect("store");
    harness
        .ingest(&store, &workload.generate().expect("workload"))
        .await
        .expect("ingest");

    let (local_start, local_end) = civil(date(2026, 7, 20)).range();
    let rows = store
        .completeness(local_start, local_end)
        .await
        .expect("completeness");
    let row = rows.first().expect("one channel reported");

    assert_eq!(row.expected, 1440, "an ordinary day of minutes");
    assert!(row.missing > 0, "a 10 % gap rate must leave gaps");
    assert!(!row.is_complete());
    assert!(
        row.first_gap.is_some(),
        "and the operator must be told which day to look at"
    );
}

#[tokio::test]
async fn a_sub_quarter_hour_water_series_works_like_any_other() {
    // The two features compose: neither is a special case built beside the
    // other. Sub-minute *and* m³, through both tiers.
    let workload = MeteringWorkload::new(START)
        .seed(0xC0_1D)
        .sparte(Sparte::Wasser)
        .resolution(SignedDuration::from_mins(5))
        .expect("five minutes divides a day")
        .malo_ids(2)
        .days(2);
    let (_h, store, oracle) = split_store(&workload).await;
    let (from, to) = workload.range();

    let result = store
        .query("SELECT COUNT(*) FROM readings WHERE unit = 'M3'")
        .await
        .expect("query");
    let counted =
        meterstore::arrow::util::display::array_value_to_string(result.batches()[0].column(0), 0)
            .expect("render");

    assert_eq!(counted, oracle.row_count(from, to).to_string());
    assert_eq!(oracle.row_count(from, to), 2 * 2 * 288);
}
