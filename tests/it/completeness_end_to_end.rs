//! Completeness against a real store, over the shapes the arithmetic can only be
//! trusted about end to end.
//!
//! The unit tests in `session::completeness` drive the roll-up directly with
//! hand-built daily rows. What they cannot show is that the **aggregate** feeding
//! it behaves the way the roll-up assumes: a `GROUP BY` yields no group for a day
//! with nothing in it, and for a long time the roll-up summed its expectation
//! over the groups it got back. A channel that stopped mid-range therefore
//! reported the range complete — the one answer this report must never give.
//!
//! So these run real deliveries with real holes in them through PostgreSQL and
//! Iceberg, and check the report against days that were never written.

#![cfg(feature = "testkit")]

use crate::ts;
use jiff::SignedDuration;
use jiff::Timestamp;
use jiff::civil::date;
use metering::series::interval::{MeterInterval, QualityFlag, Sparte};
use meterstore::delivery::{MeasurementSeries, MeasurementSource};
use meterstore::encode::StoredSeries;
use meterstore::testkit::TestHarness;

const MALO: &str = "12345678905";
const OBIS: &str = "1-0:1.29.0";

/// A quarter-hourly Lastgang covering `[from, to)` for `MALO` on `OBIS`.
fn series(from: Timestamp, to: Timestamp) -> StoredSeries {
    series_of(MALO, OBIS, from, to)
}

/// A quarter-hourly Lastgang for a named measuring point and channel.
fn series_of(malo: &str, obis: &str, from: Timestamp, to: Timestamp) -> StoredSeries {
    let intervals: Vec<MeterInterval> =
        std::iter::successors(Some(from), |t| Some(*t + SignedDuration::from_mins(15)))
            .take_while(|t| *t < to)
            .map(|t| {
                MeterInterval::new(
                    t,
                    t + SignedDuration::from_mins(15),
                    rust_decimal::Decimal::new(1, 0),
                    QualityFlag::Measured,
                )
                .expect("a non-empty interval")
                .with_obis(obis.parse().unwrap())
            })
            .collect();

    let mut series = MeasurementSeries::new(
        malo.parse().expect("a valid MaLo-ID"),
        obis.parse().ok(),
        intervals,
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().expect("Marktpartner-ID"),
        },
        from,
    );
    series.resolution = Some(metering::Resolution::QUARTER_HOUR);
    StoredSeries::of(
        Sparte::Strom,
        series,
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval("9900000000003", from, Sparte::Strom)
                .expect("scope"),
            meterstore::Version::new(20_260_727_000_001).expect("version"),
        ),
        ts("2026-07-27T06:00Z"),
    )
}

/// A store holding `deliveries`, over `[from, to)` of hot partitions.
async fn store_with(
    from: Timestamp,
    to: Timestamp,
    deliveries: &[StoredSeries],
) -> (TestHarness, meterstore::MeterStore) {
    let harness = TestHarness::start().await.expect("harness");
    harness
        .ensure_partitions(from, to + SignedDuration::from_hours(24))
        .await
        .expect("partitions");
    harness.seed_watermark(from).await.expect("watermark");
    let store = harness.store().await.expect("store");
    if !deliveries.is_empty() {
        harness.ingest(&store, deliveries).await.expect("ingest");
    }
    (harness, store)
}

/// The Berlin days of July 2026 are all 24 hours, so the arithmetic is plain.
const D01: Timestamp = Timestamp::constant(1782856800, 0); // 2026-06-30T22:00Z // 00:00 local, 1 July
const D02: Timestamp = Timestamp::constant(1782943200, 0); // 2026-07-01T22:00Z
const D03: Timestamp = Timestamp::constant(1783029600, 0); // 2026-07-02T22:00Z
const D04: Timestamp = Timestamp::constant(1783116000, 0); // 2026-07-03T22:00Z
const D06: Timestamp = Timestamp::constant(1783288800, 0); // 2026-07-05T22:00Z

#[tokio::test]
async fn a_channel_that_stopped_is_short_by_every_day_after_it_stopped() {
    // Two days delivered out of five. The aggregate returns two groups, and
    // summing the expectation over those two would report the range complete —
    // which is what it did.
    let (_h, store) = store_with(D01, D06, &[series(D01, D03)]).await;

    let report = store.completeness(D01, D06).await.expect("completeness");
    assert_eq!(report.len(), 1, "one channel: {report:?}");
    let row = &report[0];

    assert_eq!(row.actual, 96 * 2, "two days were delivered");
    assert_eq!(row.expected, 96 * 5, "five were asked about");
    assert_eq!(row.missing, 96 * 3);
    assert_eq!(row.surplus, 0, "a day nobody delivered is not a duplicate");
    assert!(!row.is_complete(), "{row:?}");
    assert_eq!(row.first_gap, Some(date(2026, 7, 3)));
    assert!(
        !row.is_silent(),
        "it delivered something, so the roster is not what finds it"
    );
}

#[tokio::test]
async fn a_whole_day_missing_from_the_middle_is_found() {
    // The least visible form: deliveries either side of the hole, so nothing
    // about the channel's totals looks unusual and no roster can help.
    let (_h, store) = store_with(D01, D04, &[series(D01, D02), series(D03, D04)]).await;

    let report = store.completeness(D01, D04).await.expect("completeness");
    let row = &report[0];

    assert_eq!(row.actual, 96 * 2);
    assert_eq!(row.expected, 96 * 3);
    assert_eq!(row.missing, 96, "the 2nd of July, in full");
    assert_eq!(row.first_gap, Some(date(2026, 7, 2)));
}

#[tokio::test]
async fn a_complete_range_is_still_complete() {
    // The other direction, and the one a false alarm would break: walking every
    // day of the range must not invent a gap at either end of a range that is
    // day-aligned and fully delivered.
    let (_h, store) = store_with(D01, D04, &[series(D01, D04)]).await;

    let report = store.completeness(D01, D04).await.expect("completeness");
    let row = &report[0];

    assert_eq!((row.expected, row.actual), (96 * 3, 96 * 3));
    assert_eq!((row.missing, row.surplus), (0, 0));
    assert!(row.is_complete(), "{row:?}");
    assert_eq!(row.first_gap, None);
}

#[tokio::test]
async fn a_range_that_reaches_past_the_last_delivery_says_so() {
    // Stated rather than discovered: the report is defined over its range, so a
    // range extending past what has been delivered reports the remainder as
    // missing. Consulting a clock instead would make one report answer
    // differently on two runs.
    let (_h, store) = store_with(D01, D06, &[series(D01, D02)]).await;

    let over_the_delivered_day = store.completeness(D01, D02).await.expect("completeness");
    assert!(
        over_the_delivered_day[0].is_complete(),
        "the day that was delivered is complete: {over_the_delivered_day:?}"
    );

    let over_the_week = store.completeness(D01, D06).await.expect("completeness");
    assert_eq!(over_the_week[0].missing, 96 * 4);
}

#[tokio::test]
async fn a_report_can_be_narrowed_to_one_meter_and_one_channel() {
    // The narrowing every other read on a store already has. Without it the only
    // way to ask about one meter is to compute the whole portfolio's report and
    // filter the answer — a scan of everything for a question about one thing.
    let other = "10000000009";
    let export = "1-0:2.29.0";
    let (_h, store) = store_with(
        D01,
        D04,
        &[
            series(D01, D04),
            series_of(MALO, export, D01, D02),
            series_of(other, OBIS, D01, D04),
        ],
    )
    .await;

    let everything = store.completeness(D01, D04).await.expect("completeness");
    assert_eq!(everything.len(), 3, "three channels: {everything:?}");

    let one_meter = store
        .completeness(D01, D04)
        .malo(MALO)
        .expect("a valid MaLo-ID")
        .await
        .expect("completeness");
    assert_eq!(one_meter.len(), 2, "two channels of one meter");
    assert!(one_meter.iter().all(|r| r.malo_id == MALO));

    let one_channel = store
        .completeness(D01, D04)
        .malo(MALO)
        .expect("a valid MaLo-ID")
        // The non-canonical spelling, which storage does not hold: it is
        // canonicalised on the way in, so the report is not silently empty.
        .obis("1-0:1.29.0*255")
        .expect("a valid OBIS code")
        .await
        .expect("completeness");
    assert_eq!(one_channel.len(), 1);
    assert_eq!(one_channel[0].obis_code, OBIS);
    assert!(one_channel[0].is_complete(), "{one_channel:?}");

    // And the export channel, which stopped after the first day, is short — so
    // the narrowing did not also narrow the *range*.
    let stopped = store
        .completeness(D01, D04)
        .obis(export)
        .expect("a valid OBIS code")
        .await
        .expect("completeness");
    assert_eq!(stopped.len(), 1);
    assert_eq!(stopped[0].missing, 96 * 2);
}

#[tokio::test]
async fn narrowing_applies_to_the_roster_as_well_as_the_range() {
    // The roster and the report have to see the same population. Drawn wider
    // than the report, every channel outside the narrowing would be absent from
    // it and come back as *silent* — a page of findings about meters nobody
    // asked about.
    let other = "10000000009";
    let (_h, store) = store_with(
        D01,
        D06,
        &[series(D01, D06), series_of(other, OBIS, D01, D02)],
    )
    .await;

    let narrowed = store
        .completeness(D03, D06)
        .malo(MALO)
        .expect("a valid MaLo-ID")
        .seen_since(D01)
        .await
        .expect("completeness");

    assert_eq!(
        narrowed.len(),
        1,
        "only the meter asked about: {narrowed:?}"
    );
    assert!(narrowed[0].is_complete());
    assert!(
        !narrowed.iter().any(|r| r.is_silent()),
        "the other meter is outside the narrowing, not silent"
    );
}

#[tokio::test]
async fn a_column_that_is_not_declared_is_refused_rather_than_interpolated() {
    // A column name reaches SQL as an identifier and no dialect parameterises
    // one, so the check against the store's declared columns is what stands in
    // for a bound parameter. The error names what is available rather than
    // letting a fragment through.
    let (_h, store) = store_with(D01, D02, &[]).await;

    let err = store
        .completeness(D01, D02)
        .column_eq(
            "tenant",
            datafusion::common::ScalarValue::Utf8(Some("a".into())),
        )
        .expect_err("this table declares no tenant column")
        .to_string();
    assert!(err.contains("tenant"), "{err}");
    assert!(
        err.contains("malo_id"),
        "the message names what is accepted: {err}"
    );

    // A mistyped identifier fails at the call rather than returning an empty
    // report, which would read as "this meter is fine".
    assert!(store.completeness(D01, D02).malo("nonsense").is_err());
    assert!(store.completeness(D01, D02).obis("nonsense").is_err());
    assert!(store.completeness(D01, D02).melo("nonsense").is_err());

    // `melo` is the one where the parse does the most work. A
    // Zaehlpunktbezeichnung has no check digit and is stored uppercase, so the
    // untyped door narrows to nothing on a value that differs only in case --
    // and on this report an empty narrowing reads as a meter that has stopped
    // delivering, which is the strongest finding it can make.
    const MELO: &str = "DE0001234567890123456789012345678";
    let canonical = store
        .completeness(D01, D02)
        .melo(MELO.to_lowercase())
        .expect("parsed, and canonicalised on the way in");
    let literal = store
        .completeness(D01, D02)
        .column_eq(
            "melo_id",
            datafusion::common::ScalarValue::Utf8(Some(MELO.to_lowercase())),
        )
        .expect("the untyped door accepts anything");
    // This fixture stores no Messlokation, so both are empty here; what the pair
    // pins is that one of them parsed and the other did not.
    assert_eq!(canonical.await.expect("report").len(), 0);
    assert_eq!(literal.await.expect("report").len(), 0);

    // And whatever the caller is holding.
    let parsed: metering::ids::MeloId = MELO.parse().unwrap();
    assert!(store.completeness(D01, D02).melo(parsed).is_ok());
    assert!(store.completeness(D01, D02).melo(MELO).is_ok());
    assert!(store.completeness(D01, D02).melo(MELO.to_string()).is_ok());
}

// ── per balancing day ────────────────────────────────────────────────────────

fn berlin(y: i16, m: i8, d: i8, h: i8) -> Timestamp {
    date(y, m, d)
        .at(h, 0, 0, 0)
        .in_tz("Europe/Berlin")
        .expect("a Berlin instant")
        .timestamp()
}

/// Quarter hours `[from, to)` on `sparte`, each quality from `quality(index)`.
fn channel(
    sparte: Sparte,
    obis: &str,
    from: Timestamp,
    to: Timestamp,
    quality: impl Fn(usize) -> QualityFlag,
) -> StoredSeries {
    let intervals: Vec<MeterInterval> =
        std::iter::successors(Some(from), |t| Some(*t + SignedDuration::from_mins(15)))
            .take_while(|t| *t < to)
            .enumerate()
            .map(|(i, t)| {
                MeterInterval::new(
                    t,
                    t + SignedDuration::from_mins(15),
                    rust_decimal::Decimal::new(1, 0),
                    quality(i),
                )
                .expect("a non-empty interval")
                .with_obis(obis.parse().unwrap())
            })
            .collect();
    let mut series = MeasurementSeries::new(
        MALO.parse().expect("a valid MaLo-ID"),
        obis.parse().ok(),
        intervals,
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().expect("Marktpartner-ID"),
        },
        from,
    );
    series.resolution = Some(metering::Resolution::QUARTER_HOUR);
    StoredSeries::of(
        sparte,
        series,
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval("9900000000003", from, sparte).expect("scope"),
            meterstore::Version::new(20_260_727_000_001).expect("version"),
        ),
        ts("2027-04-27T06:00Z"),
    )
}

/// `(day, expected, actual, missing, not_billable)` per day, and the check that
/// every counter's days sum to the row's total.
fn days_of(row: &meterstore::Completeness) -> Vec<(jiff::civil::Date, u64, u64, u64, u64)> {
    let sum = |f: fn(&meterstore::CompletenessDay) -> u64| row.days.iter().map(f).sum::<u64>();
    assert_eq!(sum(|d| d.expected), row.expected, "{row:?}");
    assert_eq!(sum(|d| d.actual), row.actual, "{row:?}");
    assert_eq!(sum(|d| d.missing), row.missing, "{row:?}");
    assert_eq!(sum(|d| d.surplus), row.surplus, "{row:?}");
    assert_eq!(sum(|d| d.substituted), row.substituted, "{row:?}");
    assert_eq!(sum(|d| d.not_billable), row.not_billable, "{row:?}");
    row.days
        .iter()
        .map(|d| (d.day, d.expected, d.actual, d.missing, d.not_billable))
        .collect()
}

#[tokio::test]
async fn a_report_by_day_follows_the_autumn_clock_change() {
    // Three Berlin days around 25 October 2026, the 100-quarter-hour one in the
    // middle: the first delivered whole with four unbillable values, the second
    // half, the third not at all.
    let (from, to) = (berlin(2026, 10, 24, 0), berlin(2026, 10, 27, 0));
    let long_day = berlin(2026, 10, 25, 0);
    let delivered = [
        channel(Sparte::Strom, OBIS, from, long_day, |i| {
            if i < 4 {
                QualityFlag::Faulty
            } else {
                QualityFlag::Measured
            }
        }),
        channel(
            Sparte::Strom,
            OBIS,
            long_day,
            long_day + SignedDuration::from_mins(15 * 50),
            |_| QualityFlag::Measured,
        ),
    ];
    let (_h, store) = store_with(from, to, &delivered).await;

    let plain = store.completeness(from, to).await.expect("completeness");
    assert!(plain[0].days.is_empty(), "the breakdown is asked for");

    let report = store.completeness(from, to).by_day().await.expect("by day");
    assert_eq!(report.len(), 1, "{report:?}");
    assert_eq!(
        days_of(&report[0]),
        [
            (date(2026, 10, 24), 96, 96, 0, 4),
            (date(2026, 10, 25), 100, 50, 50, 0),
            (date(2026, 10, 26), 96, 0, 96, 0),
        ]
    );
}

#[tokio::test]
async fn a_report_by_day_puts_the_short_gas_day_on_the_gastag() {
    // Spring 2027: the clock jumps at 02:00 on 28 March. The Berlin calendar
    // day 28 March holds 92 quarter hours; the Gastag holding the jump is the
    // one that *starts* 06:00 on 27 March. A day boundary taken from calendar
    // midnight would put gas's short day a day late.
    let (from, to) = (berlin(2027, 3, 27, 0), berlin(2027, 3, 30, 0));
    let gas_from = berlin(2027, 3, 27, 6);
    let gas_to = berlin(2027, 3, 29, 6);
    let delivered = [
        channel(Sparte::Strom, OBIS, from, to, |_| QualityFlag::Measured),
        channel(Sparte::Gas, "7-20:99.33.17", gas_from, gas_to, |_| {
            QualityFlag::Measured
        }),
    ];
    let (_h, store) = store_with(from, to, &delivered).await;

    let report = store.completeness(from, to).by_day().await.expect("by day");
    let row = |sparte: Sparte| {
        report
            .iter()
            .find(|r| r.sparte == sparte)
            .unwrap_or_else(|| panic!("a {sparte:?} row: {report:?}"))
    };

    assert_eq!(
        days_of(row(Sparte::Strom)),
        [
            (date(2027, 3, 27), 96, 96, 0, 0),
            (date(2027, 3, 28), 92, 92, 0, 0),
            (date(2027, 3, 29), 96, 96, 0, 0),
        ]
    );
    // The range clips the first Gastag to its last six hours and the last one
    // to its first eighteen; both were left undelivered on purpose.
    assert_eq!(
        days_of(row(Sparte::Gas)),
        [
            (date(2027, 3, 26), 24, 0, 24, 0),
            (date(2027, 3, 27), 92, 92, 0, 0),
            (date(2027, 3, 28), 96, 96, 0, 0),
            (date(2027, 3, 29), 72, 0, 72, 0),
        ]
    );
}
