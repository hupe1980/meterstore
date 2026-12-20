//! The typed read builder's retrieval options, end to end against real
//! PostgreSQL: the newest interval without scanning the history, and a
//! quality filter pushed into the scan rather than applied by the caller.
//!
//! These exist so an application layer stops hand-rolling "latest sample" and
//! "exclude FAULTY/UNKNOWN" over a materialised whole-series read — the two
//! generic retrievals every meter-data consumer needs.

#![cfg(feature = "testkit")]

use crate::ts;
use jiff::SignedDuration;
use jiff::Timestamp;
use metering::QualityFlag;
use metering::series::interval::MeterInterval;
use meterstore::delivery::{MeasurementSeries, MeasurementSource};
use meterstore::testkit::TestHarness;
use rust_decimal::Decimal;

const START: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z

/// One channel carrying several 15-minute intervals, each with its own quality.
fn reading(intervals: &[(i64, QualityFlag)], version: u128) -> meterstore::encode::StoredSeries {
    on_channel("1-0:1.8.0", intervals, version)
}

/// [`reading`], on a named channel — a measuring point has several.
fn on_channel(
    obis: &str,
    intervals: &[(i64, QualityFlag)],
    version: u128,
) -> meterstore::encode::StoredSeries {
    let ivs: Vec<MeterInterval> = intervals
        .iter()
        .enumerate()
        .map(|(i, (kwh, quality))| {
            let from = START + SignedDuration::from_mins(15 * i as i64);
            MeterInterval::new(
                from,
                from + SignedDuration::from_mins(15),
                Decimal::new(*kwh, 0),
                *quality,
            )
            .expect("a non-empty interval")
            .with_obis(obis.parse().unwrap())
        })
        .collect();
    let series = MeasurementSeries::new(
        "12345678905".parse().unwrap(),
        obis.parse().ok(),
        ivs,
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().expect("a valid Marktpartner-ID"),
        },
        ts("2026-07-26T06:00Z"),
    );
    meterstore::encode::StoredSeries::new(
        series,
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval(
                "9900000000003",
                START,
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
async fn latest_finds_the_newest_reading_in_either_tier() {
    // `latest` answers from the hot tier alone when it can, because the tiering
    // invariant says the newest row is there whenever the hot tier holds any.
    // The branch a probe could silently break is the other one: a channel whose
    // readings are *all* archived, where the hot tier has nothing and the answer
    // is only in the cold tier.
    let (h, store) = store().await;
    store
        .append(&[reading(
            &[(10, QualityFlag::Measured), (20, QualityFlag::Measured)],
            20_260_720_000_001,
        )])
        .await
        .expect("append");

    // Archive it, leaving the hot tier empty for this channel.
    h.ensure_partitions(START, START + SignedDuration::from_hours(24 * 10))
        .await
        .expect("partitions");
    let archived = store
        .admin()
        .archiver()
        .catch_up(START + SignedDuration::from_hours(24 * 9), 8)
        .await
        .expect("archive");
    let rows: u64 = archived.iter().map(|o| o.rows).sum();
    assert!(rows > 0, "the fixture must actually archive something");

    let found = store
        .series("12345678905")
        .unwrap()
        .latest()
        .await
        .expect("latest over an archived channel")
        .expect("the reading is in the cold tier, not gone");
    assert_eq!(
        found.from(),
        START + SignedDuration::from_mins(15),
        "the fallback must find the newest archived reading"
    );
}

#[tokio::test]
async fn latest_returns_the_newest_interval() {
    let (_h, store) = store().await;
    store
        .append(&[reading(
            &[
                (10, QualityFlag::Measured),
                (20, QualityFlag::Measured),
                (30, QualityFlag::Measured),
            ],
            20_260_720_000_001,
        )])
        .await
        .expect("append");

    let latest = store
        .series("12345678905")
        .unwrap()
        .latest()
        .await
        .expect("latest")
        .expect("a reading exists");

    assert_eq!(
        latest.from(),
        START + SignedDuration::from_mins(30),
        "the newest start"
    );
    assert_eq!(latest.value(), Decimal::new(30, 0));
}

#[tokio::test]
async fn latest_on_an_empty_range_is_absence() {
    let (_h, store) = store().await;
    let latest = store
        .series("12345678905")
        .unwrap()
        .range(
            START + SignedDuration::from_hours(24),
            START + SignedDuration::from_hours(24 * 2),
        )
        .latest()
        .await
        .expect("latest");
    assert!(latest.is_none(), "no rows in the range");
}

#[tokio::test]
async fn quality_in_filters_to_the_accepted_set() {
    let (_h, store) = store().await;
    store
        .append(&[reading(
            &[
                (10, QualityFlag::Measured),
                (20, QualityFlag::Faulty),
                (30, QualityFlag::Substituted),
            ],
            20_260_720_000_001,
        )])
        .await
        .expect("append");

    // Billable-only: exclude FAULTY (and UNKNOWN, absent here).
    let billable = store
        .series("12345678905")
        .unwrap()
        .quality_in(&[
            QualityFlag::Measured,
            QualityFlag::Estimated,
            QualityFlag::Substituted,
            QualityFlag::Calculated,
            QualityFlag::Corrected,
            QualityFlag::Preliminary,
        ])
        .collect()
        .await
        .expect("collect")
        .expect("some intervals survive");
    assert_eq!(
        billable.intervals.len(),
        2,
        "the FAULTY interval is dropped"
    );
    assert!(
        billable
            .intervals
            .iter()
            .all(|i| i.quality() != QualityFlag::Faulty)
    );

    // Measured only.
    let measured = store
        .series("12345678905")
        .unwrap()
        .quality_in(&[QualityFlag::Measured])
        .intervals()
        .await
        .expect("intervals");
    assert_eq!(measured.len(), 1);
    assert_eq!(measured[0].value(), Decimal::new(10, 0));
}

#[tokio::test]
async fn an_empty_quality_filter_is_a_no_op() {
    let (_h, store) = store().await;
    store
        .append(&[reading(
            &[(10, QualityFlag::Measured), (20, QualityFlag::Faulty)],
            20_260_720_000_001,
        )])
        .await
        .expect("append");

    let all = store
        .series("12345678905")
        .unwrap()
        .quality_in(&[])
        .intervals()
        .await
        .expect("intervals");
    assert_eq!(all.len(), 2, "an empty filter keeps every interval");
}

#[tokio::test]
async fn latest_respects_the_quality_filter() {
    // The current MEASURED reading, ignoring a newer FAULTY interval — the
    // combination a "last good reading" display needs.
    let (_h, store) = store().await;
    store
        .append(&[reading(
            &[
                (10, QualityFlag::Measured),
                (20, QualityFlag::Measured),
                (30, QualityFlag::Faulty),
            ],
            20_260_720_000_001,
        )])
        .await
        .expect("append");

    let last_good = store
        .series("12345678905")
        .unwrap()
        .quality_in(&[QualityFlag::Measured])
        .latest()
        .await
        .expect("latest")
        .expect("a measured reading exists");
    assert_eq!(last_good.from(), START + SignedDuration::from_mins(15));
    assert_eq!(last_good.value(), Decimal::new(20, 0));
}

#[tokio::test]
async fn a_measuring_point_reads_back_channel_by_channel() {
    // The gap this closes. `collect` refuses a range spanning two channels — and
    // the refusal is right, folding import and export doubles the month — but a
    // measuring point *is* a set of registers, and a billing period projecting
    // Bezug across HT, NT and total is a question about all of them.
    //
    // Before this, the only way to ask was a hand-written `SELECT DISTINCT
    // obis_code` followed by one typed read per channel: SQL in front of the API
    // whose whole point is that callers do not write SQL, and `1 + N` round trips
    // with version resolution and the tier split held outside the store by
    // convention.
    let (_h, store) = store().await;
    store
        .append(&[
            on_channel(
                "1-0:1.8.0",
                &[(10, QualityFlag::Measured)],
                20_260_720_000_001,
            ),
            on_channel(
                "1-0:1.8.1",
                &[(4, QualityFlag::Measured)],
                20_260_720_000_002,
            ),
            on_channel(
                "1-0:1.8.2",
                &[(6, QualityFlag::Measured)],
                20_260_720_000_003,
            ),
        ])
        .await
        .expect("append");

    // The list, without decoding an interval.
    let channels = store
        .series("12345678905")
        .unwrap()
        .range(START, START + SignedDuration::from_hours(24))
        .channels()
        .await
        .expect("channels");
    assert_eq!(
        channels.iter().map(ToString::to_string).collect::<Vec<_>>(),
        ["1-0:1.8.0", "1-0:1.8.1", "1-0:1.8.2"],
        "in OBIS order"
    );

    // The whole point, in one scan.
    let (by_channel, provenance) = store
        .series("12345678905")
        .unwrap()
        .range(START, START + SignedDuration::from_hours(24))
        .collect_by_channel_with_provenance()
        .await
        .expect("collect_by_channel");

    assert_eq!(by_channel.len(), 3);
    let total: Decimal = by_channel
        .values()
        .flat_map(|r| r.series.intervals.iter().map(|i| i.value()))
        .sum();
    assert_eq!(total, Decimal::new(20, 0), "10 + 4 + 6, each counted once");

    for (channel, resolved) in &by_channel {
        assert_eq!(
            resolved.series.obis_code.as_ref(),
            Some(channel),
            "each series names its own channel"
        );
        assert!(
            resolved
                .series
                .intervals
                .iter()
                .all(|i| i.obis().as_ref() == Some(channel)),
            "and carries no other channel's intervals"
        );
    }

    // One boundary for the whole map, which is what the `1 + N` spelling cannot
    // say: there, each channel is read against a boundary observed at a different
    // moment.
    assert_eq!(provenance.watermarks().len(), 1);

    // And the single-channel read still refuses, so nothing was loosened.
    let err = store
        .series("12345678905")
        .unwrap()
        .range(START, START + SignedDuration::from_hours(24))
        .collect()
        .await
        .expect_err("three channels cannot be one MeasurementSeries");
    assert!(err.to_string().contains("two channels"), "{err}");
}

#[tokio::test]
async fn the_channel_list_is_narrowed_by_everything_the_read_was() {
    // A list that ignored the builder's filters would be worse than no list: an
    // operator would act on channels the read they are about to run cannot see.
    let (_h, store) = store().await;
    store
        .append(&[
            on_channel(
                "1-0:1.8.0",
                &[(10, QualityFlag::Measured)],
                20_260_720_000_001,
            ),
            on_channel(
                "1-0:2.8.0",
                &[(3, QualityFlag::Measured)],
                20_260_720_000_002,
            ),
        ])
        .await
        .expect("append");

    // Narrowed by the range: a window holding nothing lists nothing.
    let none = store
        .series("12345678905")
        .unwrap()
        .range(
            START + SignedDuration::from_hours(24),
            START + SignedDuration::from_hours(24 * 2),
        )
        .channels()
        .await
        .expect("channels");
    assert!(none.is_empty(), "{none:?}");

    // Narrowed by the channel filter itself, which is the degenerate case.
    let one = store
        .series("12345678905")
        .unwrap()
        .obis("1-0:2.8.0")
        .unwrap()
        .channels()
        .await
        .expect("channels");
    assert_eq!(
        one.iter().map(ToString::to_string).collect::<Vec<_>>(),
        ["1-0:2.8.0"]
    );

    // And `channels` takes `&self`, so the builder survives to be collected.
    let query = store
        .series("12345678905")
        .unwrap()
        .obis("1-0:1.8.0")
        .unwrap();
    assert_eq!(query.channels().await.expect("channels").len(), 1);
    let series = query.collect().await.expect("collect").expect("rows");
    assert_eq!(series.intervals.len(), 1);
}

/// A Lastgang table that identifies a reading by its **Messlokation**.
///
/// The shape a Marktlokation with two meters needs: `melo_id` joins the merge
/// key, so each meter's channel is its own series rather than a second delivery
/// of the first one.
fn identified_by_melo() -> meterstore::ValidatedTableConfig {
    meterstore::TableConfig::new(meterstore::testkit::TestHarness::TABLE)
        .settlement_lag(SignedDuration::from_hours(24))
        .identify_by_melo(true)
        .build()
        .expect("config")
}

/// [`on_channel`], labelled with a Messlokation.
fn from_meter(melo: &str, kwh: i64, version: u128) -> meterstore::encode::StoredSeries {
    let mut stored = on_channel("1-0:1.8.0", &[(kwh, QualityFlag::Measured)], version);
    stored.series = stored
        .series
        .with_melo_id(melo.parse().expect("a valid MeLo-ID"));
    stored
}

const METER_A: &str = "DE0001234567890123456789012345678";
const METER_B: &str = "DE0009876543210987654321098765432";

#[tokio::test]
async fn a_series_read_narrows_to_one_messlokation() {
    // Two meters under one Marktlokation, both carrying `1-0:1.8.0` at the same
    // instant. Unnarrowed, `collect` folds them into one series and the total is
    // twice the truth — which is why `melo` exists on this builder and not only
    // on the register one.
    let harness = meterstore::testkit::TestHarness::with_config(identified_by_melo())
        .await
        .expect("harness");
    harness
        .ensure_partitions(START, START + SignedDuration::from_hours(24 * 2))
        .await
        .expect("partitions");
    harness.seed_watermark(START).await.expect("watermark");
    let store = harness.store().await.expect("store");

    store
        .append(&[
            from_meter(METER_A, 10, 20_260_720_000_001),
            from_meter(METER_B, 7, 20_260_720_000_002),
        ])
        .await
        .expect("append");

    // Unnarrowed, the fold is refused rather than doubling the month — and the
    // message names the narrowing that fixes it, which is the typed one.
    let err = store
        .series("12345678905")
        .unwrap()
        .obis("1-0:1.8.0")
        .unwrap()
        .collect()
        .await
        .expect_err("two meters are two readings, not one series")
        .to_string();
    assert!(err.contains("two readings"), "{err}");
    assert!(
        err.contains(".melo(..)"),
        "the fix has to be the typed one: {err}"
    );

    // Narrowed, and the value is the one meter's.
    for (melo, want) in [(METER_A, 10), (METER_B, 7)] {
        let one = store
            .series("12345678905")
            .unwrap()
            .melo(melo)
            .unwrap()
            .obis("1-0:1.8.0")
            .unwrap()
            .collect()
            .await
            .expect("collect")
            .expect("rows");
        assert_eq!(one.intervals.len(), 1, "{melo}");
        assert_eq!(one.intervals[0].value(), Decimal::new(want, 0), "{melo}");
    }
}

#[tokio::test]
async fn a_messlokation_is_parsed_rather_than_matched_as_a_string() {
    // The failure this closes. `column_eq("melo_id", …)` takes a bare
    // `ScalarValue`: a lower-cased or truncated Zählpunktbezeichnung matches
    // nothing at all, and an empty series is indistinguishable from a meter that
    // reported nothing — which is the report a settlement run would act on.
    let harness = meterstore::testkit::TestHarness::with_config(identified_by_melo())
        .await
        .expect("harness");
    harness
        .ensure_partitions(START, START + SignedDuration::from_hours(24 * 2))
        .await
        .expect("partitions");
    harness.seed_watermark(START).await.expect("watermark");
    let store = harness.store().await.expect("store");
    store
        .append(&[from_meter(METER_A, 10, 20_260_720_000_001)])
        .await
        .expect("append");

    // The untyped door: silently empty.
    let silent = store
        .series("12345678905")
        .unwrap()
        .column_eq(
            "melo_id",
            datafusion::common::ScalarValue::Utf8(Some(METER_A.to_lowercase())),
        )
        .unwrap()
        .collect()
        .await
        .expect("collect");
    assert!(
        silent.is_none(),
        "an unparsed literal matches nothing, which is the whole problem"
    );

    // The typed one: the same input, canonicalised, finds the reading.
    let found = store
        .series("12345678905")
        .unwrap()
        .melo(METER_A.to_lowercase())
        .unwrap()
        .collect()
        .await
        .expect("collect")
        .expect("rows");
    assert_eq!(found.intervals[0].value(), Decimal::new(10, 0));

    // And a value that is not a Zählpunktbezeichnung fails at the call, naming
    // the column, rather than becoming a predicate nothing matches.
    let err = store
        .series("12345678905")
        .unwrap()
        .melo("DE000123456789")
        .expect_err("33 characters, and this is fourteen")
        .to_string();
    assert!(err.contains("melo_id"), "{err}");

    // Whatever the caller is holding. A read of this store hands back a
    // `MeloId`, and narrowing to one must not go back through a string.
    let parsed: metering::ids::MeloId = METER_A.parse().unwrap();
    assert!(
        store
            .series("12345678905")
            .unwrap()
            .melo(parsed)
            .unwrap()
            .collect()
            .await
            .expect("collect")
            .is_some()
    );
}

/// A substitute keeps the VDE FNN procedure that formed it, in both tiers.
///
/// The slots come from `metering`'s own Strom chain rather than a literal, and
/// reach the store through `MeasurementSource::from(&Substitute)`, so a field the
/// conversion forgets, the encoder drops or the cold writer loses fails here.
#[tokio::test]
async fn a_substitute_keeps_its_procedure_in_both_tiers() {
    use metering::prelude::*;
    use metering::vee::substitute::{Procedure, SubstitutionReason};

    // 2026-07-20 Strom day, one hour missing at 10:00 local (08:00Z): within
    // the harness's partitions and above its watermark.
    let day = DayBoundary::Strom.day(date(2026, 7, 20)).unwrap();
    let slots = day
        .intervals(Resolution::QUARTER_HOUR)
        .enumerate()
        .filter(|(i, _)| !(40..44).contains(i))
        .map(|(_, slot)| MeterInterval::quarter_hour(slot.start(), dec!(1), QualityFlag::Measured))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let series = Series::new(Resolution::QUARTER_HOUR, DayBoundary::Strom, slots).unwrap();
    let report = validate(&series, &Rules::strom(day, ts("2026-08-01T00:00Z"), None));
    let policy = Policy::strom(
        Fristenkalender::default(),
        SubstitutionReason::CommunicationFailure,
    );
    let filled = substitute(&series, &report, &policy).unwrap();
    let slot = &filled.substitutes[0];
    assert_eq!(
        slot.procedure,
        Some(Procedure::Interpolation),
        "the fixture is MVE008"
    );

    let intervals: Vec<MeterInterval> = filled
        .series
        .iter()
        .filter(|iv| filled.substitutes.iter().any(|s| s.from == iv.from()))
        .map(|iv| iv.clone().with_obis("1-0:1.8.0".parse().unwrap()))
        .collect();
    assert_eq!(intervals.len(), 4);
    let stored = meterstore::encode::StoredSeries::new(
        MeasurementSeries::new(
            "12345678905".parse().unwrap(),
            "1-0:1.8.0".parse().ok(),
            intervals,
            MeasurementSource::from(slot),
            ts("2026-07-26T06:00Z"),
        ),
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval(
                "9900000000003",
                START,
                metering::series::interval::Sparte::Strom,
            )
            .unwrap(),
            meterstore::Version::new(20_260_720_000_001).unwrap(),
        ),
        ts("2026-07-26T06:00Z"),
    );

    let (h, store) = store().await;
    store.append(&[stored]).await.expect("append");

    let procedure_read = || async {
        let deliveries = store
            .series("12345678905")
            .unwrap()
            .collect_deliveries()
            .await
            .expect("deliveries");
        assert_eq!(deliveries.len(), 1);
        match &deliveries[0].series.source {
            MeasurementSource::AutoSubstitute { procedure, .. } => *procedure,
            other => panic!("expected a substitute, read {other:?}"),
        }
    };
    assert_eq!(
        procedure_read().await,
        Some(Procedure::Interpolation),
        "hot"
    );

    h.ensure_partitions(START, START + SignedDuration::from_hours(24 * 10))
        .await
        .expect("partitions");
    let archived = store
        .admin()
        .archiver()
        .catch_up(START + SignedDuration::from_hours(24 * 9), 8)
        .await
        .expect("archive");
    assert!(
        archived.iter().map(|o| o.rows).sum::<u64>() > 0,
        "the fixture must archive"
    );
    assert_eq!(
        procedure_read().await,
        Some(Procedure::Interpolation),
        "cold"
    );
}
