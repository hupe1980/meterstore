//! Transaction-time reads: the resolved value **as it was known at** an instant,
//! end to end against real PostgreSQL.
//!
//! `store.as_known_at(t)` pins the row-level `recorded_at` axis rather than an
//! Iceberg snapshot, so — unlike `as_of` — it works on the hot tier too. Only
//! versions recorded by `t` enter resolution, so a correction delivered later,
//! and an interval first stored later, are both invisible; a read without the
//! ceiling sees current knowledge.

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

// Transaction-time instants: T1 stores the original, T2 the correction.
const T1: Timestamp = Timestamp::constant(1785045600, 0); // 2026-07-26T06:00Z
const T_MID: Timestamp = Timestamp::constant(1785067200, 0); // 2026-07-26T12:00Z
const T2: Timestamp = Timestamp::constant(1785132000, 0); // 2026-07-27T06:00Z

/// One interval at `from`, at a value, version and transaction time.
fn stored(
    from: Timestamp,
    kwh: impl Into<Decimal>,
    version: u128,
    recorded_at: Timestamp,
) -> meterstore::encode::StoredSeries {
    stored_from(
        from,
        kwh,
        version,
        recorded_at,
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().expect("a valid Marktpartner-ID"),
        },
    )
}

fn stored_from(
    from: Timestamp,
    kwh: impl Into<Decimal>,
    version: u128,
    recorded_at: Timestamp,
    source: MeasurementSource,
) -> meterstore::encode::StoredSeries {
    let series = MeasurementSeries::new(
        "12345678905".parse().unwrap(),
        "1-0:1.8.0".parse().ok(),
        vec![
            MeterInterval::new(
                from,
                from + SignedDuration::from_mins(15),
                kwh.into(),
                QualityFlag::Measured,
            )
            .expect("a non-empty interval")
            .with_obis("1-0:1.8.0".parse().unwrap()),
        ],
        source,
        recorded_at,
    );
    meterstore::encode::StoredSeries::new(
        series,
        meterstore::ScopedVersion::new(
            meterstore::VersionScope::for_interval(
                "9900000000003",
                from,
                metering::series::interval::Sparte::Strom,
            )
            .unwrap(),
            meterstore::Version::new(version).unwrap(),
        ),
        recorded_at,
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

/// Read the single interval's value from the resolved series.
async fn value_at(store: &meterstore::MeterStore, from: Timestamp) -> Option<Decimal> {
    let series = store
        .series("12345678905")
        .unwrap()
        .range(from, from + SignedDuration::from_mins(15))
        .collect()
        .await
        .expect("collect");
    series.and_then(|s| s.intervals.first().map(|i| i.value()))
}

#[tokio::test]
async fn as_known_at_sees_the_value_in_force_at_that_time() {
    let (_h, store) = store().await;

    // Original recorded at T1, correction (higher version) recorded at T2.
    store
        .append(&[stored(START, 10, 20_260_726_060_000, T1)])
        .await
        .expect("append original");
    store
        .append(&[stored(START, 42, 20_260_727_060_000, T2)])
        .await
        .expect("append correction");

    // Current knowledge: the correction wins.
    assert_eq!(value_at(&store, START).await, Some(Decimal::new(42, 0)));

    // As known at T_MID (after the original, before the correction): the original.
    let mid = store.as_known_at(T_MID).await.expect("as_known_at");
    assert_eq!(
        value_at(&mid, START).await,
        Some(Decimal::new(10, 0)),
        "the correction was not yet known at T_MID"
    );

    // As known at T2: the correction is now visible.
    let after = store.as_known_at(T2).await.expect("as_known_at");
    assert_eq!(value_at(&after, START).await, Some(Decimal::new(42, 0)));
}

#[tokio::test]
async fn as_known_at_excludes_an_interval_first_stored_later() {
    // The set-membership property the hand-rolled correction overlay could not
    // give: an interval that did not exist yet is absent, not merely unchanged.
    let (_h, store) = store().await;

    store
        .append(&[stored(START, 10, 20_260_726_060_000, T1)])
        .await
        .expect("append first interval");
    // A second interval, first stored at T2.
    let later = START + SignedDuration::from_mins(15);
    store
        .append(&[stored(later, 20, 20_260_727_060_000, T2)])
        .await
        .expect("append later interval");

    let mid = store.as_known_at(T_MID).await.expect("as_known_at");
    assert_eq!(
        value_at(&mid, START).await,
        Some(Decimal::new(10, 0)),
        "the interval known at T_MID is present"
    );
    assert_eq!(
        value_at(&mid, later).await,
        None,
        "the interval first stored at T2 did not exist at T_MID"
    );

    // Current knowledge holds both.
    assert_eq!(value_at(&store, later).await, Some(Decimal::new(20, 0)));
}

#[tokio::test]
async fn as_known_at_reads_the_same_after_archival_to_cold() {
    let (_h, store) = store().await;
    let agreement = |revision: &str| MeasurementSource::EnergySharing {
        agreement_ref: "pool-7".into(),
        agreement_version: revision.into(),
    };
    store
        .append(&[stored_from(
            START,
            10,
            20_260_726_060_000,
            T1,
            agreement("v1"),
        )])
        .await
        .expect("append original");
    store
        .append(&[stored_from(
            START,
            42,
            20_260_727_060_000,
            T2,
            agreement("v2"),
        )])
        .await
        .expect("append correction");

    async fn assert_share(
        store: &meterstore::MeterStore,
        at: Timestamp,
        kwh: i64,
        source: MeasurementSource,
    ) {
        let series = store
            .as_known_at(at)
            .await
            .unwrap()
            .series("12345678905")
            .unwrap()
            .range(START, START + SignedDuration::from_mins(15))
            .collect()
            .await
            .unwrap()
            .expect("share");
        assert_eq!(series.intervals[0].value(), Decimal::from(kwh));
        assert_eq!(series.source, source);
    }
    assert_share(&store, T_MID, 10, agreement("v1")).await;
    assert_share(&store, T2, 42, agreement("v2")).await;

    // Archive START's day into the cold tier.
    store
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 2), 8)
        .await
        .expect("archive");
    assert!(
        store.watermark().await.expect("watermark").get() > START,
        "the interval's day must have moved into cold"
    );

    assert_share(&store, T_MID, 10, agreement("v1")).await;
    assert_share(&store, T2, 42, agreement("v2")).await;
}

#[tokio::test]
async fn the_ceiling_reaches_the_raw_versions_relation_too() {
    // A session that reproduces a past state must not hand back rows it had not
    // been told about, whichever of its two relations is queried — including
    // `readings_versions`, which is where a correction history is read from.
    let (_h, store) = store().await;
    store
        .append(&[stored(START, 10, 20_260_726_060_000, T1)])
        .await
        .expect("append original");
    store
        .append(&[stored(START, 42, 20_260_727_060_000, T2)])
        .await
        .expect("append correction");

    let raw = store.raw_table();
    let count = |s: meterstore::MeterStore, sql: String| async move {
        let result = s.query(&sql).await.expect("query");
        result.batches().iter().map(|b| b.num_rows()).sum::<usize>()
    };

    // Current knowledge holds both versions of the interval.
    assert_eq!(
        count(store.clone(), format!("SELECT version FROM {raw}")).await,
        2
    );

    let mid = store.as_known_at(T_MID).await.expect("as_known_at");
    assert_eq!(
        count(mid, format!("SELECT version FROM {raw}")).await,
        1,
        "only the version recorded by T_MID was known then"
    );
}

#[tokio::test]
async fn a_ceiling_before_any_delivery_is_empty() {
    let (_h, store) = store().await;
    store
        .append(&[stored(START, 10, 20_260_726_060_000, T1)])
        .await
        .expect("append");

    let before = store
        .as_known_at(ts("2026-07-01T00:00Z"))
        .await
        .expect("as_known_at");
    assert_eq!(
        value_at(&before, START).await,
        None,
        "nothing had been recorded yet"
    );
}

#[tokio::test]
async fn configured_value_scale_is_exact_across_archival_correction_and_as_of_reads() {
    use meterstore::{ColdStore, Error, HotStore, TableConfig};
    let config = TableConfig::new(TestHarness::TABLE)
        .value_scale(7)
        .settlement_lag(SignedDuration::from_hours(24))
        .build()
        .unwrap();
    let harness = TestHarness::with_config(config).await.unwrap();
    harness.seed_watermark(START).await.unwrap();
    let store = harness.store().await.unwrap();
    let original = Decimal::new(1, 7);
    let corrected = Decimal::new(2, 7);
    let too_precise = Decimal::new(1, 8);
    assert!(
        matches!(store.append(&[stored(START, too_precise, 1, T1)]).await,
        Err(Error::Encode {what, ..}) if what == "value")
    );
    assert_eq!(
        store
            .append(&[stored(START, original, 1, T1)])
            .await
            .unwrap()
            .hot_rows,
        1
    );
    assert_eq!(value_at(&store, START).await, Some(original));

    store
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 2), 8)
        .await
        .unwrap();
    assert!(store.watermark().await.unwrap().get() > START);
    assert_eq!(value_at(&store, START).await, Some(original));
    let update = stored(START, corrected, 2, T2);
    let result = store.append(std::slice::from_ref(&update)).await.unwrap();
    assert_eq!(result.cold_rows, 1);
    assert_eq!(
        result.displacements[0].superseded.as_ref().unwrap().value,
        original
    );
    assert_eq!(store.append(&[update]).await.unwrap().cold_rows, 0);
    assert!(
        matches!(store.append(&[stored(START, too_precise, 3, T2)]).await,
        Err(Error::Encode {what, ..}) if what == "value")
    );
    assert_eq!(
        value_at(&store.as_known_at(T1).await.unwrap(), START).await,
        Some(original)
    );
    assert_eq!(
        value_at(&store.as_known_at(T2).await.unwrap(), START).await,
        Some(corrected)
    );

    let other = TableConfig::new(TestHarness::TABLE)
        .value_scale(8)
        .build()
        .unwrap();
    let incompatible = meterstore::encode::to_record_batch_for(
        &[stored(
            START + SignedDuration::from_hours(24),
            too_precise,
            1,
            T2,
        )],
        &other,
    )
    .unwrap();
    harness
        .ensure_partitions(
            START + SignedDuration::from_hours(24),
            START + SignedDuration::from_hours(24 * 2),
        )
        .await
        .unwrap();
    assert!(
        matches!(harness.hot().append(other.name(), &other.merge_key(), std::slice::from_ref(&incompatible)).await,
        Err(Error::Encode {what, ..}) if what == "value")
    );
    assert!(matches!(harness.cold().append_only(other.name(),
        meterstore::tiering::store::stream_of(vec![incompatible]),
        meterstore::tiering::store::WriteHints::default()).await,
        Err(Error::Encode {what, ..}) if what == "value"));
    assert!(
        value_at(&store, START + SignedDuration::from_hours(24))
            .await
            .is_none()
    );

    assert!(matches!(
        harness.hot().create_tables(&other).await,
        Err(Error::Config(_))
    ));
    assert!(matches!(
        harness.cold().create_tables(&other).await,
        Err(Error::Config(_))
    ));
}
