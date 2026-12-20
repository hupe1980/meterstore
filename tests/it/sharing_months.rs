//! `metering`'s shared § 42c test months, stored, read back and settled.
//!
//! The file is the one `metering` publishes, written by a generator that uses
//! exact fractions and no `metering` at all. `metering` checks its own
//! `allocate` against it; this checks that what the store serves is what was
//! delivered: every quarter, both DST days, a correction that supersedes a first
//! delivery, from PostgreSQL, from Iceberg and from a window spanning both.
//! A total that matches the file to the last decimal is the test: a lost,
//! doubled, shifted or stale quarter moves at least one of them.

#![cfg(feature = "testkit")]

use std::collections::BTreeMap;
use std::str::FromStr;

use crate::ts;
use jiff::{SignedDuration, Timestamp};
use metering::allocation::community::{AllocationKey, ShareRounding};
use metering::allocation::formula::SplitFactor;
use metering::allocation::sharing::{Plant, allocate};
use metering::ids::{MaloId, MeloId};
use metering::{MeterInterval, QualityFlag, Resolution, Series};
use meterstore::delivery::{MeasurementSeries, MeasurementSource};
use meterstore::encode::StoredSeries;
use meterstore::testkit::TestHarness;
use meterstore::{MeterStore, ScopedVersion, Version, VersionScope};
use rust_decimal::Decimal;
use serde_json::Value;
use sha2::{Digest, Sha256};

/// `tests/fixtures/sharing/month.json` as `metering` 0.38.0 publishes it.
const FILE: &str = include_str!("../fixtures/sharing/month.json");

/// The SHA-256 of the published file. A fixture edited here would be a second
/// copy of the expectations that nobody independent wrote.
const PUBLISHED_SHA256: &str = "2d7bcc83388f22d94993ed96ed8ad010d233407ee07367ee9679a293397f0ead";

const OPERATOR: &str = "9900000000003";
const IMPORT: &str = "1-0:1.29.0";
const EXPORT: &str = "1-0:2.29.0";

fn file() -> Value {
    let digest: String = Sha256::digest(FILE.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(
        digest, PUBLISHED_SHA256,
        "the fixture is not the file metering publishes; copy it from the metering release"
    );
    serde_json::from_str(FILE).expect("the published fixture parses")
}

fn dec(v: &Value) -> Decimal {
    Decimal::from_str(v.as_str().expect("a decimal string")).expect("a decimal")
}

fn melo(v: &str) -> MeloId {
    v.parse().expect("a MeLo-ID")
}

/// One Marktlokation per Messlokation, so every series is its own reading.
fn malo(n: usize) -> MaloId {
    let prefix = format!("{:010}", 5_000_000_000u64 + n as u64);
    let check = MaloId::compute_check_digit(&prefix).expect("ten digits");
    format!("{prefix}{check}").parse().expect("a MaLo-ID")
}

/// Where one MeLo's values live: its MaLo and the channel for its role.
struct Point {
    melo: MeloId,
    malo: MaloId,
    obis: &'static str,
}

fn points(file: &Value) -> Vec<Point> {
    let plants = file["plants"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| (p["melo"].as_str().unwrap(), EXPORT));
    let members = file["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| (m.as_str().unwrap(), IMPORT));
    plants
        .chain(members)
        .enumerate()
        .map(|(n, (id, obis))| Point {
            melo: melo(id),
            malo: malo(n),
            obis,
        })
        .collect()
}

/// One delivery of `values` for `point`, starting at quarter `first` of the month.
fn delivery(
    point: &Point,
    month_from: Timestamp,
    first: usize,
    values: &[Value],
    version: u128,
    recorded_at: Timestamp,
) -> StoredSeries {
    let intervals = values
        .iter()
        .enumerate()
        .map(|(i, v)| {
            let from = month_from + SignedDuration::from_mins(15 * (first + i) as i64);
            MeterInterval::quarter_hour(from, dec(v), QualityFlag::Measured)
                .expect("a quarter hour")
                .with_obis(point.obis.parse().unwrap())
        })
        .collect();
    let series = MeasurementSeries::new(
        point.malo,
        point.obis.parse().ok(),
        intervals,
        MeasurementSource::Mscons {
            pid: 13_025,
            message_ref: None,
            sender_mp_id: OPERATOR.parse().unwrap(),
        },
        recorded_at,
    )
    .with_melo_id(point.melo)
    .with_resolution(Resolution::QUARTER_HOUR);
    StoredSeries::new(
        series,
        ScopedVersion::new(
            VersionScope::for_interval(OPERATOR, month_from, metering::Sparte::Strom).unwrap(),
            Version::new(version).unwrap(),
        ),
        recorded_at,
    )
}

/// Every series of the month, as the store serves it to `store`'s session.
async fn read(
    store: &MeterStore,
    points: &[Point],
    from: Timestamp,
    to: Timestamp,
) -> BTreeMap<MeloId, (&'static str, Series)> {
    let mut out = BTreeMap::new();
    for point in points {
        let series = store
            .series(point.malo)
            .unwrap()
            .melo(point.melo)
            .unwrap()
            .obis(point.obis)
            .unwrap()
            .range(from, to)
            .collect_series()
            .await
            .expect("read")
            .unwrap_or_else(|| panic!("{} holds rows", point.melo));
        out.insert(point.melo, (point.obis, series));
    }
    out
}

fn key(v: &Value) -> AllocationKey {
    match v["type"].as_str().unwrap() {
        "PROPORTIONAL" => AllocationKey::Proportional,
        "CONSTANT" => AllocationKey::Constant {
            fractions: v["fractions"]
                .as_object()
                .unwrap()
                .iter()
                .map(|(m, f)| (melo(m), SplitFactor::new(dec(f)).unwrap()))
                .collect(),
        },
        other => panic!("unknown key {other}"),
    }
}

/// Settle what was read and compare every total with `expected`.
///
/// The quarter count is checked first: a missing quarter would otherwise
/// surface as whichever total it happens to move, or as `allocate`'s refusal
/// of an unusable quarter, neither of which names the store as the cause.
fn settle(
    file: &Value,
    month: &Value,
    read: &BTreeMap<MeloId, (&'static str, Series)>,
    expected: &Value,
    label: &str,
) -> Result<(), String> {
    let quarters = month["quarters"].as_u64().unwrap() as usize;
    for (id, (_, series)) in read {
        let served = series.as_slice().len();
        if served != quarters {
            return Err(format!(
                "{label}: {id} served {served} quarters, the month has {quarters}"
            ));
        }
    }

    let from: Timestamp = month["from"].as_str().unwrap().parse().unwrap();
    let to: Timestamp = month["to"].as_str().unwrap().parse().unwrap();
    let plants_json = file["plants"].as_array().unwrap();
    let rosters: Vec<Vec<MeloId>> = plants_json
        .iter()
        .map(|p| {
            p["members"]
                .as_array()
                .unwrap()
                .iter()
                .map(|m| melo(m.as_str().unwrap()))
                .collect()
        })
        .collect();
    let keys: Vec<AllocationKey> = plants_json.iter().map(|p| key(&p["key"])).collect();
    let plants: Vec<Plant<'_>> = plants_json
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let id = melo(p["melo"].as_str().unwrap());
            Plant {
                id,
                generation: &read[&id].1,
                members: &rosters[i],
                key: &keys[i],
            }
        })
        .collect();
    let participants: Vec<(MeloId, &Series)> = read
        .iter()
        .filter(|(_, (obis, _))| *obis == IMPORT)
        .map(|(id, (_, s))| (*id, s))
        .collect();
    assert_eq!(file["rounding"], "QUANTITY");
    let result = allocate((from, to), &plants, &participants, ShareRounding::Quantity)
        .map_err(|e| format!("{label}: allocate: {e}"))?;
    assert_eq!(result.rows().len(), quarters, "{label}");

    let totals = result.totals();
    let mut wrong = Vec::new();
    let mut eq = |what: String, got: Decimal, want: &Value| {
        if got != dec(want) {
            wrong.push(format!("{what}: {got} ≠ {}", dec(want)));
        }
    };
    eq("pool".into(), totals.pool, &expected["pool"]);
    eq("allocated".into(), totals.allocated, &expected["allocated"]);
    eq("residual".into(), totals.residual, &expected["residual"]);
    for (id, want) in expected["plants"].as_object().unwrap() {
        let got = &totals.plants[&melo(id)];
        eq(
            format!("{id} generation"),
            got.generation,
            &want["generation"],
        );
        eq(format!("{id} pool"), got.pool, &want["pool"]);
        eq(format!("{id} allocated"), got.allocated, &want["allocated"]);
        eq(format!("{id} residual"), got.residual, &want["residual"]);
        for (member, credit) in want["credits"].as_object().unwrap() {
            eq(
                format!("{id} credit to {member}"),
                got.credits[&melo(member)],
                credit,
            );
        }
    }
    for (id, want) in expected["members"].as_object().unwrap() {
        let got = &totals.members[&melo(id)];
        eq(
            format!("{id} consumption"),
            got.consumption,
            &want["consumption"],
        );
        eq(format!("{id} demand"), got.demand, &want["demand"]);
        eq(format!("{id} allocated"), got.allocated, &want["allocated"]);
        eq(
            format!("{id} supplementary supply"),
            got.supplementary_supply,
            &want["supplementary_supply"],
        );
    }
    if wrong.is_empty() {
        Ok(())
    } else {
        Err(format!("{label}: {}", wrong.join("; ")))
    }
}

/// The UTC midnight at or before `at`: the store's partitions are UTC days.
fn utc_day(at: Timestamp) -> Timestamp {
    let secs = at.as_second();
    Timestamp::from_second(secs - secs.rem_euclid(86_400)).unwrap()
}

/// Store one month, then settle it from hot, mixed and cold reads.
async fn run_month(index: usize) {
    let file = file();
    let month = &file["months"][index];
    let from: Timestamp = month["from"].as_str().unwrap().parse().unwrap();
    let to: Timestamp = month["to"].as_str().unwrap().parse().unwrap();
    let points = points(&file);

    let config = meterstore::TableConfig::new(TestHarness::TABLE)
        .settlement_lag(SignedDuration::from_hours(24))
        .identify_by_melo(true)
        .build()
        .expect("config");
    let harness = TestHarness::with_config(config).await.expect("harness");
    let floor = utc_day(from);
    let end = utc_day(to) + SignedDuration::from_hours(24 * 4);
    harness
        .ensure_partitions(floor, end)
        .await
        .expect("partitions");
    harness.seed_watermark(floor).await.expect("watermark");
    let store = harness.store().await.expect("store");

    // The first delivery: every series in full, with the values a member's
    // meter reported before the correction where the file names them.
    let first_recorded = to + SignedDuration::from_hours(24 * 5);
    let corrected_recorded = to + SignedDuration::from_hours(24 * 20);
    let known_before_correction = to + SignedDuration::from_hours(24 * 10);
    let mut first = Vec::new();
    for point in &points {
        let key = point.melo.to_string();
        let source = if point.obis == EXPORT {
            &month["generation"][&key]
        } else {
            &month["consumption"][&key]
        };
        let mut values = source.as_array().unwrap().clone();
        for d in month["first_delivery"].as_array().into_iter().flatten() {
            if d["member"].as_str() == Some(key.as_str()) {
                let at = d["index"].as_u64().unwrap() as usize;
                for (i, v) in d["values"].as_array().unwrap().iter().enumerate() {
                    values[at + i] = v.clone();
                }
            }
        }
        first.push(delivery(point, from, 0, &values, 1, first_recorded));
    }
    store.append(&first).await.expect("first delivery");

    // The correction: only the quarters that changed, at a later version.
    let mut corrections = Vec::new();
    for d in month["first_delivery"].as_array().into_iter().flatten() {
        let point = points
            .iter()
            .find(|p| p.melo.to_string() == d["member"].as_str().unwrap())
            .unwrap();
        let at = d["index"].as_u64().unwrap() as usize;
        let len = d["values"].as_array().unwrap().len();
        let values = &month["consumption"][d["member"].as_str().unwrap()]
            .as_array()
            .unwrap()[at..at + len];
        corrections.push(delivery(point, from, at, values, 2, corrected_recorded));
    }
    if !corrections.is_empty() {
        store.append(&corrections).await.expect("correction");
    }
    let rows_written = (month["quarters"].as_u64().unwrap() as usize * points.len()
        + corrections
            .iter()
            .map(|c| c.series.intervals.len())
            .sum::<usize>()) as u64;

    let check = |phase: &'static str| {
        let (file, month, points, store) = (&file, month, &points, &store);
        async move {
            let now = read(store, points, from, to).await;
            settle(
                file,
                month,
                &now,
                &month["expected"],
                &format!("{phase}, current"),
            )
            .unwrap();
            if month.get("expected_first").is_some() {
                let then = store
                    .as_known_at(known_before_correction)
                    .await
                    .expect("as_known_at");
                let before = read(&then, points, from, to).await;
                settle(
                    file,
                    month,
                    &before,
                    &month["expected_first"],
                    &format!("{phase}, before the correction"),
                )
                .unwrap();
            }
            now
        }
    };

    let hot = check("hot").await;

    // A quarter the store failed to serve is named as one, before any total.
    let day: Timestamp =
        ts(month["from"].as_str().unwrap()) + SignedDuration::from_hours(24 * 24 + 12);
    let mut short = hot;
    let (id, (obis, series)) = short.pop_first().unwrap();
    let kept = series
        .into_intervals()
        .into_iter()
        .filter(|iv| iv.from() != day)
        .collect();
    short.insert(
        id,
        (
            obis,
            Series::new(Resolution::QUARTER_HOUR, metering::DayBoundary::Strom, kept).unwrap(),
        ),
    );
    let err = settle(&file, month, &short, &month["expected"], "short").unwrap_err();
    assert!(err.contains("quarters"), "{err}");

    // Mixed: half the month archived, the rest still in PostgreSQL.
    let archiver = store.admin().archiver();
    let half = archiver
        .catch_up(floor + SignedDuration::from_hours(24 * 17), 64)
        .await
        .expect("archive half");
    let archived: u64 = half.iter().map(|o| o.rows).sum();
    assert!(
        0 < archived && archived < rows_written,
        "a mixed window: {archived} of {rows_written}"
    );
    check("mixed").await;

    // Cold: every row of the month archived.
    let rest = archiver.catch_up(end, 64).await.expect("archive the rest");
    let archived = archived + rest.iter().map(|o| o.rows).sum::<u64>();
    assert_eq!(
        archived, rows_written,
        "the whole month is in the cold tier"
    );
    check("cold").await;
}

#[tokio::test]
async fn october_2026_settles_to_the_shared_totals_from_every_tier() {
    run_month(0).await;
}

#[tokio::test]
async fn march_2027_settles_to_the_shared_totals_from_every_tier() {
    run_month(1).await;
}

#[test]
fn the_fixture_is_the_published_file() {
    let file = file();
    let quarters: Vec<u64> = file["months"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["quarters"].as_u64().unwrap())
        .collect();
    // Both DST days: October has the 25-hour day, March the 23-hour one.
    assert_eq!(quarters, [31 * 96 + 4, 31 * 96 - 4]);

    // A changed file fails the pin before anything reads it.
    let tampered = FILE.replacen("\"0.15\"", "\"0.16\"", 1);
    let digest: String = Sha256::digest(tampered.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_ne!(digest, PUBLISHED_SHA256);
}
