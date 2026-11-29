//! What MeterStore adds to `metering`, end to end.
//!
//! Run with `cargo run --example encoding`.
//!
//! This exercises the layer that is implemented today: the storage encoding,
//! correction versioning, and the tiering boundary. The hot and cold stores are
//! not wired up yet, so nothing here touches a database.

use metering::series::interval::Sparte;
use meterstore::encode::{StoredSeries, from_record_batch, to_record_batch};
use meterstore::watermark::{Tier, next_window};
use meterstore::{TieringWatermark, Version, VersionScope};

use metering::series::interval::MeterInterval;
use metering::{QualityFlag, Resolution};
use meterstore::delivery::{MeasurementSeries, MeasurementSource};
fn ts(s: &str) -> jiff::Timestamp {
    s.parse().expect("a literal instant")
}
use jiff::SignedDuration;
use jiff::Timestamp;

/// One day of 15-minute readings for a single measuring point.
fn day_of_readings(start: Timestamp, version: u128) -> StoredSeries {
    let intervals: Vec<MeterInterval> = (0..96)
        .map(|i| {
            let from = start + SignedDuration::from_mins(15 * i);
            // Deliberately six decimal places: this must survive exactly.
            let value = format!("0.2{:05}", i).parse().unwrap();
            MeterInterval::new(
                from,
                from + SignedDuration::from_mins(15),
                value,
                QualityFlag::Measured,
            )
            .expect("a non-empty interval")
            .with_obis("1-0:1.8.0".parse().unwrap())
        })
        .collect();

    let mut series = MeasurementSeries::new(
        // Parsed, not asserted: `MaloId` verifies the check digit, so a
        // transposition in the identifier fails here rather than filing a day of
        // readings against a measuring point that does not exist.
        "12345678905".parse().expect("a valid MaLo-ID"),
        "1-0:1.8.0".parse().ok(),
        intervals,
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: Some("MSCONS-2026-07-20-001".to_string()),
            sender_mp_id: "9900000000003".parse().expect("a valid Marktpartner-ID"),
        },
        // Ingestion time is injected, so this example is reproducible.
        ts("2026-07-27T06:00Z"),
    );
    series.resolution = Some(Resolution::QUARTER_HOUR);

    StoredSeries::new(
        series,
        meterstore::ScopedVersion::new(
            // Derived from the interval, never from the delivery month.
            VersionScope::for_interval("9900000000003", start, Sparte::Strom).unwrap(),
            Version::new(version).unwrap(),
        ),
        ts("2026-07-27T06:00Z"),
    )
}

fn main() -> meterstore::Result<()> {
    // ---- 1. Encode a day of metering data ------------------------------------
    let day = ts("2026-07-20T00:00Z");
    let original = day_of_readings(day, 20_260_721_000_001);

    let batch = to_record_batch(std::slice::from_ref(&original))?;
    println!(
        "encoded {} rows, {} columns",
        batch.num_rows(),
        batch.num_columns()
    );
    println!(
        "columns: {}",
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>()
            .join(", ")
    );

    // ---- 2. Round-trip is exact ----------------------------------------------
    let decoded = from_record_batch(&batch)?;
    let back = &decoded[0];

    assert_eq!(back.series.intervals.len(), 96);
    assert_eq!(back.series.malo_id, original.series.malo_id);
    for (a, b) in original.series.intervals.iter().zip(&back.series.intervals) {
        assert_eq!(a.value(), b.value(), "decimal must round-trip exactly");
        assert_eq!(a.from(), b.from());
        assert_eq!(a.to(), b.to(), "interval end is stored, never recomputed");
        assert_eq!(a.quality(), b.quality());
    }
    println!("round-trip exact: 96 intervals, decimals and boundaries preserved");

    // `metering` owns this derivation — we recompute rather than store it.
    println!(
        "worst quality (derived by metering): {:?}",
        back.series.worst_quality()
    );

    // ---- 3. A correction supersedes, it does not overwrite --------------------
    let correction = day_of_readings(day, 20_260_725_000_002);
    let both = to_record_batch(&[original.clone(), correction.clone()])?;
    println!(
        "\noriginal + correction = {} rows (nothing was overwritten)",
        both.num_rows()
    );
    println!(
        "correction supersedes original: {}",
        correction.version.supersedes(&original.version)?
    );

    // Across scopes the comparison is refused rather than answered wrongly.
    let other_operator = meterstore::ScopedVersion::new(
        VersionScope::new("9900000000029", 2026, 7)?,
        Version::new(99_999_999_999_999)?,
    );
    match other_operator.supersedes(&original.version) {
        Err(e) => println!("cross-scope comparison correctly refused: {e}"),
        Ok(_) => unreachable!("versions must not compare across operators"),
    }

    // ---- 4. The tiering boundary ---------------------------------------------
    let watermark = TieringWatermark::new(ts("2026-07-20T00:00Z"));
    println!("\nwatermark: {watermark}");
    for probe in [
        ts("2026-07-19T23:45Z"),
        ts("2026-07-20T00:00Z"),
        ts("2026-07-25T12:00Z"),
    ] {
        let tier = watermark.tier_for(probe);
        let store = match tier {
            Tier::Cold => "Iceberg",
            Tier::Hot => "Postgres",
        };
        println!("  {probe} -> {tier:?} ({store})");
    }

    // ---- 5. Window selection respects the settlement lag ----------------------
    let now = ts("2026-07-30T03:00Z");
    let lag = SignedDuration::from_hours(24 * 7);
    match next_window(watermark, now, lag, SignedDuration::from_hours(24))? {
        Some(window) => {
            println!(
                "\nnext archival window: {} .. {}",
                window.from(),
                window.to()
            );
            println!("  advances watermark to {}", window.resulting_watermark());
            assert!(window.to() <= now - lag, "must not reach into the lag");
        }
        None => println!("\nnothing to archive yet"),
    }

    // With a longer lag the same call declines to archive a partial window.
    if next_window(
        watermark,
        now,
        SignedDuration::from_hours(24 * 30),
        SignedDuration::from_hours(24),
    )?
    .is_none()
    {
        println!("  with a 30d settlement lag: correctly declines to archive");
    }

    Ok(())
}
