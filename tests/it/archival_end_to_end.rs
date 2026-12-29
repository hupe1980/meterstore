//! Archival against a real PostgreSQL and a real Iceberg warehouse.
//!
//! The unit tests prove the archiver's ordering against in-memory fakes. These
//! prove the same properties survive contact with the actual storage engines —
//! in particular that the watermark really does ride inside the Iceberg snapshot
//! summary, and can be read back after the process that wrote it is gone.

// Real infrastructure, so the fixtures live behind `testkit` like every other
// suite that needs them: `testkit::postgres` is what shares one container
// across the binary instead of starting one per test.
#![cfg(feature = "testkit")]

use std::sync::Arc;

use meterstore::cold::IcebergCold;
use meterstore::config::TableConfig;
use meterstore::hot::PostgresHot;
use meterstore::planner::SnapshotSelector;
use meterstore::tiering::Archiver;
use meterstore::tiering::store::{ColdStore, HotStore, PartitionId, WriteHints, stream_of};
use meterstore::watermark::{ArchivalWindow, TieringWatermark};

use crate::ts;
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent};
use iceberg_catalog_sql::{
    SQL_CATALOG_PROP_BIND_STYLE, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE, SqlBindStyle,
    SqlCatalogBuilder,
};
use jiff::SignedDuration;
use jiff::Timestamp;
use meterstore::delivery::MeasurementSource;
use sqlx::PgPool;

const TABLE: &str = "readings_versions";
const D20: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z
const D21: Timestamp = Timestamp::constant(1784592000, 0); // 2026-07-21T00:00Z
const D22: Timestamp = Timestamp::constant(1784678400, 0); // 2026-07-22T00:00Z
const D23: Timestamp = Timestamp::constant(1784764800, 0); // 2026-07-23T00:00Z
const D24: Timestamp = Timestamp::constant(1784851200, 0); // 2026-07-24T00:00Z
const NOW: Timestamp = Timestamp::constant(1785369600, 0); // 2026-07-30T00:00Z

struct Harness {
    hot: PostgresHot,
    /// The test's own connection, for SQL the store does not issue.
    pool: PgPool,
    cold: Arc<IcebergCold>,
    /// The raw catalogue, so a test can commit the way a *foreign* tool would.
    catalog: Arc<dyn Catalog>,
    _warehouse: tempfile::TempDir,
}

impl Harness {
    async fn start() -> Self {
        let url = meterstore::testkit::postgres::fresh_database()
            .await
            .expect("postgres");

        let pool = PgPool::connect(&url).await.expect("connect");

        let database = meterstore::Database::connect(&url).await.expect("database");
        let hot = PostgresHot::new(database);
        hot.create_table(TABLE).await.expect("create hot table");

        let warehouse = tempfile::tempdir().expect("temp warehouse");
        let warehouse_uri = format!("file://{}", warehouse.path().display());

        let catalog = SqlCatalogBuilder::default()
            .with_storage_factory(Arc::new(iceberg::io::LocalFsStorageFactory))
            .load(
                "meterstore",
                std::collections::HashMap::from([
                    (SQL_CATALOG_PROP_URI.to_string(), url.clone()),
                    (SQL_CATALOG_PROP_WAREHOUSE.to_string(), warehouse_uri),
                    (
                        SQL_CATALOG_PROP_BIND_STYLE.to_string(),
                        SqlBindStyle::DollarNumeric.to_string(),
                    ),
                ]),
            )
            .await
            .expect("build sql catalog");

        let catalog = Arc::new(catalog) as Arc<dyn Catalog>;
        let cold = Arc::new(IcebergCold::new(
            Arc::clone(&catalog),
            NamespaceIdent::new("metering".to_string()),
            8 * 1024 * 1024,
        ));
        cold.create_table(TABLE).await.expect("create cold table");

        Self {
            hot,
            pool,
            cold,
            catalog,
            _warehouse: warehouse,
        }
    }

    async fn insert_readings(&self, start: Timestamp, count: i64, version: i64) {
        let source = MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().expect("a valid Marktpartner-ID"),
        };
        let detail = serde_json::to_string(&source).unwrap();

        for i in 0..count {
            let from = start + SignedDuration::from_mins(15 * i);
            sqlx::query(sqlx::AssertSqlSafe(format!(
                r#"INSERT INTO "{TABLE}"
                   (malo_id, melo_id, obis_code, sparte, "from", "to", value, unit, quality,
                    resolution, source_kind, source_detail, provenance,
                    version, version_scope, recorded_at, balancing_day)
                   VALUES ($1,$2,$3,'STROM',$4,$5,$6,'KWH',$7,$8,$9,$10,$11,$12,$13,$14,
                           CAST(($4 AT TIME ZONE 'Europe/Berlin') AS DATE))"#
            )))
            .bind(format!("1234567890{}", i % 3))
            .bind(None::<String>)
            .bind(meterstore::canonical_obis("1-0:1.8.0").unwrap())
            .bind(crate::Pg(from))
            .bind(crate::Pg(from + SignedDuration::from_mins(15)))
            .bind(rust_decimal::Decimal::new(1_234_567 + i, 6))
            .bind(metering::QualityFlag::Measured.as_str())
            .bind(Some("PT15M"))
            .bind("MSCONS")
            .bind(Some(detail.as_str()))
            .bind(Some("[]"))
            .bind(rust_decimal::Decimal::new(version, 0))
            .bind("9900000000003:2026-07")
            .bind(crate::Pg(ts("2026-07-27T06:00Z")))
            .execute(&self.pool)
            .await
            .expect("insert");
        }
    }

    async fn hot_rows(&self) -> i64 {
        sqlx::query_scalar::<_, i64>(sqlx::AssertSqlSafe(format!(
            r#"SELECT count(*) FROM "{TABLE}""#
        )))
        .fetch_one(&self.pool)
        .await
        .unwrap()
    }

    /// Commit a snapshot the way an out-of-band maintenance tool does: a valid
    /// Iceberg commit that knows nothing about tiering, and therefore carries no
    /// watermark. A foreign metadata commit may omit the summary.
    async fn foreign_commit(&self) {
        use iceberg::transaction::{ApplyTransactionAction, Transaction};

        let table = self.cold.load(TABLE).await.expect("load");
        let txn = Transaction::new(&table);
        // Some property, deliberately not the watermark: a snapshot with neither
        // files nor properties is refused, and what makes this commit *foreign*
        // is that it says nothing about tiering.
        let action = txn
            .fast_append()
            .add_data_files(Vec::new())
            .set_snapshot_properties(std::collections::HashMap::from([(
                "engine".to_string(),
                "out-of-band-compaction".to_string(),
            )]));
        action
            .apply(txn)
            .expect("apply")
            .commit(self.catalog.as_ref())
            .await
            .expect("a foreign commit is a perfectly valid Iceberg commit");
    }

    fn archiver(&self) -> Archiver<PostgresHot, Arc<IcebergCold>> {
        Archiver::new(
            self.hot.clone(),
            Arc::clone(&self.cold),
            TableConfig::new(TABLE)
                .settlement_lag(SignedDuration::from_hours(24 * 7))
                .build()
                .unwrap(),
        )
    }
}

#[tokio::test]
async fn a_new_table_reports_an_empty_watermark() {
    // No snapshot means nothing archived, so every interval is still hot.
    let h = Harness::start().await;
    let wm = h.cold.watermark(TABLE).await.unwrap();
    assert_eq!(wm, TieringWatermark::empty());
}

#[tokio::test]
async fn a_fresh_table_reaches_its_first_real_window_in_one_commit() {
    // The first run of a real deployment. With no snapshot the watermark is the
    // Unix epoch, so stepping one day at a time would mean ~20 600 empty Iceberg
    // commits — days of catch-up and a snapshot list that never recovers —
    // before a single row is archived. The archiver crosses the empty stretch in
    // one commit instead, stopping exactly at the first partition that exists.
    //
    // Driven from an unseeded boundary, which is the only way this shows up.
    let h = Harness::start().await;
    h.hot
        .ensure_partitions(TABLE, D20, D22, SignedDuration::from_hours(24))
        .await
        .unwrap();
    h.insert_readings(D20, 96, 20_260_727_000_001).await;

    assert_eq!(
        h.cold.watermark(TABLE).await.unwrap(),
        TieringWatermark::empty()
    );

    let bootstrap = h.archiver().run_once(NOW).await.unwrap();
    assert_eq!(bootstrap.rows, 0, "the skipped stretch holds nothing");
    assert_eq!(
        bootstrap.watermark.get(),
        D20,
        "the boundary stops at the first partition that holds rows"
    );
    assert_eq!(
        h.cold.snapshots(TABLE).await.unwrap().len(),
        1,
        "one snapshot, not one per day since 1970"
    );

    // And the very next run archives that partition normally.
    let archived = h.archiver().run_once(NOW).await.unwrap();
    assert_eq!(archived.rows, 96);
    assert_eq!(archived.watermark.get(), D21);
    assert_eq!(h.hot_rows().await, 0);
}

#[tokio::test]
async fn archives_a_window_end_to_end() {
    let h = Harness::start().await;
    h.hot
        .ensure_partitions(TABLE, D20, D22, SignedDuration::from_hours(24))
        .await
        .unwrap();
    h.insert_readings(D20, 96, 20_260_727_000_001).await;
    assert_eq!(h.hot_rows().await, 96);

    // Start from D20 so the first window is exactly that partition.
    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20 - SignedDuration::from_hours(24), D20).unwrap(),
            SignedDuration::from_hours(24),
            D20,
        )
        .await
        .unwrap();

    let outcome = h.archiver().run_once(NOW).await.unwrap();

    assert!(outcome.archived_anything());
    assert_eq!(outcome.rows, 96);
    assert_eq!(outcome.watermark.get(), D21);
    assert_eq!(h.hot_rows().await, 0, "hot tier must be purged");
}

#[tokio::test]
async fn the_watermark_survives_being_read_back_from_the_snapshot() {
    // The property that makes recovery trivial: the watermark is durable in the
    // same commit as the data, so a fresh reader finds it without any external
    // checkpoint store.
    let h = Harness::start().await;

    let window = ArchivalWindow::new(D20, D21).unwrap();
    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            window,
            SignedDuration::from_hours(24),
            NOW,
        )
        .await
        .unwrap();

    let read_back = h.cold.watermark(TABLE).await.unwrap();
    assert_eq!(read_back.get(), D21);
    assert_eq!(read_back, window.resulting_watermark());
}

#[tokio::test]
async fn the_watermark_advances_monotonically_across_commits() {
    let h = Harness::start().await;

    for (from, to) in [(D20, D21), (D21, D22)] {
        let w = ArchivalWindow::new(from, to).unwrap();
        h.cold
            .append_and_commit(
                TABLE,
                stream_of(Vec::new()),
                WriteHints::default(),
                w,
                SignedDuration::from_hours(24),
                NOW,
            )
            .await
            .unwrap();
        assert_eq!(h.cold.watermark(TABLE).await.unwrap().get(), to);
    }
}

#[tokio::test]
async fn a_correction_append_does_not_move_the_watermark() {
    // Corrections for already-archived intervals go straight to the cold tier,
    // but the tier boundary itself is unchanged.
    let h = Harness::start().await;
    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20, D21).unwrap(),
            SignedDuration::from_hours(24),
            D21,
        )
        .await
        .unwrap();
    let before = h.cold.watermark(TABLE).await.unwrap();

    h.cold
        .append_only(TABLE, stream_of(Vec::new()), WriteHints::default())
        .await
        .unwrap();

    assert_eq!(h.cold.watermark(TABLE).await.unwrap(), before);
}

#[tokio::test]
async fn catch_up_drains_a_backlog_and_then_stops() {
    let h = Harness::start().await;
    h.hot
        .ensure_partitions(TABLE, D20, D22, SignedDuration::from_hours(24))
        .await
        .unwrap();
    h.insert_readings(D20, 10, 20_260_727_000_001).await;
    h.insert_readings(D21, 20, 20_260_727_000_001).await;

    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20 - SignedDuration::from_hours(24), D20).unwrap(),
            SignedDuration::from_hours(24),
            D20,
        )
        .await
        .unwrap();

    let archiver = h.archiver();
    let outcomes = archiver.catch_up(NOW, 20).await.unwrap();
    let moved: u64 = outcomes.iter().map(|o| o.rows).sum();

    assert_eq!(moved, 30);
    assert_eq!(h.hot_rows().await, 0);

    // A second pass must find nothing left to do.
    let again = archiver.catch_up(NOW, 20).await.unwrap();
    assert!(again.iter().all(|o| !o.archived_anything()));
}

#[tokio::test]
async fn the_invariant_holds_after_archival() {
    let h = Harness::start().await;
    h.hot
        .ensure_partitions(TABLE, D20, D22, SignedDuration::from_hours(24))
        .await
        .unwrap();
    h.insert_readings(D20, 8, 20_260_727_000_001).await;
    h.insert_readings(D21, 8, 20_260_727_000_001).await;

    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20 - SignedDuration::from_hours(24), D20).unwrap(),
            SignedDuration::from_hours(24),
            D20,
        )
        .await
        .unwrap();

    let archiver = h.archiver();
    archiver.catch_up(NOW, 20).await.unwrap();
    archiver
        .verify_invariant()
        .await
        .expect("no row may sit in the wrong tier");
}

#[tokio::test]
async fn an_orphan_from_an_interrupted_run_is_reclaimed() {
    // Simulate a crash between the cold commit and the partition drop: detach
    // the partition and commit the window, then leave it.
    let h = Harness::start().await;
    h.hot
        .ensure_partitions(TABLE, D20, D21, SignedDuration::from_hours(24))
        .await
        .unwrap();
    h.insert_readings(D20, 4, 20_260_727_000_001).await;

    let partition = PartitionId::new(TABLE, D20);
    h.hot.detach_partition(&partition).await.unwrap();
    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20, D21).unwrap(),
            SignedDuration::from_hours(24),
            D21,
        )
        .await
        .unwrap();

    assert_eq!(h.hot.orphaned_partitions(TABLE).await.unwrap().len(), 1);

    // The data is durable in the cold tier, so the next run may reclaim it.
    let outcome = h.archiver().run_once(NOW).await.unwrap();

    assert_eq!(outcome.partitions_reclaimed, 1);
    assert!(h.hot.orphaned_partitions(TABLE).await.unwrap().is_empty());
}

#[tokio::test]
async fn the_table_states_its_maintenance_contract_in_icebergs_own_names() {
    // Every rule in the maintenance contract that a scheduled tool can break is
    // one it will break, because the tool runs at *its* defaults and a runbook is
    // not in the loop. These are the same rules written where the tool reads
    // them — and on S3 Tables or Lakekeeper, where the catalogue maintains the
    // table unasked, they are the only place a rule can be stated at all.
    let h = Harness::start().await;
    let properties = h
        .cold
        .load(TABLE)
        .await
        .expect("load")
        .metadata()
        .properties()
        .clone();

    // Retention is a compliance decision, so a tool must not apply its own
    // five-day `max-snapshot-age-ms` on top of it.
    assert_eq!(
        properties.get("history.expire.max-snapshot-age-ms"),
        Some(&(3_653i64 * 24 * 60 * 60 * 1_000).to_string()),
        "the table has to carry MeterStore's retention, not leave the tool its default"
    );
    assert_eq!(
        properties.get("history.expire.min-snapshots-to-keep"),
        Some(&"20".to_string())
    );

    // Metadata files accumulate forever at Iceberg's default, which is the one
    // piece of upkeep this crate genuinely cannot do itself.
    assert_eq!(
        properties.get("write.metadata.delete-after-commit.enabled"),
        Some(&"true".to_string())
    );
    assert_eq!(
        properties.get("write.metadata.previous-versions-max"),
        Some(&"100".to_string())
    );

    // And the one the crate refuses to guess. Unset here because this harness
    // declares no size, which is the honest state and not a safe one.
    assert_eq!(
        properties.get("write.target-file-size-bytes"),
        None,
        "a target the deployment did not measure would be a guess, and a guess \
         that is too low makes every ordinary file a rewrite candidate"
    );

    // The one that is not a preference: it lets this crate's watermark-preserving
    // retry run instead of the library's fixed-summary one.
    assert_eq!(
        properties.get("commit.retry.num-retries"),
        Some(&"0".to_string())
    );
}

#[tokio::test]
async fn a_declared_file_size_reaches_the_table_and_a_changed_one_restates_it() {
    // The property is what makes rule 3 self-enforcing, so it has to arrive on
    // the table — and it has to arrive on a table that already exists, because
    // a deployment measures the figure *after* it has archived a window.
    let h = Harness::start().await;
    h.cold
        .create_table_for(
            &TableConfig::new(TABLE)
                .declared_file_size(41_943_040)
                .build()
                .unwrap(),
        )
        .await
        .expect("restate");
    assert_eq!(
        h.cold
            .load(TABLE)
            .await
            .expect("load")
            .metadata()
            .properties()
            .get("write.target-file-size-bytes"),
        Some(&"41943040".to_string()),
        "a size declared after the table exists must still reach it"
    );

    // And a deployment that re-measures gets the new figure rather than the
    // first one it ever declared.
    h.cold
        .create_table_for(
            &TableConfig::new(TABLE)
                .declared_file_size(83_886_080)
                .build()
                .unwrap(),
        )
        .await
        .expect("restate again");
    assert_eq!(
        h.cold
            .load(TABLE)
            .await
            .expect("load")
            .metadata()
            .properties()
            .get("write.target-file-size-bytes"),
        Some(&"83886080".to_string())
    );
}

#[tokio::test]
async fn an_archival_commit_reports_the_size_it_actually_wrote() {
    // The figure `declared_file_size` has to be set from, which no setting
    // decides: the window and the portfolio do. The crate refuses to guess it,
    // so the least it can do is measure it on the one occasion it is measurable.
    let h = Harness::start().await;
    h.hot
        .ensure_partitions(TABLE, D20, D21, SignedDuration::from_hours(24))
        .await
        .unwrap();
    h.insert_readings(D20, 96, 20_260_727_000_001).await;

    let outcomes = h.archiver().catch_up(NOW, 32).await.expect("archive");
    let committed = outcomes
        .iter()
        .find(|o| o.rows > 0)
        .expect("one window held rows");
    let added = committed
        .added
        .expect("a commit that wrote rows added files");
    assert!(added.files >= 1);
    assert!(
        added.bytes > 0 && added.mean_file_bytes() > 0,
        "a Parquet file with 96 rows in it is not zero bytes: {added:?}"
    );
}

#[tokio::test]
async fn parquet_files_are_actually_written_to_the_warehouse() {
    let h = Harness::start().await;
    h.hot
        .ensure_partitions(TABLE, D20, D21, SignedDuration::from_hours(24))
        .await
        .unwrap();
    h.insert_readings(D20, 96, 20_260_727_000_001).await;

    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20 - SignedDuration::from_hours(24), D20).unwrap(),
            SignedDuration::from_hours(24),
            D20,
        )
        .await
        .unwrap();
    h.archiver().run_once(NOW).await.unwrap();

    let mut parquet_files = 0;
    for entry in walkdir(h._warehouse.path()) {
        if entry.extension().is_some_and(|e| e == "parquet") {
            parquet_files += 1;
        }
    }
    assert!(
        parquet_files > 0,
        "archival must produce Parquet data files"
    );
}

/// Minimal recursive directory walk, to avoid another dependency.
fn walkdir(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                out.push(path);
            }
        }
    }
    out
}

#[tokio::test]
async fn snapshot_expiry_bounds_metadata_growth() {
    // Every commit adds a snapshot and archival commits once per window, so a
    // table left alone accumulates them until planning time grows with the list.
    let h = Harness::start().await;

    for (from, to) in [(D20, D21), (D21, D22)] {
        h.cold
            .append_and_commit(
                TABLE,
                stream_of(Vec::new()),
                WriteHints::default(),
                ArchivalWindow::new(from, to).unwrap(),
                SignedDuration::from_hours(24),
                to,
            )
            .await
            .unwrap();
    }

    // Far in the future, so every snapshot is past the retention window — but
    // the floor still protects the most recent ones.
    let expired = h
        .cold
        .expire_snapshots(
            TABLE,
            SignedDuration::from_hours(24),
            1,
            ts("2030-01-01T00:00Z"),
        )
        .await
        .unwrap();

    assert!(expired > 0, "old snapshots must be removable");
    // Whatever was expired, the table is still readable at its current state.
    assert_eq!(h.cold.watermark(TABLE).await.unwrap().get(), D22);
}

#[tokio::test]
async fn expiry_removes_exactly_what_meterstore_selected() {
    // `iceberg`'s expire action runs its **age** path whether or not ids are
    // named: with no cutoff set it falls back to the table's
    // `history.expire.max-snapshot-age-ms`, default five days. So a call that
    // names ids also expires everything older than that — straight through
    // `min_snapshots_to_keep`, through the ten-year `snapshot_retention` this
    // crate is configured with, and through the watermark-chain protection
    // computed here, none of which the library knows about.
    //
    // The property is set explicitly to make that deterministic without waiting
    // five days, and it is a second hazard in its own right: `history.expire.*`
    // is a *table* property, so an external maintenance tool could set one and silently decide the deployment's retention.
    let h = Harness::start().await;

    for (from, to) in [(D20, D21), (D21, D22), (D22, D23), (D23, D24)] {
        h.cold
            .append_and_commit(
                TABLE,
                stream_of(Vec::new()),
                WriteHints::default(),
                ArchivalWindow::new(from, to).unwrap(),
                SignedDuration::from_hours(24),
                to,
            )
            .await
            .unwrap();
    }
    // Leaves the current snapshot carrying no watermark, so expiry re-stamps
    // first — the ordinary state after out-of-band maintenance.
    h.foreign_commit().await;

    {
        use iceberg::transaction::{ApplyTransactionAction, Transaction};
        let table = h.cold.load(TABLE).await.expect("load");
        let txn = Transaction::new(&table);
        let action = txn
            .update_table_properties()
            .set(
                "history.expire.max-snapshot-age-ms".to_string(),
                "1".to_string(),
            )
            .set(
                "history.expire.min-snapshots-to-keep".to_string(),
                "1".to_string(),
            );
        action
            .apply(txn)
            .expect("apply")
            .commit(h.catalog.as_ref())
            .await
            .expect("the property an out-of-band tool would set");
    }

    // Everything is past the retention window, so the floor is the only thing
    // deciding what survives — and it is meterstore's floor, not the library's.
    const KEEP: usize = 3;
    h.cold
        .expire_snapshots(TABLE, SignedDuration::ZERO, KEEP, ts("2030-01-01T00:00Z"))
        .await
        .unwrap();

    let left = h.cold.snapshots(TABLE).await.unwrap().len();
    assert_eq!(
        left, KEEP,
        "min_snapshots_to_keep is a compliance floor: the library's own age path \
         must not expire past it"
    );
    assert_eq!(h.cold.watermark(TABLE).await.unwrap().get(), D24);
}

/// Name a snapshot the way Spark's `CREATE TAG` does: a new metadata file, and
/// the catalogue pointed at it. `iceberg` 0.11 has no public action for it.
async fn tag_snapshot(h: &Harness, tag: &str, snapshot: i64) {
    let table = h.cold.load(TABLE).await.expect("load");
    let mut metadata = serde_json::to_value(table.metadata()).expect("metadata");
    metadata["refs"][tag] = serde_json::json!({"snapshot-id": snapshot, "type": "tag"});

    let current = table.metadata_location().expect("location").to_string();
    let (directory, _) = current.rsplit_once('/').expect("a metadata directory");
    let tagged = format!("{directory}/00099-00000000-0000-4000-8000-000000000099.metadata.json");
    table
        .file_io()
        .new_output(&tagged)
        .expect("output")
        .write(metadata.to_string().into())
        .await
        .expect("write metadata");
    let moved = sqlx::query(
        "UPDATE iceberg_tables SET metadata_location = $1 WHERE metadata_location = $2",
    )
    .bind(&tagged)
    .bind(&current)
    .execute(&h.pool)
    .await
    .expect("move the catalogue pointer");
    assert_eq!(moved.rows_affected(), 1);
}

#[tokio::test]
async fn a_tagged_snapshot_outlives_expiry_and_never_answers_for_a_later_instant() {
    // A tag names a settlement somebody means to keep. The catalogue refuses to
    // expire it, so selecting it would fail every expiry of the table; keeping it
    // leaves a gap behind it, and an as-of read inside that gap has no answer.
    let h = Harness::start().await;
    for (from, to) in [(D20, D21), (D21, D22), (D22, D23), (D23, D24)] {
        h.cold
            .append_and_commit(
                TABLE,
                stream_of(Vec::new()),
                WriteHints::default(),
                ArchivalWindow::new(from, to).unwrap(),
                SignedDuration::from_hours(24),
                to,
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let loaded = h.cold.load(TABLE).await.expect("load");
    let mut taken: Vec<_> = loaded
        .metadata()
        .snapshots()
        .map(|s| (s.timestamp_ms(), s.snapshot_id()))
        .collect();
    taken.sort_unstable();
    let [(_, first), (second_ms, _), ..] = taken[..] else {
        panic!("four commits leave at least two snapshots: {taken:?}");
    };
    let within_the_gap =
        SnapshotSelector::Timestamp(Timestamp::from_millisecond(second_ms).unwrap());
    h.cold
        .snapshot_provider(TABLE, within_the_gap)
        .await
        .expect("the instant is answerable while its snapshot exists");

    tag_snapshot(&h, "settlement-2026-01", first).await;
    let expired = h
        .cold
        .expire_snapshots(TABLE, SignedDuration::ZERO, 1, ts("2030-01-01T00:00Z"))
        .await
        .expect("one tag must not stop the table's expiry");
    assert_eq!(
        expired,
        taken.len() - 2,
        "all but the tagged and the current"
    );

    h.cold
        .snapshot_provider(TABLE, SnapshotSelector::Id(first))
        .await
        .expect("the tagged settlement stays reproducible by id");
    let err = h
        .cold
        .snapshot_provider(TABLE, within_the_gap)
        .await
        .expect_err("the state current at that instant is gone");
    assert!(err.to_string().contains("unbroken history"), "{err}");
}

#[tokio::test]
async fn expiry_never_removes_the_current_snapshot() {
    // Reproducibility is the cold tier's job; expiring everything would leave a
    // table that cannot answer a query at all.
    let h = Harness::start().await;
    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20, D21).unwrap(),
            SignedDuration::from_hours(24),
            D21,
        )
        .await
        .unwrap();

    h.cold
        .expire_snapshots(TABLE, SignedDuration::ZERO, 1, ts("2030-01-01T00:00Z"))
        .await
        .unwrap();

    assert_eq!(
        h.cold.watermark(TABLE).await.unwrap().get(),
        D21,
        "the watermark lives in the current snapshot and must survive"
    );
}

#[tokio::test]
async fn expiry_cannot_strand_the_boundary_behind_a_foreign_commit() {
    // The hazard this design creates for itself. Compaction and orphan cleanup
    // are blocked upstream, and the documented workaround is to run them out of
    // band with Spark or PyIceberg. Such a commit is a perfectly valid Iceberg
    // snapshot that carries no watermark, so the boundary lookup walks back the
    // parent chain to find one.
    //
    // Which works — until expiry removes the ancestor it was walking back to.
    // Then no snapshot in the history carries a watermark, the lookup fails, and
    // the table cannot answer *any* query. A maintenance job following the
    // documentation would have bricked the table.
    let h = Harness::start().await;
    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20, D21).unwrap(),
            SignedDuration::from_hours(24),
            D21,
        )
        .await
        .unwrap();

    // Two foreign commits, so the watermark-carrying snapshot is neither current
    // nor within a `retain_last` of 1.
    h.foreign_commit().await;
    h.foreign_commit().await;

    h.cold
        .expire_snapshots(TABLE, SignedDuration::ZERO, 1, ts("2030-01-01T00:00Z"))
        .await
        .unwrap();

    assert_eq!(
        h.cold.watermark(TABLE).await.unwrap().get(),
        D21,
        "expiry must not remove the last snapshot that carries the boundary"
    );
}

#[tokio::test]
async fn the_boundary_can_be_restamped_onto_a_foreign_snapshot() {
    // The durable fix rather than the guard. After out-of-band maintenance the
    // current snapshot carries no watermark, so every reader pays a walk back
    // through the parent chain and expiry has to keep an ancestor alive
    // indefinitely. Re-stamping moves the boundary onto the current snapshot,
    // which is where every other MeterStore commit puts it.
    let h = Harness::start().await;
    h.cold
        .append_and_commit(
            TABLE,
            stream_of(Vec::new()),
            WriteHints::default(),
            ArchivalWindow::new(D20, D21).unwrap(),
            SignedDuration::from_hours(24),
            D21,
        )
        .await
        .unwrap();
    h.foreign_commit().await;

    let snapshots = h.cold.snapshots(TABLE).await.unwrap();
    assert!(
        snapshots[0].watermark.is_none(),
        "the fixture must actually leave a foreign snapshot current"
    );

    let restamped = h.cold.reassert_watermark(TABLE).await.unwrap();
    assert!(restamped.is_some(), "a foreign current snapshot needs one");

    let snapshots = h.cold.snapshots(TABLE).await.unwrap();
    assert_eq!(
        snapshots[0].watermark.map(|w| w.get()),
        Some(D21),
        "the boundary is now on the current snapshot, unchanged in value"
    );

    // Idempotent: nothing to do when the current snapshot already carries it.
    assert!(h.cold.reassert_watermark(TABLE).await.unwrap().is_none());
}

#[tokio::test]
async fn empty_publication_excludes_late_partition_creators() {
    let h = Harness::start().await;
    let day = SignedDuration::from_hours(24);
    h.hot.ensure_partitions(TABLE, D23, D24, day).await.unwrap();
    // Allow catalogue reads, then pause publication at the metadata update.
    let mut blocker = h.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE iceberg_tables IN SHARE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let archiver = h.archiver();
    let run = tokio::spawn(async move { archiver.run_once(NOW).await });
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let waiting = "SELECT EXISTS (SELECT FROM pg_locks
             WHERE relation = 'iceberg_tables'::regclass
             AND database = (SELECT oid FROM pg_database WHERE datname=current_database())
             AND NOT granted)";
        while !sqlx::query_scalar::<_, bool>(waiting)
            .fetch_one(&h.pool)
            .await
            .unwrap()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("publication reached the barrier");
    // Drop only the lease connection in this isolated test database.
    // The pending metadata update is on a different connection.
    let terminated: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(pid,5000) FROM pg_locks WHERE locktype='advisory'
         AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database())",
    )
    .fetch_all(&h.pool)
    .await
    .unwrap();
    assert_eq!(terminated, vec![true]);
    let late = h.hot.ensure_partitions(TABLE, D21, D22, day).await;
    if late.is_ok() {
        h.insert_readings(D21, 1, 20_260_727_000_001).await;
    }
    blocker.commit().await.unwrap();
    run.await.unwrap().unwrap();
    let wm = h.cold.watermark(TABLE).await.unwrap();
    assert_eq!(wm.get(), D23);
    assert_eq!(h.hot.invariant_violations(TABLE, wm).await.unwrap(), 0);
    assert!(matches!(late, Err(meterstore::Error::BoundaryMoved { .. })));
    assert!(h.hot.ensure_partitions(TABLE, D20, D21, day).await.is_err());
    assert!(
        h.hot
            .ensure_partitions(TABLE, D23, D24, day)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(h.hot.reclaimed_below(TABLE).await.unwrap(), None);
}

#[tokio::test]
async fn empty_reservation_survives_failed_publication_and_cached_writer() {
    use meterstore::testkit::{MeteringWorkload, TestHarness};
    let h = TestHarness::start().await.unwrap();
    let db = PgPool::connect(h.url()).await.unwrap();
    h.seed_watermark(D20).await.unwrap();
    let store = h.store().await.unwrap();
    let cached = store.hot_writer().await.unwrap();
    let batch = MeteringWorkload::new(D20)
        .malo_ids(1)
        .days(1)
        .generate()
        .unwrap();
    // Exactly one empty step. Reject publication after the reservation commits.
    sqlx::query("ALTER TABLE iceberg_tables ADD CONSTRAINT refuse_commit CHECK (false) NOT VALID")
        .execute(&db)
        .await
        .unwrap();
    assert!(store.admin().archive(D22, 1).await.is_err());
    assert_eq!(store.watermark().await.unwrap().get(), D20);
    assert!(matches!(
        cached.append(&batch).await,
        Err(meterstore::Error::BoundaryMoved { .. })
    ));
    assert_eq!(h.hot().reclaimed_below(TABLE).await.unwrap(), None);
    sqlx::query("ALTER TABLE iceberg_tables DROP CONSTRAINT refuse_commit")
        .execute(&db)
        .await
        .unwrap();
    // A replacement archiver reads the actual catalogue before continuing.
    let restarted = h.store().await.unwrap();
    restarted.admin().archive(D22, 1).await.unwrap();
    assert!(matches!(
        cached.append(&batch).await,
        Err(meterstore::Error::BoundaryMoved { .. })
    ));
    assert_eq!(cached.watermark().get(), D21);
    restarted.append(&batch).await.unwrap();
    restarted.admin().verify_invariant().await.unwrap();
    let result = h
        .store()
        .await
        .unwrap()
        .query("SELECT * FROM readings_versions")
        .await
        .unwrap();
    assert_eq!(
        result.batches().iter().map(|b| b.num_rows()).sum::<usize>(),
        96
    );
}

#[tokio::test]
async fn a_partition_inside_a_candidate_gap_invalidates_the_whole_reservation() {
    let h = Harness::start().await;
    let day = SignedDuration::from_hours(24);
    let window = ArchivalWindow::new(D20, D23).unwrap();
    h.hot.ensure_partitions(TABLE, D21, D22, day).await.unwrap();
    h.insert_readings(D21, 1, 20_260_727_000_001).await;
    assert!(matches!(
        h.hot.reserve_empty(TABLE, window).await,
        Err(meterstore::Error::BoundaryMoved { .. })
    ));
    h.hot
        .ensure_partitions(TABLE, D20, D21, day)
        .await
        .expect("failed reservation rolls back");
    assert_eq!(h.hot_rows().await, 1);
}
