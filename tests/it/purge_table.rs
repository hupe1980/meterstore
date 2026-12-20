//! Decommissioning a table, which is the only way this crate deletes readings.
//!
//! Everything else is append-only: a correction is a new version, erasure
//! destroys a mapping rather than rows, and a hot partition drop reclaims space
//! for rows already durable in Iceberg. That asymmetry is what makes a settlement
//! reproducible, and it is also why "delete this data" has exactly one answer and
//! that answer is whole-table.
//!
//! The claim under test is the strong one: **the files are gone**. Dropping the
//! Iceberg catalog entry alone would leave every Parquet file in object storage
//! while reporting success, which is the failure mode that looks like a feature.

#![cfg(feature = "testkit")]

use jiff::SignedDuration;
use jiff::Timestamp;
use meterstore::HotStore;
use meterstore::config::TableConfig;
use meterstore::testkit::{MeteringWorkload, TestHarness};

const START: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z

/// A store with data in both tiers.
async fn populated() -> (TestHarness, meterstore::MeterStore) {
    let harness = TestHarness::start().await.expect("harness");
    harness
        .ensure_partitions(START, START + SignedDuration::from_hours(24 * 4))
        .await
        .expect("partitions");
    harness.seed_watermark(START).await.expect("watermark");
    let store = harness.store().await.expect("store");

    let workload = MeteringWorkload::new(START)
        .seed(0x9E12)
        .malo_ids(3)
        .days(3);
    harness
        .ingest(&store, &workload.generate().expect("workload"))
        .await
        .expect("ingest");
    // Archive part of it, so both tiers genuinely hold rows.
    store
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 2), 1)
        .await
        .expect("archive");

    (harness, store)
}

#[tokio::test]
async fn a_purge_removes_the_data_files_not_only_the_catalog_entry() {
    // The assertion that separates a real purge from a bookkeeping one. Checked
    // by walking the warehouse rather than by asking Iceberg, because asking
    // Iceberg whether Iceberg forgot the table proves nothing about the bytes.
    let (harness, store) = populated().await;

    let before = harness.parquet_files();
    assert!(
        !before.is_empty(),
        "the fixture must have archived something, or there is nothing to purge"
    );

    store
        .admin()
        .purge_table(TestHarness::TABLE)
        .await
        .expect("purge");

    let after = harness.parquet_files();
    assert!(
        after.is_empty(),
        "every data file must be gone from object storage, not merely unreferenced: {after:#?}"
    );
}

#[tokio::test]
async fn a_purge_removes_the_hot_table_and_every_partition() {
    let (harness, store) = populated().await;

    let partitions_before: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_class WHERE relname LIKE 'readings_versions%'")
            .fetch_one(&crate::fixture_pool(harness.url()))
            .await
            .expect("count relations");
    assert!(partitions_before > 1, "parent plus at least one partition");

    store
        .admin()
        .purge_table(TestHarness::TABLE)
        .await
        .expect("purge");

    let partitions_after: i64 =
        sqlx::query_scalar("SELECT count(*) FROM pg_class WHERE relname LIKE 'readings_versions%'")
            .fetch_one(&crate::fixture_pool(harness.url()))
            .await
            .expect("count relations");
    assert_eq!(
        partitions_after, 0,
        "the parent and every partition must be gone"
    );
}

#[tokio::test]
async fn a_detached_orphan_does_not_survive_the_purge() {
    // A partition detached by an interrupted archival run is no longer a
    // dependent relation, so `DROP TABLE ... CASCADE` does not reach it. Left
    // behind it would hold rows from a table that no longer exists — invisible
    // to every query, and to the orphan check, which needs the parent to find it.
    let (harness, store) = populated().await;

    let partition = meterstore::tiering::store::PartitionId::new(
        TestHarness::TABLE,
        START + SignedDuration::from_hours(24 * 2),
    );
    harness
        .hot()
        .detach_partition(&partition)
        .await
        .expect("simulate an interrupted run");

    let name = partition.relation_name();
    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1)")
            .bind(&name)
            .fetch_one(&crate::fixture_pool(harness.url()))
            .await
            .expect("lookup");
    assert!(exists, "the detached partition must exist before the purge");

    store
        .admin()
        .purge_table(TestHarness::TABLE)
        .await
        .expect("purge");

    let survives: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_class WHERE relname = $1)")
            .bind(&name)
            .fetch_one(&crate::fixture_pool(harness.url()))
            .await
            .expect("lookup");
    assert!(!survives, "a detached orphan must not outlive its table");
}

#[tokio::test]
async fn the_table_name_must_be_repeated() {
    // A handle carries no visual indication of which table it points at, and a
    // purge has no recovery path. The name is stated by the caller and checked
    // by the store rather than trusted.
    let (_h, store) = populated().await;

    let err = store
        .admin()
        .purge_table("some_other_table")
        .await
        .expect_err("a mismatched confirmation must be refused");

    let msg = err.to_string();
    assert!(msg.contains(TestHarness::TABLE), "{msg}");
    assert!(msg.contains("some_other_table"), "{msg}");
    assert!(
        msg.contains("no recovery path"),
        "the message must say why the name is repeated: {msg}"
    );

    // And nothing was destroyed by the refusal.
    assert!(!_h.parquet_files().is_empty());
}

#[tokio::test]
async fn purging_one_table_leaves_another_intact() {
    // The decommissioning case: a table per tenant means one tenant
    // leaving must not touch the others. They share a catalog, a warehouse root
    // and a PostgreSQL database, so this is not self-evident.
    let harness = TestHarness::start().await.expect("harness");

    let keep = TableConfig::new("keep_versions")
        .settlement_lag(SignedDuration::from_hours(24))
        .build()
        .expect("config");
    let leaving = TableConfig::new("leaving_versions")
        .settlement_lag(SignedDuration::from_hours(24))
        .build()
        .expect("config");

    let catalog = meterstore::MeterCatalog::builder()
        .table(harness.builder_for(keep).await.expect("keep"))
        .table(harness.builder_for(leaving).await.expect("leaving"))
        .build()
        .await
        .expect("catalog");
    catalog.create_tables().await.expect("create");

    for store in catalog.tables() {
        store
            .admin()
            .hot_store()
            .ensure_partitions(
                store.config().name(),
                START,
                START + SignedDuration::from_hours(24 * 3),
                SignedDuration::from_hours(24),
            )
            .await
            .expect("partitions");
        harness
            .seed_watermark_for(store.config().name(), START, SignedDuration::from_hours(24))
            .await
            .expect("watermark");
        store
            .append(
                &MeteringWorkload::new(START)
                    .seed(0x11)
                    .malo_ids(1)
                    .days(1)
                    .generate()
                    .expect("workload"),
            )
            .await
            .expect("append");
    }

    catalog
        .table("leaving_versions")
        .expect("leaving")
        .admin()
        .purge_table("leaving_versions")
        .await
        .expect("purge");

    // The surviving table still answers, which is the whole point.
    let kept = catalog
        .table("keep_versions")
        .expect("keep")
        .query("SELECT COUNT(*) FROM keep")
        .await
        .expect("the surviving table must still be queryable");

    use meterstore::arrow::array::AsArray;
    let n = kept.batches()[0]
        .column(0)
        .as_primitive::<meterstore::arrow::datatypes::Int64Type>()
        .value(0);
    assert!(n > 0, "the table that stayed must still hold its readings");
}

#[tokio::test]
async fn a_purged_table_leaves_no_reclaimed_mark_for_its_successor() {
    let (harness, store) = populated().await;
    // The mark a later reclamation would have written, set directly so the test
    // does not wait out the reader grace.
    sqlx::query(
        r#"INSERT INTO meterstore_reclaimed ("table", reclaimed_below) VALUES ($1, $2)
           ON CONFLICT ("table") DO UPDATE SET reclaimed_below = EXCLUDED.reclaimed_below"#,
    )
    .bind(TestHarness::TABLE)
    .bind(crate::Pg(START + SignedDuration::from_hours(24 * 2)))
    .execute(&crate::fixture_pool(harness.url()))
    .await
    .expect("mark");

    store
        .admin()
        .purge_table(TestHarness::TABLE)
        .await
        .expect("purge");

    let marks: i64 =
        sqlx::query_scalar(r#"SELECT count(*) FROM meterstore_reclaimed WHERE "table" = $1"#)
            .bind(TestHarness::TABLE)
            .fetch_one(&crate::fixture_pool(harness.url()))
            .await
            .expect("count marks");
    assert_eq!(marks, 0, "the purged table's reclaimed mark survived it");

    // And a table recreated under the same name answers a query reaching below
    // where the old mark stood.
    let fresh = harness.store().await.expect("store");
    fresh.admin().create_tables().await.expect("recreate");
    harness
        .ensure_partitions(START, START + SignedDuration::from_hours(24 * 4))
        .await
        .expect("partitions");
    harness.seed_watermark(START).await.expect("watermark");
    fresh
        .query(&format!("SELECT COUNT(*) FROM {}", fresh.resolved_table()))
        .await
        .expect("a recreated table is queryable");
}

#[tokio::test]
async fn a_write_into_a_window_being_archived_is_a_retryable_boundary_move() {
    // Archival has detached the window but not yet committed it, so the
    // boundary still routes the write to the hot tier and PostgreSQL finds no
    // partition for it. Nothing was written; the delivery is valid and succeeds
    // once the boundary is published, so the caller must be told to retry —
    // not that the delivery was refused.
    let (harness, store) = populated().await;
    let window = START + SignedDuration::from_hours(24 * 3);
    let partition = meterstore::tiering::store::PartitionId::new(TestHarness::TABLE, window);
    harness
        .hot()
        .detach_partition(&partition)
        .await
        .expect("detach");

    let late = MeteringWorkload::new(window)
        .seed(0x27)
        .malo_ids(1)
        .days(1)
        .generate()
        .expect("workload");
    let err = harness
        .ingest(&store, &late)
        .await
        .expect_err("the window's partition is detached");
    assert!(
        matches!(err, meterstore::Error::BoundaryMoved { .. }) && err.is_retryable(),
        "a write losing the race to archival must be a retryable boundary move, got {err:?}"
    );
}

#[tokio::test]
async fn a_write_that_loses_the_race_to_archival_lands_in_the_cold_tier_once() {
    // The window above the boundary is detached for archival while a correction
    // for it is in flight. The write finds no partition, and the archival run
    // commits the window under it: `append` backs off, is routed by the new
    // boundary to the cold tier, and lands there once.
    let (harness, store) = populated().await;
    let window = store.watermark().await.expect("watermark").get();
    harness
        .hot()
        .detach_partition(&meterstore::tiering::store::PartitionId::new(
            TestHarness::TABLE,
            window,
        ))
        .await
        .expect("detach, as archival does first");

    let archiving = {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .admin()
                .archive(window + SignedDuration::from_hours(24 * 2), 1)
                .await
        })
    };

    let correction = MeteringWorkload::new(window)
        .seed(0x9E12)
        .malo_ids(1)
        .days(1)
        .version(20_260_726_000_009)
        .generate()
        .expect("workload");
    // `append` waits out the commit for a bounded five rounds (≈1.5 s) and
    // routes again against the boundary it publishes. An archival run that
    // outlasts them — a loaded machine, a slow object store — leaves the
    // documented contract instead: a retryable `BoundaryMoved` with nothing
    // written, which the caller's one retry turns into the same cold landing.
    // Either path must end with the correction stored exactly once.
    let first = store.append(&correction).await;
    archiving.await.expect("join").expect("archive");
    let outcome = match first {
        Ok(outcome) => outcome,
        Err(e @ meterstore::Error::BoundaryMoved { .. }) => {
            assert!(e.is_retryable(), "{e:?}");
            store
                .append(&correction)
                .await
                .expect("the retry after the commit lands in the cold tier")
        }
        Err(e) => panic!("a valid correction fails only as a retryable boundary move: {e:?}"),
    };

    assert_eq!(
        store.watermark().await.unwrap().get(),
        window + SignedDuration::from_hours(24),
        "the window was archived"
    );
    assert_eq!(
        outcome.cold_rows, 96,
        "routed to the cold tier: {outcome:?}"
    );
    assert_eq!(outcome.hot_rows, 0, "{outcome:?}");

    let stored = store
        .query("SELECT COUNT(*) FROM readings_versions WHERE version = 20260726000009")
        .await
        .expect("count the correction");
    use meterstore::arrow::array::AsArray;
    let n = stored.batches()[0]
        .column(0)
        .as_primitive::<meterstore::arrow::datatypes::Int64Type>()
        .value(0);
    assert_eq!(n, 96, "the correction is stored once, in one tier");
}

#[tokio::test]
async fn a_purge_interrupted_or_repeated_finishes_the_job() {
    // A purge is a sequence of drops across two systems, and the process can
    // die between them. Run again, it must finish what is left rather than
    // fail on what is already gone.
    let (harness, store) = populated().await;
    // Interrupted after the cold half: the cold table and its files are gone,
    // the hot table and its bookkeeping are not.
    sqlx::query(
        r#"INSERT INTO meterstore_reclaimed ("table", reclaimed_below) VALUES ($1, $2)
           ON CONFLICT ("table") DO UPDATE SET reclaimed_below = EXCLUDED.reclaimed_below"#,
    )
    .bind(TestHarness::TABLE)
    .bind(crate::Pg(START + SignedDuration::from_hours(24)))
    .execute(&crate::fixture_pool(harness.url()))
    .await
    .expect("mark");
    store
        .admin()
        .cold_store()
        .purge_table(TestHarness::TABLE)
        .await
        .expect("the cold half");

    store
        .admin()
        .purge_table(TestHarness::TABLE)
        .await
        .expect("the purge finishes what is left");
    store
        .admin()
        .purge_table(TestHarness::TABLE)
        .await
        .expect("and over nothing finds nothing to do");

    let marks: i64 =
        sqlx::query_scalar(r#"SELECT count(*) FROM meterstore_reclaimed WHERE "table" = $1"#)
            .bind(TestHarness::TABLE)
            .fetch_one(&crate::fixture_pool(harness.url()))
            .await
            .expect("count marks");
    assert_eq!(marks, 0, "the bookkeeping went with the hot half");
    let hot_table: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(TestHarness::TABLE)
        .fetch_one(&crate::fixture_pool(harness.url()))
        .await
        .expect("lookup");
    assert!(!hot_table, "the hot half was finished");
    assert!(harness.parquet_files().is_empty());
}
