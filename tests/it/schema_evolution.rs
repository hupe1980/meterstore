//! A schema change the gate admits is a change the store applies.
//!
//! `evolution::compare` classifies; `create_tables` applies an added nullable
//! column to both tiers; the gates refuse what is classified and not applied;
//! and every path that pairs a batch with a schema pairs it by name. The value
//! checks on the hot table follow the declaration the same way.

#![cfg(feature = "testkit")]

use datafusion::scalar::ScalarValue;
use jiff::SignedDuration;
use jiff::Timestamp;
use meterstore::MeterStore;
use meterstore::arrow::datatypes::{DataType, Field};
use meterstore::config::{TableConfig, ValidatedTableConfig};
use meterstore::testkit::{MeteringWorkload, TestHarness};

const START: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z

fn config(attributes: &[(&str, bool)]) -> ValidatedTableConfig {
    attributes
        .iter()
        .fold(
            TableConfig::new(TestHarness::TABLE).settlement_lag(SignedDuration::from_hours(24)),
            |c, (name, nullable)| c.attribute_column(Field::new(*name, DataType::Utf8, *nullable)),
        )
        .build()
        .expect("config")
}

/// One day of one measuring point, each series carrying `extra`.
fn day(start: Timestamp, extra: &[(&str, &str)]) -> Vec<meterstore::encode::StoredSeries> {
    MeteringWorkload::new(start)
        .seed(0x25)
        .malo_ids(1)
        .days(1)
        .generate()
        .expect("workload")
        .into_iter()
        .map(|s| {
            extra.iter().fold(s, |s, (name, value)| {
                s.with_extra(*name, ScalarValue::Utf8(Some((*value).to_string())))
            })
        })
        .collect()
}

async fn count(store: &MeterStore, sql: &str) -> i64 {
    use meterstore::arrow::array::AsArray;
    let result = store.query(sql).await.expect("query");
    result.batches()[0]
        .column(0)
        .as_primitive::<meterstore::arrow::datatypes::Int64Type>()
        .value(0)
}

async fn harness(config: ValidatedTableConfig) -> TestHarness {
    let h = TestHarness::with_config(config).await.expect("harness");
    h.ensure_partitions(START, START + SignedDuration::from_hours(24 * 4))
        .await
        .expect("partitions");
    h.seed_watermark(START).await.expect("watermark");
    h
}

#[tokio::test]
async fn a_nullable_column_added_later_archives() {
    let h = harness(config(&[])).await;
    let before = h.store().await.expect("store");
    h.ingest(&before, &day(START, &[])).await.expect("day one");

    let declared = config(&[("bilanzkreis", true)]);
    let after = h
        .builder_for(declared.clone())
        .await
        .expect("builder")
        .build()
        .await
        .expect("a pending column builds");

    // Declared and not yet applied: refused, naming the remedy — not a
    // retryable storage failure a supervisor would loop on.
    let err = after
        .append(&day(
            START + SignedDuration::from_hours(24),
            &[("bilanzkreis", "BK-1")],
        ))
        .await
        .expect_err("the hot table has no such column yet");
    assert!(
        matches!(err, meterstore::Error::Config(_)) && err.to_string().contains("create_tables"),
        "{err:?}"
    );

    let err = after
        .hot_writer()
        .await
        .expect("writer")
        .append(&day(
            START + SignedDuration::from_hours(24),
            &[("bilanzkreis", "BK-1")],
        ))
        .await
        .expect_err("the bulk writer meets the same missing column");
    assert!(
        matches!(err, meterstore::Error::Config(_)) && err.to_string().contains("create_tables"),
        "{err:?}"
    );

    after.admin().create_tables().await.expect("apply");
    after
        .append(&day(
            START + SignedDuration::from_hours(24),
            &[("bilanzkreis", "BK-1")],
        ))
        .await
        .expect("day two, carrying the column");
    after
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 3), 4)
        .await
        .expect("archive");
    assert_eq!(
        after.watermark().await.expect("watermark").get(),
        START + SignedDuration::from_hours(24 * 2),
        "both days archived"
    );

    let fresh = h
        .builder_for(declared)
        .await
        .unwrap()
        .build()
        .await
        .unwrap();
    assert_eq!(
        count(
            &fresh,
            "SELECT COUNT(*) FROM readings WHERE bilanzkreis IS NULL"
        )
        .await,
        96,
        "rows written before the column read null"
    );
    assert_eq!(
        count(
            &fresh,
            "SELECT COUNT(*) FROM readings WHERE bilanzkreis = 'BK-1'"
        )
        .await,
        96
    );
}

#[tokio::test]
async fn a_column_no_longer_declared_archives_with_its_values() {
    // Withdrawn from the declaration, kept by both tiers. Rows written while it
    // was declared still carry values, and archival must not null them.
    let h = harness(config(&[("bilanzkreis", true)])).await;
    let declaring = h.store().await.expect("store");
    h.ingest(&declaring, &day(START, &[("bilanzkreis", "BK-1")]))
        .await
        .expect("day one");

    let withdrawn = h
        .builder_for(config(&[]))
        .await
        .unwrap()
        .build()
        .await
        .expect("a withdrawn nullable column is safe");
    h.ingest(
        &withdrawn,
        &day(START + SignedDuration::from_hours(24), &[]),
    )
    .await
    .expect("day two");
    withdrawn
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 3), 4)
        .await
        .expect("archive");
    assert_eq!(
        withdrawn.watermark().await.unwrap().get(),
        START + SignedDuration::from_hours(24 * 2)
    );

    // A late correction under the withdrawn declaration carries no value for
    // the column, and the cold table still has it: written as null.
    let correction: Vec<_> = MeteringWorkload::new(START)
        .seed(0x25)
        .malo_ids(1)
        .days(1)
        .version(20_260_726_000_002)
        .generate()
        .expect("workload");
    let outcome = withdrawn
        .append(&correction)
        .await
        .expect("late correction");
    assert_eq!(outcome.cold_rows, 96, "it went to Iceberg");

    let reader = h
        .builder_for(config(&[("bilanzkreis", true)]))
        .await
        .unwrap()
        .build()
        .await
        .unwrap();
    assert_eq!(
        count(
            &reader,
            "SELECT COUNT(*) FROM readings_versions WHERE bilanzkreis = 'BK-1'"
        )
        .await,
        96,
        "the values written while the column was declared survive archival"
    );
    // The correction supersedes day one, and carries no value for the column.
    assert_eq!(
        count(
            &reader,
            "SELECT COUNT(*) FROM readings_versions WHERE bilanzkreis IS NULL"
        )
        .await,
        192,
        "day two and the correction, written as null"
    );
}

#[tokio::test]
async fn a_permuted_declaration_is_matched_by_name_on_the_hot_path() {
    let h = harness(config(&[("bilanzkreis", true), ("netzgebiet", true)])).await;
    let permuted = h
        .builder_for(config(&[("netzgebiet", true), ("bilanzkreis", true)]))
        .await
        .unwrap()
        .build()
        .await
        .expect("a permutation compares identical");
    h.ingest(
        &permuted,
        &day(
            START + SignedDuration::from_hours(24),
            &[("bilanzkreis", "BK-1"), ("netzgebiet", "NG-9")],
        ),
    )
    .await
    .expect("ingest");

    assert_eq!(
        count(
            &permuted,
            "SELECT COUNT(*) FROM readings WHERE bilanzkreis = 'BK-1' AND netzgebiet = 'NG-9'"
        )
        .await,
        96,
        "each value under its own name"
    );
}

#[tokio::test]
async fn a_widened_nullability_quarantines() {
    let h = harness(config(&[("bilanzkreis", false)])).await;
    let err = h
        .builder_for(config(&[("bilanzkreis", true)]))
        .await
        .unwrap()
        .build()
        .await
        .expect_err("the Iceberg field stays required");
    assert!(
        matches!(err, meterstore::Error::Quarantined { .. })
            && err.to_string().contains("DROP NOT NULL"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_crate_created_table_is_identical_to_its_configuration() {
    let h = harness(config(&[("bilanzkreis", true)])).await;
    let compatibility = h
        .store()
        .await
        .unwrap()
        .admin()
        .check_schema()
        .await
        .unwrap()
        .expect("a cold table");
    assert!(compatibility.is_identical(), "{:?}", compatibility.changes);
}

#[tokio::test]
async fn a_snapshot_from_before_a_column_was_added_still_reads() {
    // A settlement rerun pins a snapshot. Adding an attribute afterwards must not
    // make it unreadable: the column it predates reads as null.
    let h = harness(config(&[])).await;
    let before = h.store().await.unwrap();
    h.ingest(&before, &day(START, &[])).await.unwrap();
    before
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 2), 4)
        .await
        .unwrap();
    let pinned = before.admin().snapshots().await.unwrap()[0].snapshot_id;

    let declared = config(&[("bilanzkreis", true)]);
    let after = h
        .builder_for(declared.clone())
        .await
        .unwrap()
        .build()
        .await
        .unwrap();
    after.admin().create_tables().await.unwrap();

    let fresh = h
        .builder_for(declared)
        .await
        .unwrap()
        .build()
        .await
        .unwrap();
    // The live table's head is that same snapshot until the next commit.
    for sql in [
        "SELECT COUNT(*) FROM readings WHERE bilanzkreis IS NULL",
        "SELECT COUNT(bilanzkreis) + 96 FROM readings",
        // The new column alone: nothing it asks for is in the snapshot.
        "SELECT COUNT(*) FROM (SELECT bilanzkreis FROM readings)",
        "SELECT COUNT(*) + 96 FROM readings WHERE bilanzkreis = 'X'",
    ] {
        assert_eq!(count(&fresh, sql).await, 96, "{sql}");
    }
    let rerun = fresh
        .as_of(meterstore::planner::SnapshotSelector::Id(pinned), None)
        .await
        .expect("pin");
    assert_eq!(
        count(
            &rerun,
            "SELECT COUNT(*) FROM readings WHERE bilanzkreis IS NULL"
        )
        .await,
        96
    );
}

#[tokio::test]
async fn a_store_over_a_table_missing_a_declared_column_says_how_to_create_it() {
    use meterstore::tiering::store::{ColdStore, HotStore};
    let h = harness(config(&[])).await;
    // The provider is opened over the table as it is: without the column.
    let provider = h.cold().table_provider(TestHarness::TABLE).await.unwrap();
    let err = MeterStore::builder()
        .hot(std::sync::Arc::clone(h.hot()) as std::sync::Arc<dyn HotStore>)
        .cold(
            std::sync::Arc::clone(h.cold()) as std::sync::Arc<dyn ColdStore>,
            provider,
        )
        .table(config(&[("bilanzkreis", true)]))
        .build()
        .await
        .expect_err("the session would name a column the provider lacks");
    assert!(
        matches!(err, meterstore::Error::Config(_)) && err.to_string().contains("create_tables"),
        "{err:?}"
    );
}

#[tokio::test]
async fn a_nullable_column_only_the_cold_table_has_does_not_stall_archival() {
    // Added to the Iceberg table by another tool, or left there by a PostgreSQL
    // that was rebuilt. No hot row carries it, so archival writes null.
    let h = harness(config(&[("bilanzkreis", true)])).await;
    let pool = crate::fixture_pool(h.url());
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER TABLE {} DROP COLUMN bilanzkreis",
        TestHarness::TABLE
    )))
    .execute(&pool)
    .await
    .unwrap();
    let store = h
        .builder_for(config(&[]))
        .await
        .unwrap()
        .build()
        .await
        .unwrap();
    h.ingest(&store, &day(START, &[])).await.unwrap();
    store
        .admin()
        .archive(START + SignedDuration::from_hours(24 * 2), 4)
        .await
        .expect("archive");
    assert_eq!(
        store.watermark().await.unwrap().get(),
        START + SignedDuration::from_hours(24)
    );
    assert_eq!(count(&store, "SELECT COUNT(*) FROM readings").await, 96);
}

// ── the hot table's value checks ─────────────────────────────────────────────
//
// `CREATE TABLE IF NOT EXISTS` leaves an existing table as it is, so a check
// keeps the vocabulary it was created with unless `create_tables` replaces it.
// The write path validates against the declaration, and a table that lags it
// refuses valid deliveries.

/// A table with the attribute column `source`, declared as `field`.
fn with_source(field: Field) -> ValidatedTableConfig {
    TableConfig::new(TestHarness::TABLE)
        .settlement_lag(SignedDuration::from_hours(24))
        .attribute_column(field)
        .build()
        .expect("config")
}

/// Run DDL as an operator or another release would.
async fn execute(pool: &sqlx::PgPool, sql: String) {
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .expect("ddl");
}

/// Whether PostgreSQL stores `value` in `column` of the first window, from a
/// writer that is not this crate. Rolled back, so it leaves nothing behind.
async fn database_admits(pool: &sqlx::PgPool, column: &str, value: &str) -> bool {
    let mut tx = pool.begin().await.unwrap();
    let result = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET \"{column}\" = $1",
        TestHarness::TABLE
    )))
    .bind(value)
    .execute(&mut *tx)
    .await;
    match result {
        Ok(done) => {
            assert!(done.rows_affected() > 0, "no row to try {value:?} on");
            true
        }
        Err(e) => {
            let code = e
                .as_database_error()
                .and_then(|d| d.code().map(|c| c.to_string()));
            assert_eq!(code.as_deref(), Some("23514"), "{e}");
            false
        }
    }
}

async fn store_for(h: &TestHarness, config: ValidatedTableConfig) -> MeterStore {
    h.builder_for(config).await.unwrap().build().await.unwrap()
}

#[tokio::test]
async fn an_outdated_unit_check_is_replaced_on_every_window() {
    use metering::Unit;
    use meterstore::tiering::store::{HotStore, PartitionId};

    let h = harness(config(&[])).await;
    let pool = crate::fixture_pool(h.url());
    execute(
        &pool,
        format!(
            "ALTER TABLE {} DROP CONSTRAINT unit_known, \
             ADD CONSTRAINT unit_known CHECK (unit IN ('KWH', 'M3'))",
            TestHarness::TABLE
        ),
    )
    .await;
    let window = PartitionId::new(TestHarness::TABLE, START);
    h.hot().detach_partition(&window).await.expect("detach");

    let reactive = |start| {
        MeteringWorkload::new(start)
            .in_unit(Unit::KiloVarHour)
            .malo_ids(1)
            .days(1)
            .generate()
            .expect("workload")
    };
    let store = h.store().await.unwrap();
    let day_two = START + SignedDuration::from_hours(24);
    let err = store
        .append(&reactive(day_two))
        .await
        .expect_err("the table predates the unit");
    assert!(
        matches!(err, meterstore::Error::Config(_))
            && err.to_string().contains("unit_known")
            && err.to_string().contains("create_tables"),
        "the operator can act on this, the producer cannot: {err:?}"
    );

    store.admin().create_tables().await.expect("apply");
    store
        .append(&reactive(day_two))
        .await
        .expect("an attached window");

    // PostgreSQL attaches a window only when its checks equal the parent's.
    execute(
        &pool,
        format!(
            "ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ('{START}') TO ('{day_two}')",
            TestHarness::TABLE,
            window.relation_name()
        ),
    )
    .await;
    store
        .append(&reactive(START))
        .await
        .expect("the re-attached window");
    // A window created from the parent carries the check too.
    store
        .append(&reactive(START + SignedDuration::from_hours(24 * 6)))
        .await
        .expect("a new window");
    assert_eq!(
        count(&store, "SELECT COUNT(*) FROM readings WHERE unit = 'KVARH'").await,
        3 * 96
    );
}

#[tokio::test]
async fn a_vocabulary_change_reaches_an_existing_table() {
    use meterstore::{ValueCheck, checked_column, coded_column};

    let coded = |codes: &[&str]| with_source(coded_column("source", codes, true));
    let h = harness(coded(&["MSCONS", "SMGW"])).await;
    let pool = crate::fixture_pool(h.url());
    let first = h.store().await.unwrap();
    h.ingest(&first, &day(START, &[("source", "MSCONS")]))
        .await
        .expect("day one");
    // The deployment's own rule, under its own name.
    execute(
        &pool,
        format!(
            "ALTER TABLE {} ADD CONSTRAINT no_blocked CHECK (source <> 'BLOCKED')",
            TestHarness::TABLE
        ),
    )
    .await;

    // MSCONS is withdrawn while a stored row carries it; the quote must stay
    // inside its literal.
    let changed = store_for(&h, coded(&["SMGW", "O'BRIEN", "BLOCKED"])).await;
    let later = START + SignedDuration::from_hours(24);
    let err = changed
        .append(&day(later, &[("source", "O'BRIEN")]))
        .await
        .expect_err("not applied yet");
    assert!(
        matches!(err, meterstore::Error::Config(_)) && err.to_string().contains("source_known"),
        "{err:?}"
    );
    changed.admin().create_tables().await.expect("apply");
    changed
        .append(&day(later, &[("source", "O'BRIEN")]))
        .await
        .expect("a code added to the declaration");
    assert!(database_admits(&pool, "source", "SMGW").await);
    assert!(
        !database_admits(&pool, "source", "MSCONS").await,
        "withdrawn"
    );
    assert_eq!(
        count(
            &changed,
            "SELECT COUNT(*) FROM readings WHERE source = 'MSCONS'"
        )
        .await,
        96,
        "a stored row is neither checked nor changed"
    );
    let err = changed
        .append(&day(
            START + SignedDuration::from_hours(48),
            &[("source", "BLOCKED")],
        ))
        .await
        .expect_err("the deployment's own check");
    assert!(
        matches!(&err, meterstore::Error::IntegrityViolation { constraint: Some(c), .. }
            if c == "no_blocked"),
        "{err:?}"
    );

    // No vocabulary: the store admits any text, and so must the table.
    let plain = store_for(&h, with_source(Field::new("source", DataType::Utf8, true))).await;
    plain.admin().create_tables().await.expect("apply");
    assert!(database_admits(&pool, "source", "ANYTHING").await);
    assert!(!database_admits(&pool, "source", "BLOCKED").await, "kept");

    // A scheme on a column the table has had without one.
    let checked = store_for(
        &h,
        with_source(checked_column("source", ValueCheck::Malo, true)),
    )
    .await;
    checked.admin().create_tables().await.expect("apply");
    assert!(!database_admits(&pool, "source", "ANYTHING").await);
    assert!(database_admits(&pool, "source", "10000000009").await);

    // And from one kind of check to the other.
    let coded_again = store_for(&h, coded(&["SMGW"])).await;
    coded_again.admin().create_tables().await.expect("apply");
    assert!(!database_admits(&pool, "source", "10000000009").await);
    assert!(database_admits(&pool, "source", "SMGW").await);
}

#[tokio::test]
async fn creating_unchanged_tables_waits_for_no_reader() {
    use meterstore::coded_column;
    let h = harness(with_source(coded_column("source", &["MSCONS"], true))).await;
    let store = h.store().await.unwrap();
    let pool = crate::fixture_pool(h.url());
    let relations = "SELECT count(*) FROM pg_class WHERE relkind IN ('r', 'p')";
    let before: i64 = sqlx::query_scalar(relations)
        .fetch_one(&pool)
        .await
        .unwrap();
    let mut reader = pool.begin().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE {} IN ACCESS SHARE MODE",
        TestHarness::TABLE
    )))
    .execute(&mut *reader)
    .await
    .unwrap();

    store
        .admin()
        .create_tables()
        .await
        .expect("nothing to lock");
    let after: i64 = sqlx::query_scalar(relations)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(after, before, "the comparison leaves no relation behind");

    // The control: a change does need the lock, and gives up on it.
    let changed = store_for(&h, with_source(coded_column("source", &["SMGW"], true))).await;
    let err = changed
        .admin()
        .create_tables()
        .await
        .expect_err("the reader holds the table");
    assert!(
        matches!(err, meterstore::Error::LockTimeout { .. }),
        "{err:?}"
    );
    reader.rollback().await.unwrap();
    changed.admin().create_tables().await.expect("apply");
}

#[tokio::test]
async fn a_required_column_the_table_lacks_is_left_to_the_quarantine() {
    use meterstore::coded_column;
    use meterstore::tiering::store::HotStore;
    let h = harness(config(&[])).await;
    let pool = crate::fixture_pool(h.url());
    execute(
        &pool,
        format!(
            "ALTER TABLE {} DROP CONSTRAINT unit_known",
            TestHarness::TABLE
        ),
    )
    .await;
    h.hot()
        .create_tables(&with_source(coded_column("source", &["MSCONS"], false)))
        .await
        .expect("the hot half has nothing to say about a column it lacks");
    let restored: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_constraint \
          WHERE conrelid = $1::regclass AND conname = 'unit_known')",
    )
    .bind(TestHarness::TABLE)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        restored,
        "the checks on the columns it has are still applied"
    );
}
