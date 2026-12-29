//! The rows an application commits beside a correction below the watermark.
//!
//! PostgreSQL and Iceberg share no transaction, so an intent carries the rows
//! from one commit to the other. These tests inject what can come between: a
//! commit request nobody answers, a constraint checked too late, an intent that
//! can never be completed, and an erasure of the person the rows name.

#![cfg(feature = "testkit")]

use std::sync::Arc;

use crate::conditional_commit::Interleave;
use crate::ts;
use datafusion::common::ScalarValue;
use iceberg::{Catalog, NamespaceIdent};
use jiff::{SignedDuration, Timestamp};
use metering::series::interval::{MeterInterval, Sparte};
use meterstore::cold::IcebergCold;
use meterstore::config::TableConfig;
use meterstore::delivery::{MeasurementSeries, MeasurementSource};
use meterstore::encode::StoredSeries;
use meterstore::erasure::ErasureCascade;
use meterstore::testkit::{Interrupt, TestHarness, interrupt_cold_statements};
use meterstore::{
    ApplicationStatement, ColdStore, Error, HotStore, MeterStore, ScopedVersion, SubjectRef,
    SubjectRegistry, Version, VersionScope,
};

const START: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z
const NEXT: Timestamp = Timestamp::constant(1784592000, 0); // 2026-07-21T00:00Z
const NOW: Timestamp = Timestamp::constant(1784764800, 0); // 2026-07-23T00:00Z

struct Fixture {
    harness: TestHarness,
    store: MeterStore,
    catalog: Arc<Interleave>,
    pool: sqlx::PgPool,
    subject: SubjectRef,
}

/// A store whose readings name a subject, over a catalogue that can withhold
/// commits, with the application's audit table and the cascade that clears it.
/// Four quarter-hours from `START` are archived; `NEXT` is still hot.
async fn fixture() -> Fixture {
    let config = TableConfig::new("readings_versions")
        .settlement_lag(SignedDuration::from_hours(24))
        .subject_column("subject_ref")
        .build()
        .expect("config");
    let harness = TestHarness::with_config(config.clone())
        .await
        .expect("harness");
    harness
        .ensure_partitions(START, NEXT + SignedDuration::from_hours(24))
        .await
        .expect("partitions");
    harness.seed_watermark(START).await.expect("watermark");
    let catalog = Interleave::new(harness.cold().catalog());
    let cold = Arc::new(IcebergCold::new(
        Arc::clone(&catalog) as Arc<dyn Catalog>,
        NamespaceIdent::new("metering".to_string()),
        8 * 1024 * 1024,
    ));
    let provider = cold.table_provider(config.name()).await.expect("provider");
    let registry = SubjectRegistry::new(
        meterstore::Database::connect(harness.url())
            .await
            .expect("database"),
    )
    .with_cascade(ErasureCascade::new("DELETE FROM audit WHERE subject = $1").expect("cascade"));
    registry.create_tables().await.expect("registry");
    let store = MeterStore::builder()
        .hot(Arc::clone(harness.hot()) as Arc<dyn HotStore>)
        .cold(cold as Arc<dyn ColdStore>, provider)
        .table(config)
        .subject_registry(registry)
        .build()
        .await
        .expect("store");

    let pool = crate::fixture_pool(harness.url());
    for ddl in [
        "CREATE TABLE kinds (kind TEXT PRIMARY KEY)",
        "INSERT INTO kinds VALUES ('approved')",
        "CREATE TABLE audit (
             note TEXT NOT NULL, subject TEXT,
             kind TEXT REFERENCES kinds DEFERRABLE INITIALLY DEFERRED)",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(ddl))
            .execute(&pool)
            .await
            .expect("the application's tables");
    }

    let subject = store
        .subject_registry()
        .expect("registry")
        .register("customer-4821", START, Sparte::Strom)
        .await
        .expect("register");
    let fixture = Fixture {
        harness,
        store,
        catalog,
        pool,
        subject,
    };
    let mut rows: Vec<_> = (0..4).map(|n| fixture.slot(START, n, 10)).collect();
    rows.push(fixture.slot(NEXT, 0, 10));
    fixture.store.append(&rows).await.expect("append");
    fixture.archive().await;
    assert_eq!(fixture.store.watermark().await.unwrap().get(), NEXT);
    fixture
}

impl Fixture {
    /// The `n`-th quarter-hour of `day` at version 1: the delivery itself, and
    /// what a conditional correction names as its predecessor.
    fn slot(&self, day: Timestamp, n: i64, kwh: i64) -> StoredSeries {
        let from = day + SignedDuration::from_mins(15 * n);
        let interval = MeterInterval::new(
            from,
            from + SignedDuration::from_mins(15),
            rust_decimal::Decimal::new(kwh, 0),
            metering::QualityFlag::Measured,
        )
        .unwrap()
        .with_obis("1-0:1.8.0".parse().unwrap());
        let recorded_at = ts("2026-07-27T06:00Z");
        let series = MeasurementSeries::new(
            "11111111115".parse().unwrap(),
            "1-0:1.8.0".parse().ok(),
            vec![interval],
            MeasurementSource::ManualEntry {
                operator_id: "test".to_string(),
                reason: "fixture".to_string(),
            },
            recorded_at,
        );
        StoredSeries::new(
            series,
            ScopedVersion::new(
                VersionScope::for_interval("9900000000003", from, Sparte::Strom).unwrap(),
                Version::new(1).unwrap(),
            ),
            recorded_at,
        )
        .with_extra(
            "subject_ref",
            ScalarValue::Utf8(Some(self.subject.as_str().to_string())),
        )
    }

    fn audit(&self, note: &str) -> ApplicationStatement {
        self.audit_of_kind(note, "approved")
    }

    fn audit_of_kind(&self, note: &str, kind: &str) -> ApplicationStatement {
        ApplicationStatement::new("INSERT INTO audit (note, subject, kind) VALUES ($1, $2, $3)")
            .unwrap()
            .bind(note)
            .bind(self.subject.as_str())
            .bind(kind)
    }

    /// Correct the `n`-th archived slot with an audit row called `note`.
    async fn correct(&self, n: i64, note: &str) -> meterstore::Result<()> {
        self.store
            .correct_if_current_with(&[self.slot(START, n, 20)], &[self.audit(note)])
            .await
            .map(drop)
    }

    async fn archive(&self) {
        for _ in 0..50 {
            let outcomes = self.store.admin().archive(NOW, 1).await.expect("archive");
            if !outcomes.iter().any(|o| o.deferred || o.lease_contended) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        panic!("archival deferred on every attempt");
    }

    async fn notes(&self) -> Vec<String> {
        sqlx::query_scalar("SELECT note FROM audit ORDER BY note")
            .fetch_all(&self.pool)
            .await
            .unwrap()
    }

    async fn pending(&self) -> usize {
        HotStore::pending_intents(self.harness.hot().as_ref(), self.store.table())
            .await
            .unwrap()
            .len()
    }

    /// Stored versions, superseded ones included.
    async fn versions(&self) -> i64 {
        self.store
            .query("SELECT COUNT(*) AS n FROM readings_versions")
            .await
            .unwrap()
            .to_json()
            .unwrap()[0]["n"]
            .as_i64()
            .unwrap()
    }

    async fn erase(&self) -> meterstore::Result<()> {
        self.store
            .subject_registry()
            .unwrap()
            .erase(&self.subject, "DSAR-2026-0042", "privacy-team", NOW)
            .await
            .map(drop)
    }
}

/// A commit request can outlive the client that stopped waiting for it. While
/// the head is still the snapshot it is conditional on, its absence from the
/// history proves nothing: dropped then, the intent leaves a published
/// correction nobody signed.
#[tokio::test]
async fn a_late_commit_cannot_publish_without_its_audit_row() {
    let f = fixture().await;
    let before = f.versions().await;

    f.catalog.withhold_next(1);
    let error = f.correct(0, "anna").await.expect_err("unanswered");
    assert!(error.is_retryable(), "{error}");
    assert_eq!(f.pending().await, 0, "the failed correction settled itself");

    f.catalog
        .deliver_withheld()
        .await
        .expect_err("the request arrives after its base was passed");
    assert_eq!(f.versions().await, before, "nothing was published");
    assert!(f.notes().await.is_empty());

    // The caller's retry is the one that publishes, with its row.
    f.correct(0, "anna").await.expect("the retry");
    assert_eq!(f.versions().await, before + 1);
    assert_eq!(f.notes().await, ["anna"]);
}

/// While the catalogue answers nothing, nothing about the commit is known, so
/// the intent has to stay: the request may yet be applied, and then the row is
/// owed.
#[tokio::test]
async fn an_unanswered_fence_keeps_the_intent() {
    let f = fixture().await;
    let before = f.versions().await;

    // The correction and the commit that would fence it.
    f.catalog.withhold_next(2);
    f.correct(0, "anna").await.expect_err("unanswered");
    assert_eq!(f.pending().await, 1);

    f.catalog.withhold_next(1);
    let error = f.store.resolve_intents().await.expect_err("unanswered");
    assert!(error.is_retryable(), "{error}");
    assert_eq!(f.pending().await, 1);

    // The first request arrives after all: published, so its row is written.
    f.catalog.deliver_withheld().await.expect("it lands");
    assert_eq!(f.versions().await, before + 1);
    assert_eq!(f.store.resolve_intents().await.unwrap(), 1);
    assert_eq!(f.notes().await, ["anna"]);
    assert_eq!(f.pending().await, 0);
}

/// PostgreSQL checks a deferred constraint at `COMMIT`, which for a correction
/// below the watermark is after the correction is published.
#[tokio::test]
async fn a_deferred_constraint_refuses_the_write_before_it_is_published() {
    let f = fixture().await;
    let before = f.versions().await;
    for day in [START, NEXT] {
        let error = f
            .store
            .correct_if_current_with(
                &[f.slot(day, 0, 20)],
                &[f.audit_of_kind("anna", "no-such-kind")],
            )
            .await
            .expect_err("the kind does not exist");
        assert!(
            matches!(&error, Error::StatementFailed { sqlstate, .. }
                if sqlstate.as_deref() == Some("23503")),
            "{day}: {error:?}"
        );
        assert_eq!(f.versions().await, before, "{day}: published anyway");
        assert_eq!(f.pending().await, 0, "{day}");
    }
    assert!(f.notes().await.is_empty());
}

/// An intent can become impossible to complete — its table was dropped, its
/// `CHECK` tightened. That is one correction's problem, not the table's.
#[tokio::test]
async fn one_stuck_intent_blocks_neither_the_others_nor_the_cycle() {
    let f = fixture().await;
    interrupt_cold_statements(&f.store, Interrupt::AfterCommit);
    f.correct(0, "stuck").await.expect_err("interrupted");
    sqlx::query("ALTER TABLE audit ADD CHECK (note <> 'stuck')")
        .execute(&f.pool)
        .await
        .unwrap();

    // A later correction is published with its row, and one that is itself
    // interrupted leaves a second intent behind the stuck one.
    f.correct(1, "ben").await.expect("a later correction");
    interrupt_cold_statements(&f.store, Interrupt::AfterCommit);
    f.correct(2, "cara").await.expect_err("interrupted");
    assert_eq!(f.pending().await, 2);

    let error = f.store.resolve_intents().await.expect_err("one is stuck");
    assert!(matches!(error, Error::StatementFailed { .. }), "{error:?}");
    assert_eq!(f.pending().await, 1);
    assert_eq!(f.notes().await, ["ben", "cara"]);

    let cycle = meterstore::Maintenance::new(f.store.clone())
        .run_once(NOW)
        .await
        .expect("the cycle");
    let table = &cycle.tables[0];
    let failure = table.failure.as_deref().expect("reported");
    assert!(failure.contains("cold corrections"), "{failure}");
    assert!(
        !table.archival.is_empty(),
        "the cycle went on and kept its report: {cycle:?}"
    );
}

/// The reference check and the write are two transactions. An erasure that
/// commits between the write's rows and its commit must not miss them.
#[tokio::test]
async fn an_erasure_waits_for_a_write_and_removes_its_rows() {
    let f = fixture().await;

    // The write's second statement waits on this lock, its audit row inserted
    // and not committed.
    let mut gate = f.pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(42)")
        .execute(&mut *gate)
        .await
        .unwrap();
    let rows = [f.slot(NEXT, 1, 10)];
    let statements = [
        f.audit("anna"),
        ApplicationStatement::new("SELECT pg_advisory_xact_lock(42)").unwrap(),
    ];
    let write = f.store.append_with(&rows, &statements);
    tokio::pin!(write);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks
                             WHERE locktype = 'advisory' AND NOT granted AND objid = 42)",
        )
        .fetch_one(&f.pool)
        .await
        .unwrap();
        if waiting {
            break;
        }
        // A write that ends here never reached the lock, and polling on for it
        // would hide why.
        tokio::select! {
            ended = &mut write => panic!("the write ended before the lock: {ended:?}"),
            () = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
        }
    }
    let interleaved = async {
        let erasure = f.erase();
        tokio::pin!(erasure);
        let early = tokio::time::timeout(std::time::Duration::from_millis(300), &mut erasure).await;
        gate.commit().await.unwrap();
        match early {
            Ok(done) => done,
            Err(_) => erasure.await,
        }
    };
    let (written, erased) = tokio::join!(&mut write, interleaved);
    written.expect("the write");
    erased.expect("the erasure");
    assert!(
        f.notes().await.is_empty(),
        "an audit row outlived the erasure"
    );
}

/// A write that passed the reference check and reaches the database after the
/// erasure committed names a person the trail says is gone.
#[tokio::test]
async fn a_write_after_the_erasure_is_refused_in_its_transaction() {
    let f = fixture().await;
    let before = f.versions().await;
    let batch = meterstore::encode::to_record_batch_for(&[f.slot(NEXT, 1, 10)], f.store.config())
        .expect("encode");
    f.erase().await.expect("the erasure");

    let error = f
        .harness
        .hot()
        .append_single_tier(
            f.store.config(),
            &batch,
            f.harness.cold().as_ref(),
            None,
            meterstore::ApplicationRows {
                statements: &[f.audit("late")],
                namespace: "default",
                subjects: &[f.subject.as_str().to_string()],
            },
        )
        .await
        .expect_err("the reference is destroyed");
    assert!(error.to_string().contains("no live mapping"), "{error}");
    assert!(!error.is_retryable());
    assert_eq!(f.versions().await, before);
    assert!(f.notes().await.is_empty());
}

/// A pending intent holds a person's rows where no cascade reaches, and writes
/// them later. The erasure says so instead of certifying what is not true.
#[tokio::test]
async fn an_unsettled_correction_refuses_the_erasure_of_its_subject() {
    let f = fixture().await;
    interrupt_cold_statements(&f.store, Interrupt::AfterCommit);
    f.correct(0, "anna").await.expect_err("interrupted");

    let error = f.erase().await.expect_err("a correction is unsettled");
    assert!(
        matches!(&error, Error::CorrectionUnsettled { table, .. } if table == f.store.table()),
        "{error:?}"
    );
    assert!(error.is_retryable());
    let registry = f.store.subject_registry().unwrap();
    assert!(registry.resolve(&f.subject).await.unwrap().is_some());

    assert_eq!(f.store.resolve_intents().await.unwrap(), 1);
    assert_eq!(f.notes().await, ["anna"]);
    f.erase().await.expect("nothing is pending");
    assert!(f.notes().await.is_empty());
}
