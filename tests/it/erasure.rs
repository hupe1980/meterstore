//! Registry unlinking against PostgreSQL. Readings keep their location
//! identifiers. These tests cover mapping removal, suppression and evidence
//! within the configured registry.

// Real infrastructure, so the fixtures live behind `testkit` like every other
// suite that needs them: `testkit::postgres` is what shares one container
// across the binary instead of starting one per test.
#![cfg(feature = "testkit")]

use crate::ts;
use jiff::Timestamp;
use metering::series::interval::Sparte;
use meterstore::{
    ApplicationStatement, ErasureCascade, ErasureQuery, ErasureRecord, ErasureTrigger, SubjectRef,
    SubjectRegistry,
};
use sqlx::PgPool;

/// An instant in the retention epoch these tests register against.
///
/// A reference belongs to one collection year, so every registration names the
/// year it is for — here, 2026.
const IN_2026: Timestamp = Timestamp::constant(1780272000, 0); // 2026-06-01T00:00Z

/// A 32-byte suppression key. Test-only: a real deployment loads one from its
/// secret manager, and losing it silently disables suppression.
const SECRET: &[u8] = b"test-suppression-key-32-bytes!!!";

/// A fixture pool for the test's own SQL, and the store's [`Database`] on the
/// same database.
async fn pool() -> (PgPool, meterstore::Database) {
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    (
        PgPool::connect(&url).await.expect("connect"),
        meterstore::Database::connect(&url).await.expect("database"),
    )
}

async fn registry() -> SubjectRegistry {
    let (_, database) = pool().await;
    let registry = SubjectRegistry::new(database);
    registry.create_tables().await.expect("tables");
    registry
}

/// A registry that enforces a suppression list.
async fn suppressing() -> SubjectRegistry {
    let (_, database) = pool().await;
    let registry = SubjectRegistry::with_erasure_secret(database, SECRET).expect("secret");
    registry.create_tables().await.expect("tables");
    registry
}

#[tokio::test]
async fn a_reference_resolves_until_it_is_erased() {
    let r = registry().await;

    let subject = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    assert_eq!(
        r.resolve(&subject).await.unwrap().as_deref(),
        Some("customer-4821")
    );

    r.erase(
        &subject,
        "DSAR-2026-0042",
        "privacy-team",
        ts("2026-07-28T09:00Z"),
    )
    .await
    .unwrap();

    assert_eq!(
        r.resolve(&subject).await.unwrap(),
        None,
        "the link must be gone, not merely flagged"
    );
}

#[tokio::test]
async fn erasure_is_irreversible() {
    // No recovery path is the condition regulators attach: a soft delete that an
    // administrator could undo would not be erasure at all.
    let r = registry().await;
    let subject = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();

    r.erase(&subject, "DSAR-1", "privacy-team", ts("2026-07-28T09:00Z"))
        .await
        .unwrap();

    // The natural identifier is unreachable from either direction.
    assert_eq!(r.resolve(&subject).await.unwrap(), None);
    assert_eq!(
        r.lookup("customer-4821", IN_2026, Sparte::Strom)
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn erasure_is_auditable_without_retaining_the_subject() {
    let r = registry().await;
    let subject = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();

    r.erase(
        &subject,
        "DSAR-2026-0042",
        "privacy-team",
        ts("2026-07-28T09:00Z"),
    )
    .await
    .unwrap();

    assert!(r.is_erased(&subject).await.unwrap());

    let trail = r.erasures(&ErasureQuery::new().limit(10)).await.unwrap();
    assert_eq!(trail.len(), 1);
    assert_eq!(trail[0].reason, "DSAR-2026-0042");
    assert_eq!(trail[0].actor, "privacy-team");

    // The trail proves an erasure happened without recording whom it concerned —
    // otherwise it would preserve the very link being destroyed.
    let rendered = format!("{:?}", trail[0]);
    assert!(
        !rendered.contains("customer-4821"),
        "the audit trail must not retain the natural identifier"
    );
}

#[tokio::test]
async fn erasing_one_subject_leaves_every_other_intact() {
    let r = registry().await;
    let a = r
        .register("customer-a", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    let b = r
        .register("customer-b", IN_2026, Sparte::Strom)
        .await
        .unwrap();

    r.erase(&a, "DSAR-1", "privacy-team", ts("2026-07-28T09:00Z"))
        .await
        .unwrap();

    assert_eq!(r.resolve(&a).await.unwrap(), None);
    assert_eq!(
        r.resolve(&b).await.unwrap().as_deref(),
        Some("customer-b"),
        "erasure must be per subject, not per file or per table"
    );
}

#[tokio::test]
async fn registering_the_same_subject_twice_returns_one_reference() {
    // An ingest path may register per batch; that must not accumulate references
    // for one subject, or erasure would have to find them all.
    let r = registry().await;

    let first = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    let second = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    assert_eq!(first, second);
}

#[tokio::test]
async fn a_reference_reveals_nothing_about_its_subject() {
    // A derived reference — a hash of a meter serial, say — would survive
    // erasure as a re-identification path, because anyone holding the serial
    // could recompute it.
    let r = registry().await;
    let subject = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();

    assert!(!subject.as_str().contains("4821"));
    assert!(!subject.as_str().contains("customer"));
}

#[tokio::test]
async fn erasing_an_unknown_reference_is_recorded_rather_than_ignored() {
    // A repeated request must stay auditable: answering "already done" silently
    // leaves nothing to show a regulator.
    let r = registry().await;
    let unknown = SubjectRef::new("s2026_deadbeefdeadbeefdeadbeefdeadbeef").unwrap();

    r.erase(&unknown, "DSAR-9", "privacy-team", ts("2026-07-28T09:00Z"))
        .await
        .unwrap();

    assert!(r.is_erased(&unknown).await.unwrap());
}

#[tokio::test]
async fn erasure_requires_a_reason() {
    let r = registry().await;
    let subject = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();

    assert!(
        r.erase(&subject, "  ", "privacy-team", ts("2026-07-28T09:00Z"))
            .await
            .is_err(),
        "an unexplained erasure cannot be defended later"
    );
}

#[tokio::test]
async fn without_a_suppression_key_a_replay_silently_resurrects_a_subject() {
    // Pinning the limitation rather than the feature. Erasure deletes the
    // mapping, so nothing is left to recognise the identifier by — a pipeline
    // replaying old messages registers it again and gets a working reference.
    // This is why `with_erasure_secret` exists, and why the plain constructor
    // documents that replay defeats it.
    let r = registry().await;

    let first = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    r.erase(&first, "DSAR-1", "privacy-team", ts("2026-07-01T09:00Z"))
        .await
        .unwrap();

    let second = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    assert_ne!(first, second, "a fresh reference, not the erased one");
    assert_eq!(
        r.resolve(&second).await.unwrap().as_deref(),
        Some("customer-4821"),
        "the link is rebuilt — the outcome a suppression key prevents"
    );
}

#[tokio::test]
async fn a_suppression_key_makes_erasure_stick() {
    let r = suppressing().await;

    let subject = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    r.erase(
        &subject,
        "DSAR-2026-0042",
        "privacy-team",
        ts("2026-07-01T09:00Z"),
    )
    .await
    .unwrap();

    let refusal = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap_err();
    assert!(matches!(refusal, meterstore::Error::SubjectSuppressed));
    assert!(!refusal.is_retryable());
    assert!(!refusal.to_string().contains("customer-4821"));
    assert!(r.is_suppressed("customer-4821").await.unwrap());
    // Everyone else is unaffected — suppression is per identifier, not a mode.
    assert!(
        r.register("customer-9999", IN_2026, Sparte::Strom)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn the_suppression_list_does_not_retain_the_identifier() {
    // The tombstone outlives the mapping, so anything reversible in it would
    // survive the erasure it documents.
    let (pool, database) = pool().await;
    let r = SubjectRegistry::with_erasure_secret(database.clone(), SECRET).expect("secret");
    r.create_tables().await.expect("tables");

    let subject = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    r.erase(&subject, "DSAR-1", "privacy-team", ts("2026-07-01T09:00Z"))
        .await
        .unwrap();

    let stored: Vec<u8> = sqlx::query_scalar("SELECT natural_id_hmac FROM meterstore_erasures")
        .fetch_one(&pool)
        .await
        .unwrap();

    assert_eq!(stored.len(), 32, "a SHA-256 tag, not the identifier");
    assert!(
        !String::from_utf8_lossy(&stored).contains("customer-4821"),
        "the identifier must not appear in the tombstone"
    );
}

#[tokio::test]
async fn a_mistaken_erasure_can_be_lifted_without_restoring_the_old_link() {
    // Without this, one erasure against the wrong subject locks a real customer
    // out of the system permanently.
    let r = suppressing().await;

    let original = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    r.erase(&original, "DSAR-1", "privacy-team", ts("2026-07-01T09:00Z"))
        .await
        .unwrap();
    assert!(
        r.register("customer-4821", IN_2026, Sparte::Strom)
            .await
            .is_err()
    );

    assert!(
        r.lift_suppression(
            "customer-4821",
            "erased in error, ticket OPS-77",
            "privacy-team",
            ts("2026-07-02T09:00Z"),
        )
        .await
        .unwrap()
    );

    let fresh = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    assert_ne!(
        fresh, original,
        "a new reference — lifting must not re-attach the erased history"
    );
    assert!(
        r.resolve(&original).await.unwrap().is_none(),
        "the original reference stays dead"
    );
    // The audit trail survives, so the whole sequence remains reviewable.
    assert_eq!(
        r.erasures(&ErasureQuery::new().limit(10))
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn a_short_suppression_key_is_refused() {
    let (_, database) = pool().await;
    assert!(
        SubjectRegistry::with_erasure_secret(database, b"too-short").is_err(),
        "a brute-forceable key would leak the identifiers it exists to forget"
    );
}

#[tokio::test]
async fn lifting_requires_a_configured_key_and_a_reason() {
    let r = suppressing().await;
    assert!(
        r.lift_suppression("customer-1", "  ", "actor", IN_2026)
            .await
            .is_err()
    );

    let plain = registry().await;
    assert!(
        plain
            .lift_suppression("customer-1", "reason", "actor", IN_2026)
            .await
            .is_err(),
        "there is nothing to lift without a suppression list"
    );
}

#[tokio::test]
async fn a_registry_debug_does_not_print_its_key() {
    let r = suppressing().await;
    let rendered = format!("{r:?}");
    assert!(!rendered.contains("test-suppression-key"));
    assert!(rendered.contains("suppression"));
}

#[tokio::test]
async fn a_cascade_goes_with_the_mapping_or_not_at_all() {
    // An Article 17 request reaches an application's own tables too, and those
    // must succeed or fail *with* the mapping. Two transactions cannot give that,
    // and the failure mode is the worst kind: a subject reported as erased whose
    // derived rows survived. A declared cascade runs in the erasure's own
    // transaction, so a failing one leaves both in place.
    let (pool, database) = pool().await;
    sqlx::query("CREATE TABLE downstream (subject_ref TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("a stand-in for the application's own tables");

    let failing = SubjectRegistry::new(database.clone()).with_cascade(
        ErasureCascade::new("DELETE FROM no_such_table WHERE subject_ref = $1").expect("shape"),
    );
    failing.create_tables().await.expect("tables");
    let subject = failing
        .register("DE-METER-1", IN_2026, Sparte::Strom)
        .await
        .expect("register");
    sqlx::query("INSERT INTO downstream (subject_ref) VALUES ($1)")
        .bind(subject.as_str())
        .execute(&pool)
        .await
        .expect("derived row");

    let err = failing
        .erase(&subject, "rehearsal", "dpo", ts("2026-07-28T09:00Z"))
        .await
        .expect_err("a failing cascade fails the erasure");
    assert!(err.to_string().contains("nothing was written"), "{err}");
    assert!(
        !err.is_retryable(),
        "a cascade naming a dropped table fails on every repeat, and a worker that \
         retries it never tells anybody: {err:?}"
    );
    assert!(
        failing.resolve(&subject).await.expect("resolve").is_some(),
        "a failed cascade must leave the mapping intact"
    );

    let cascading = SubjectRegistry::new(database).with_cascade(
        ErasureCascade::new("DELETE FROM downstream WHERE subject_ref = $1").expect("shape"),
    );
    cascading
        .erase(&subject, "Art. 17 request", "dpo", ts("2026-07-28T09:00Z"))
        .await
        .expect("erase");
    assert!(
        cascading
            .resolve(&subject)
            .await
            .expect("resolve")
            .is_none(),
        "the mapping is gone"
    );
    let survivors: i64 =
        sqlx::query_scalar("SELECT count(*) FROM downstream WHERE subject_ref = $1")
            .bind(subject.as_str())
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(survivors, 0, "and so are the rows that referenced it");
}

#[test]
fn a_cascade_is_one_statement_addressing_the_subject() {
    for bad in [
        "",
        "DELETE FROM t",
        // The namespace alone is every subject in it.
        "DELETE FROM t WHERE namespace = $3",
        "DELETE FROM t WHERE a = $1; DROP TABLE t",
        "DELETE FROM t WHERE a = $1 AND b = $4",
        "DELETE FROM t WHERE a = $10",
    ] {
        assert!(ErasureCascade::new(bad).is_err(), "{bad:?} must be refused");
    }
    for good in [
        "DELETE FROM t WHERE a = $1",
        "DELETE FROM t WHERE natural_id = $2",
        "DELETE FROM t WHERE a = $1 OR (natural_id = $2 AND namespace = $3)",
    ] {
        assert!(
            ErasureCascade::new(good).is_ok(),
            "{good:?} addresses the subject"
        );
    }
    let ok = ErasureCascade::new("DELETE FROM t WHERE a = $1;").expect("one trailing ; is fine");
    assert_eq!(ok.statement(), "DELETE FROM t WHERE a = $1");
}

#[tokio::test]
async fn a_cascade_reaches_rows_keyed_by_the_natural_identifier() {
    // An application keys its own rows by what it knows — the tenant and the
    // MaLo — not by the pseudonym the store minted. Bound only the reference,
    // a cascade cannot address them, and the erasure reports success while the
    // rows that identify the person survive. `$2` is the identifier the
    // mapping held, so the rows go in the transaction that destroys it; the
    // same MaLo under another tenant is another person's and stays.
    let (pool, database) = pool().await;
    sqlx::query("CREATE TABLE corrections (tenant TEXT, malo_id TEXT, reason TEXT)")
        .execute(&pool)
        .await
        .expect("a stand-in for the application's own table");
    for tenant in ["tenant-a", "tenant-b"] {
        sqlx::query("INSERT INTO corrections VALUES ($1, '41373559241', 'meter exchange')")
            .bind(tenant)
            .execute(&pool)
            .await
            .expect("row");
    }

    let registry = SubjectRegistry::new(database).with_cascade(
        ErasureCascade::new(
            "DELETE FROM corrections \
              WHERE tenant = split_part($2, ':', 1) AND malo_id = split_part($2, ':', 2)",
        )
        .expect("shape"),
    );
    registry.create_tables().await.expect("tables");
    let subject = registry
        .register("tenant-a:41373559241", IN_2026, Sparte::Strom)
        .await
        .expect("register");

    registry
        .erase(&subject, "Art. 17 request", "dpo", ts("2026-07-28T09:00Z"))
        .await
        .expect("erase");

    let left: Vec<String> = sqlx::query_scalar("SELECT tenant FROM corrections ORDER BY tenant")
        .fetch_all(&pool)
        .await
        .expect("rows");
    assert_eq!(
        left,
        ["tenant-b"],
        "the erased tenant's rows go, the other's stay"
    );
}

#[tokio::test]
async fn an_erasure_receipt_commits_with_the_unlinking_or_neither_does() {
    // A receipt and a rewrite that run after the registry's commit leave a
    // window where the mapping is gone and the application still names the
    // person, or the receipt claims an erasure that did not happen. Run in the
    // registry's transaction, they are durable with the unlinking or not at
    // all, and the rewrite can use the reference the erasure just retired.
    let (pool, database) = pool().await;
    for ddl in [
        "CREATE TABLE belege (malo_id TEXT NOT NULL)",
        "CREATE TABLE receipts (ticket TEXT NOT NULL CHECK (ticket <> 'reject'), epochs BIGINT)",
    ] {
        sqlx::query(ddl)
            .execute(&pool)
            .await
            .expect("the application's own tables");
    }
    sqlx::query("INSERT INTO belege VALUES ('41373559241'), ('41373559241')")
        .execute(&pool)
        .await
        .expect("rows");
    let registry = SubjectRegistry::new(database);
    registry.create_tables().await.expect("tables");
    let subject = registry
        .register("41373559241", IN_2026, Sparte::Strom)
        .await
        .expect("register");
    let erase = |ticket: &'static str| {
        let registry = registry.clone();
        async move {
            registry
                .erase_all_with(
                    "41373559241",
                    "Art. 17 request",
                    "dpo",
                    ts("2026-07-28T09:00Z"),
                    |records| {
                        let pseudonym = records.last().and_then(|r| r.subject.as_ref());
                        Ok(vec![
                            ApplicationStatement::new(
                                "UPDATE belege SET malo_id = $2 WHERE malo_id = $1",
                            )?
                            .bind("41373559241")
                            .bind(pseudonym.map(|s| s.as_str().to_owned())),
                            ApplicationStatement::new("INSERT INTO receipts VALUES ($1, $2)")?
                                .bind(ticket)
                                .bind(records.len() as i64),
                        ])
                    },
                )
                .await
        }
    };
    let belege = || async {
        sqlx::query_scalar::<_, String>("SELECT malo_id FROM belege")
            .fetch_all(&pool)
            .await
            .expect("belege")
    };
    let receipts = || async {
        sqlx::query_scalar::<_, String>("SELECT ticket FROM receipts")
            .fetch_all(&pool)
            .await
            .expect("receipts")
    };

    let error = erase("reject").await.expect_err("the receipt is refused");
    assert!(error.to_string().contains("nothing was written"), "{error}");
    assert_eq!(belege().await, ["41373559241", "41373559241"]);
    assert!(receipts().await.is_empty());
    assert_eq!(
        registry
            .lookup("41373559241", IN_2026, Sparte::Strom)
            .await
            .expect("lookup"),
        Some(subject.clone()),
        "the mapping survives a failed receipt, so the request can be repeated"
    );

    let records = erase("T-1").await.expect("erase");
    assert_eq!(records.len(), 1);
    assert_eq!(belege().await, [subject.as_str(), subject.as_str()]);
    assert_eq!(receipts().await, ["T-1"]);
    assert_eq!(
        registry
            .lookup("41373559241", IN_2026, Sparte::Strom)
            .await
            .expect("lookup"),
        None
    );
}

#[tokio::test]
async fn a_gas_reference_is_minted_for_the_year_its_readings_are_balanced_in() {
    // The bug this parameter closes. `2026-01-01T00:00Z` is 01:00 on New Year's
    // Day in Berlin — 2026 on the wall clock, and still Gastag 2025-12-31, which
    // is the day the reading is settled and invoiced on.
    //
    // Mint from the local calendar year while the write path checks against the
    // balancing year, and for those six hours the only reference the public API
    // can produce for a gas reading is one the write refuses. Both sides read
    // `retention_epoch`, so they cannot drift apart.
    let r = registry().await;
    let at = ts("2026-01-01T00:00Z");

    let gas = r.register("customer-4821", at, Sparte::Gas).await.unwrap();
    let power = r
        .register("customer-4821", at, Sparte::Strom)
        .await
        .unwrap();

    assert_eq!(gas.epoch().unwrap(), 2025);
    assert_eq!(power.epoch().unwrap(), 2026);
    assert_ne!(gas, power, "two epochs, so two references");

    // And each is what its own commodity's lookup finds.
    assert_eq!(
        r.lookup("customer-4821", at, Sparte::Gas).await.unwrap(),
        Some(gas)
    );
    assert_eq!(
        r.lookup("customer-4821", at, Sparte::Strom).await.unwrap(),
        Some(power)
    );
}

#[tokio::test]
async fn every_epoch_of_an_identifier_can_be_enumerated() {
    // Without this a consumer has to guess a window and probe it year by year —
    // and a guess one year short reports a subject as fully erased while a
    // mapping survives.
    let r = registry().await;

    for year in [2022, 2024, 2026] {
        r.register_in_epoch("customer-4821", year).await.unwrap();
    }
    r.register_in_epoch("someone-else", 2023).await.unwrap();

    assert_eq!(
        r.epochs("customer-4821").await.unwrap(),
        vec![2022, 2024, 2026]
    );
    assert_eq!(r.epochs("never-seen").await.unwrap(), Vec::<i32>::new());

    let registrations = r.registrations("customer-4821").await.unwrap();
    assert_eq!(registrations.len(), 3);
    assert_eq!(registrations[0].epoch, 2022);
    assert_eq!(
        r.references("customer-4821").await.unwrap(),
        registrations
            .iter()
            .map(|reg| reg.subject.clone())
            .collect::<Vec<_>>()
    );

    // Erasing removes the epoch from the live picture rather than blanking it.
    r.erase(
        &registrations[1].subject,
        "DSAR-1",
        "privacy-team",
        ts("2026-07-28T09:00Z"),
    )
    .await
    .unwrap();
    assert!(
        r.epochs("customer-4821").await.unwrap().is_empty(),
        "erasing by reference reaches every epoch of the person"
    );
}

#[tokio::test]
async fn erase_all_names_the_identifier_a_request_names() {
    // An Article 17 request arrives with a customer number, never with the
    // opaque token the lake stores.
    let r = registry().await;

    for year in [2022, 2024, 2026] {
        r.register_in_epoch("customer-4821", year).await.unwrap();
    }
    let survivor = r.register_in_epoch("customer-9999", 2026).await.unwrap();

    let erased = r
        .erase_all(
            "customer-4821",
            "DSAR-2026-0042",
            "privacy-team",
            ts("2026-07-28T09:00Z"),
        )
        .await
        .unwrap();

    assert_eq!(erased.len(), 3, "one record per epoch: {erased:?}");
    assert_eq!(
        erased.iter().map(ErasureRecord::epoch).collect::<Vec<_>>(),
        vec![Some(2022), Some(2024), Some(2026)],
        "oldest first"
    );
    assert!(r.epochs("customer-4821").await.unwrap().is_empty());
    assert!(
        r.resolve(&survivor).await.unwrap().is_some(),
        "erasure is per identifier, not a mode"
    );
}

#[tokio::test]
async fn erase_all_suppresses_an_identifier_that_was_never_registered() {
    // A request may arrive before the ingest does. There is no linkage to
    // destroy, and the useful half of the request is the other one: do not
    // start.
    let r = suppressing().await;

    let recorded = r
        .erase_all(
            "customer-not-yet-here",
            "DSAR-2026-0100",
            "privacy-team",
            ts("2026-07-28T09:00Z"),
        )
        .await
        .unwrap();

    assert_eq!(recorded.len(), 1);
    assert!(
        recorded[0].subject.is_none(),
        "there was no reference to name: {recorded:?}"
    );
    assert!(r.is_suppressed("customer-not-yet-here").await.unwrap());
    assert!(
        r.register("customer-not-yet-here", IN_2026, Sparte::Strom)
            .await
            .is_err(),
        "the replay this exists to refuse"
    );

    // Idempotent: a repeated request must not grow the trail without bound.
    r.erase_all(
        "customer-not-yet-here",
        "DSAR-2026-0100",
        "privacy-team",
        ts("2026-07-29T09:00Z"),
    )
    .await
    .unwrap();
    assert_eq!(
        r.erasures(&ErasureQuery::new().limit(10))
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn erase_all_without_a_key_cannot_suppress_and_says_so_by_recording_nothing() {
    // The limitation `SubjectRegistry::new` documents, at the point it bites:
    // with no key there is nothing to recognise the identifier by later, so
    // there is nothing honest to record.
    let r = registry().await;

    let recorded = r
        .erase_all(
            "customer-not-yet-here",
            "DSAR-1",
            "privacy-team",
            ts("2026-07-28T09:00Z"),
        )
        .await
        .unwrap();

    assert!(recorded.is_empty(), "{recorded:?}");
    assert!(
        r.erasures(&ErasureQuery::new().limit(10))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn resolvable_answers_for_a_whole_batch_in_one_round_trip() {
    // The write path's check. It must not hand back the identifiers behind a
    // batch — it only needs to know which references are still usable.
    let r = registry().await;

    let live = r
        .register("customer-a", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    let dead = r
        .register("customer-b", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    r.erase(&dead, "DSAR-1", "privacy-team", ts("2026-07-28T09:00Z"))
        .await
        .unwrap();

    let asked = vec![
        live.as_str().to_string(),
        dead.as_str().to_string(),
        "s2026_deadbeefdeadbeefdeadbeefdeadbeef".to_string(),
    ];
    let found = r.resolvable(&asked).await.unwrap();

    assert!(found.contains(live.as_str()));
    assert!(!found.contains(dead.as_str()));
    assert!(!found.contains("s2026_deadbeefdeadbeefdeadbeefdeadbeef"));
    assert!(r.resolvable(&[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn erase_all_runs_the_cascade_for_every_epoch() {
    // The entry point a request actually names reaches every year's reference,
    // and the cascade with it: a row keyed by last year's reference is as
    // attributable as this year's.
    let (pool, database) = pool().await;
    sqlx::query("CREATE TABLE downstream (subject_ref TEXT PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("a stand-in for the application's own tables");
    let registry = SubjectRegistry::new(database).with_cascade(
        ErasureCascade::new("DELETE FROM downstream WHERE subject_ref = $1").expect("shape"),
    );
    registry.create_tables().await.expect("tables");

    let mut subjects = Vec::new();
    for when in [ts("2025-07-20T00:00Z"), IN_2026] {
        let subject = registry
            .register("DE-METER-1", when, Sparte::Strom)
            .await
            .expect("register");
        sqlx::query("INSERT INTO downstream (subject_ref) VALUES ($1)")
            .bind(subject.as_str())
            .execute(&pool)
            .await
            .expect("derived row");
        subjects.push(subject);
    }
    assert_ne!(subjects[0], subjects[1], "two epochs, two references");

    registry
        .erase_all(
            "DE-METER-1",
            "Art. 17 request",
            "dpo",
            ts("2026-07-28T09:00Z"),
        )
        .await
        .expect("erase");
    let survivors: i64 = sqlx::query_scalar("SELECT count(*) FROM downstream")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(survivors, 0, "every epoch's rows went with its mapping");
}

#[tokio::test]
async fn the_trail_says_which_duty_each_erasure_discharged() {
    // § 60 Abs. 6 and Article 17 are different duties with different legal
    // bases, and a regulator asks about them separately. `reason` is
    // caller-supplied free text, so without a trigger column the trail cannot
    // answer either question: a sweep that stopped running is invisible behind
    // the requests that kept arriving.
    let r = registry().await;

    let requested = r
        .register("customer-a", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    r.register_in_epoch("customer-b", 2019).await.unwrap();

    r.erase(
        &requested,
        "DSAR-2026-0042",
        "privacy-team",
        ts("2026-07-28T09:00Z"),
    )
    .await
    .unwrap();
    r.expire_epochs_before(
        ts("2023-01-01T00:00Z"),
        "§ 60 Abs. 6 MsbG",
        "retention-job",
        ts("2026-07-29T03:00Z"),
    )
    .await
    .unwrap();

    let all = r.erasures(&ErasureQuery::new()).await.unwrap();
    assert_eq!(all.len(), 2);

    let requests = r
        .erasures(&ErasureQuery::new().trigger(ErasureTrigger::Request))
        .await
        .unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].subject.as_ref(), Some(&requested));
    assert_eq!(requests[0].trigger, ErasureTrigger::Request);

    let sweeps = r
        .erasures(&ErasureQuery::new().trigger(ErasureTrigger::Retention))
        .await
        .unwrap();
    assert_eq!(sweeps.len(), 1);
    assert_eq!(sweeps[0].epoch(), Some(2019));
    assert_eq!(sweeps[0].trigger, ErasureTrigger::Retention);
}

#[tokio::test]
async fn the_trail_can_be_read_for_a_period() {
    // What an auditor asks for: a quarter, not "the most recent fifty".
    let r = registry().await;

    for (id, at) in [
        ("customer-a", ts("2026-06-30T23:00Z")),
        ("customer-b", ts("2026-07-01T00:00Z")),
        ("customer-c", ts("2026-09-30T23:59Z")),
        ("customer-d", ts("2026-10-01T00:00Z")),
    ] {
        let subject = r.register(id, IN_2026, Sparte::Strom).await.unwrap();
        r.erase(&subject, "DSAR", "privacy-team", at).await.unwrap();
    }

    let q3 = r
        .erasures(
            &ErasureQuery::new()
                .since(ts("2026-07-01T00:00Z"))
                .until(ts("2026-10-01T00:00Z")),
        )
        .await
        .unwrap();

    assert_eq!(q3.len(), 2, "half-open, so both boundaries land outside");
    assert_eq!(q3[0].erased_at, ts("2026-09-30T23:59Z"));
    assert_eq!(q3[1].erased_at, ts("2026-07-01T00:00Z"));

    // A period stated backwards selects nothing, which reads as "nothing was
    // erased" — the one answer an audit query must not give by accident.
    assert!(
        r.erasures(
            &ErasureQuery::new()
                .since(ts("2026-10-01T00:00Z"))
                .until(ts("2026-07-01T00:00Z"))
        )
        .await
        .is_err()
    );
    assert!(r.erasures(&ErasureQuery::new().limit(0)).await.is_err());
}

#[tokio::test]
async fn lifting_a_suppression_is_itself_recorded() {
    // Lifting reverses a compliance decision. Left to a log line, a reviewer
    // would see an erasure and then a live registration for the same person,
    // with nothing in between to say who authorised it.
    let r = suppressing().await;

    let original = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    r.erase(&original, "DSAR-1", "privacy-team", ts("2026-07-01T09:00Z"))
        .await
        .unwrap();

    assert!(
        r.erasures(&ErasureQuery::new()).await.unwrap()[0]
            .lifted
            .is_none()
    );

    assert!(
        r.lift_suppression(
            "customer-4821",
            "erased in error, ticket OPS-77",
            "dpo",
            ts("2026-07-02T11:30Z"),
        )
        .await
        .unwrap()
    );

    let trail = r.erasures(&ErasureQuery::new()).await.unwrap();
    assert_eq!(trail.len(), 1, "the erasure row survives the lift");
    let lift = trail[0].lifted.as_ref().expect("the lift is on the record");
    assert_eq!(lift.at, ts("2026-07-02T11:30Z"));
    assert_eq!(lift.actor, "dpo");
    assert_eq!(lift.reason, "erased in error, ticket OPS-77");

    // And it still holds no natural identifier — the lift is audited, not the
    // subject.
    assert!(!format!("{:?}", trail[0]).contains("customer-4821"));

    // A second lift finds nothing left to clear.
    assert!(
        !r.lift_suppression("customer-4821", "again", "dpo", ts("2026-07-03T09:00Z"))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn a_retired_key_still_recognises_the_erasures_it_recorded() {
    // Rotation is additive because a tombstone cannot be re-keyed: it is
    // `HMAC(key, identifier)` and the identifier was destroyed in the same
    // transaction that wrote it. Keeping the old key in the ring is the whole of
    // what makes an erasure survive a rotation.
    const OLD_KEY: &[u8] = b"retired-suppression-key-32-bytes";
    const NEW_KEY: &[u8] = b"current-suppression-key-32-bytes";

    let (_, database) = pool().await;
    let old = SubjectRegistry::with_erasure_secret(database.clone(), OLD_KEY).expect("secret");
    old.create_tables().await.expect("tables");

    let subject = old
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    old.erase(
        &subject,
        "DSAR-2026-0042",
        "privacy-team",
        ts("2026-07-01T09:00Z"),
    )
    .await
    .unwrap();

    // Rotated: the new key writes, the old one is kept for reading.
    let rotated =
        SubjectRegistry::with_erasure_keys(database.clone(), &[NEW_KEY, OLD_KEY]).expect("ring");
    assert_eq!(rotated.erasure_key_count(), 2);
    assert!(rotated.is_suppressed("customer-4821").await.unwrap());
    assert!(
        rotated
            .register("customer-4821", IN_2026, Sparte::Strom)
            .await
            .is_err(),
        "an erasure recorded under the retired key must still refuse the replay"
    );

    // A subject erased *after* the rotation is tombstoned under the new key, so
    // the ring covers both generations at once.
    let later = rotated
        .register("customer-9999", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    rotated
        .erase(&later, "DSAR-2", "privacy-team", ts("2026-08-01T09:00Z"))
        .await
        .unwrap();
    assert!(rotated.is_suppressed("customer-9999").await.unwrap());

    // And lifting reaches a tombstone written under the retired key, so an
    // identifier is genuinely liftable rather than half-lifted.
    assert!(
        rotated
            .lift_suppression("customer-4821", "OPS-77", "dpo", ts("2026-08-02T09:00Z"))
            .await
            .unwrap()
    );
    assert!(!rotated.is_suppressed("customer-4821").await.unwrap());
}

#[tokio::test]
async fn dropping_the_old_key_on_rotation_re_opens_registration_and_says_so() {
    // Pinning the hazard rather than the feature, because it is the reason the
    // ring exists and the reason a retired key is kept rather than destroyed.
    //
    // The re-opening itself cannot be prevented: the tombstone is
    // `HMAC(key, identifier)` and the identifier died in the transaction that
    // wrote it, so without the key there is nothing to match against. What the
    // key's name buys is that the deployment is **told** — the tombstone is
    // still there and simply stops matching, which is otherwise
    // indistinguishable from a tombstone that does not apply.
    const OLD_KEY: &[u8] = b"retired-suppression-key-32-bytes";
    const NEW_KEY: &[u8] = b"current-suppression-key-32-bytes";

    let (_, database) = pool().await;
    let old = SubjectRegistry::with_erasure_secret(database.clone(), OLD_KEY).expect("secret");
    old.create_tables().await.expect("tables");

    let subject = old
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    old.erase(&subject, "DSAR-1", "privacy-team", ts("2026-07-01T09:00Z"))
        .await
        .unwrap();

    let replaced = SubjectRegistry::with_erasure_secret(database.clone(), NEW_KEY).expect("secret");

    let orphaned = replaced.orphaned_suppressions().await.expect("report");
    assert_eq!(orphaned.len(), 1, "one missing key: {orphaned:?}");
    assert_eq!(orphaned[0].suppressions, 1);
    assert!(
        !orphaned[0].key_id.is_empty(),
        "the report has to name the key an operator must put back"
    );

    assert!(!replaced.is_suppressed("customer-4821").await.unwrap());
    assert!(
        replaced
            .register("customer-4821", IN_2026, Sparte::Strom)
            .await
            .is_ok(),
        "the outcome a key ring prevents"
    );

    // Putting the key back is the whole repair, and the report is how an
    // operator knows it worked.
    let restored = SubjectRegistry::with_erasure_keys(database, &[NEW_KEY, OLD_KEY]).expect("ring");
    assert!(
        restored
            .orphaned_suppressions()
            .await
            .expect("report")
            .is_empty(),
        "a ring carrying every key that wrote must report nothing"
    );
}

#[tokio::test]
async fn a_lifted_suppression_is_not_reported_as_orphaned() {
    // The counterexample that stops the report from being an alarm nobody can
    // clear. Lifting drops the tag and its key name together, so a key retired
    // after everything it wrote was lifted leaves nothing behind — and a report
    // that fired anyway would tell an operator to restore a key that protects
    // nobody.
    const OLD_KEY: &[u8] = b"retired-suppression-key-32-bytes";
    const NEW_KEY: &[u8] = b"current-suppression-key-32-bytes";

    let (_, database) = pool().await;
    let old = SubjectRegistry::with_erasure_secret(database.clone(), OLD_KEY).expect("secret");
    old.create_tables().await.expect("tables");

    let subject = old
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    old.erase(&subject, "DSAR-1", "privacy-team", ts("2026-07-01T09:00Z"))
        .await
        .unwrap();
    assert!(
        old.lift_suppression("customer-4821", "OPS-9", "dpo", ts("2026-07-02T09:00Z"))
            .await
            .unwrap()
    );

    let replaced = SubjectRegistry::with_erasure_secret(database, NEW_KEY).expect("secret");
    assert!(
        replaced
            .orphaned_suppressions()
            .await
            .expect("report")
            .is_empty(),
        "a lifted suppression depends on no key and must not be reported"
    );
}

#[tokio::test]
async fn a_registry_that_lost_its_only_key_reports_every_live_suppression() {
    // A lost erasure secret by the shortest road: gone rather than mis-rotated. The
    // registry has no ring, so it cannot check anything — and that is exactly
    // when the trail's own record of which key wrote what is the only thing
    // that can speak.
    let (_, database) = pool().await;
    let keyed = SubjectRegistry::with_erasure_secret(database.clone(), SECRET).expect("secret");
    keyed.create_tables().await.expect("tables");

    for id in ["customer-1", "customer-2"] {
        let subject = keyed.register(id, IN_2026, Sparte::Strom).await.unwrap();
        keyed
            .erase(&subject, "DSAR", "privacy-team", ts("2026-07-01T09:00Z"))
            .await
            .unwrap();
    }

    let keyless = SubjectRegistry::new(database);
    let orphaned = keyless.orphaned_suppressions().await.expect("report");
    assert_eq!(orphaned.len(), 1, "one key wrote them: {orphaned:?}");
    assert_eq!(orphaned[0].suppressions, 2);
}

#[tokio::test]
async fn a_tombstone_cannot_be_written_without_naming_its_key() {
    // The pair is the unit. A tag with no key name is unreportable — precisely
    // the state this column exists to remove — so the database refuses the row
    // rather than leaving a statement that forgot one to be found later by a
    // report that had quietly stopped being trustworthy.
    let (pool, database) = pool().await;
    let r = SubjectRegistry::with_erasure_secret(database.clone(), SECRET).expect("secret");
    r.create_tables().await.expect("tables");

    let half = sqlx::query(
        "INSERT INTO meterstore_erasures \
             (namespace, subject_ref, erased_at, reason, actor, trigger, natural_id_hmac, hmac_key_id) \
         VALUES ('default', $1, now(), 'r', 'a', 'request', $2, NULL)",
    )
    .bind("s2026_0123456789abcdef0123456789abcdef")
    .bind(vec![1u8; 32])
    .execute(&pool)
    .await;
    assert!(half.is_err(), "a tag with no key name must be refused");

    // And the whole pair goes in, so the constraint has not swallowed the
    // ordinary case.
    sqlx::query(
        "INSERT INTO meterstore_erasures \
             (namespace, subject_ref, erased_at, reason, actor, trigger, natural_id_hmac, hmac_key_id) \
         VALUES ('default', $1, now(), 'r', 'a', 'request', $2, $3)",
    )
    .bind("s2026_0123456789abcdef0123456789abcdef")
    .bind(vec![1u8; 32])
    .bind(vec![2u8; 8])
    .execute(&pool)
    .await
    .expect("a whole pair is ordinary");
}

#[tokio::test]
async fn the_mapping_row_cannot_disagree_with_the_reference_about_its_epoch() {
    // The epoch is written twice — as a column the sweep selects on, and inside
    // the reference the write path parses. A row where they disagreed would be
    // swept on one year while refusing readings from the other, and both halves
    // would look well formed.
    let (pool, database) = pool().await;
    let r = SubjectRegistry::new(database.clone());
    r.create_tables().await.expect("tables");

    let refused = sqlx::query(
        "INSERT INTO meterstore_subject_map (namespace, subject_ref, natural_id, epoch) \
         VALUES ('default', $1, $2, $3)",
    )
    .bind("s2026_0123456789abcdef0123456789abcdef")
    .bind("customer-4821")
    .bind(2022)
    .execute(&pool)
    .await;

    assert!(
        refused.is_err(),
        "a 2026 reference must not be stored against epoch 2022"
    );

    // And the agreeing row goes in, so the constraint has not swallowed the
    // ordinary case.
    sqlx::query(
        "INSERT INTO meterstore_subject_map (namespace, subject_ref, natural_id, epoch) \
         VALUES ('default', $1, $2, $3)",
    )
    .bind("s2022_0123456789abcdef0123456789abcdef")
    .bind("customer-4821")
    .bind(2022)
    .execute(&pool)
    .await
    .expect("an agreeing row");
}

#[tokio::test]
async fn incompatible_registry_setup_reports_missing_columns_and_protects_existing_state() {
    // Re-registration cannot reproduce the references held in existing readings.
    let (pool, database) = pool().await;
    sqlx::query(
        "CREATE TABLE meterstore_erasures (
             subject_ref TEXT PRIMARY KEY,
             erased_at   TIMESTAMPTZ NOT NULL,
             reason      TEXT NOT NULL,
             actor       TEXT NOT NULL
         )",
    )
    .execute(&pool)
    .await
    .expect("registry missing required columns");

    let err = SubjectRegistry::new(database)
        .create_tables()
        .await
        .expect_err("the drift must be reported at setup")
        .to_string();

    assert!(err.contains("meterstore_erasures"), "{err}");
    assert!(err.contains("trigger"), "{err}");
    assert!(err.contains("namespace"), "{err}");
    assert!(err.contains("Preserve existing mappings"), "{err}");
    assert!(!err.to_lowercase().contains("drop"), "{err}");
}

#[tokio::test]
async fn erasure_through_an_expired_reference_is_refused() {
    // A billing system kept the 2021 reference; the sweep expired 2021; an
    // Article 17 request arrives through it. The identifier behind it is gone by
    // design, so 2022 cannot be found through it — and reporting the request
    // honoured would leave 2022 attributable.
    let (_, database) = pool().await;
    let r = SubjectRegistry::new(database.clone());
    r.create_tables().await.expect("tables");
    let old = r.register_in_epoch("customer-4821", 2021).await.unwrap();
    let later = r.register_in_epoch("customer-4821", 2022).await.unwrap();
    r.expire_epochs_before(
        ts("2022-01-01T00:00Z"),
        "§ 60 Abs. 6 MsbG",
        "retention-job",
        ts("2026-07-29T03:00Z"),
    )
    .await
    .unwrap();
    let swept = r.erasures(&ErasureQuery::new()).await.unwrap();

    let err = r
        .erase(&old, "DSAR-2026-0042", "dpo", ts("2026-08-01T09:00Z"))
        .await
        .expect_err("an expired reference cannot reach its subject's other years");
    assert!(
        matches!(err, meterstore::Error::SubjectUnresolvable { .. }) && !err.is_retryable(),
        "{err:?}"
    );
    assert!(
        err.to_string().contains("erase_all"),
        "names the remedy: {err}"
    );

    // The refusal is not an erasure: the trail is the sweep's, and 2022 resolves.
    assert_eq!(r.erasures(&ErasureQuery::new()).await.unwrap(), swept);
    assert_eq!(
        r.resolve(&later).await.unwrap().as_deref(),
        Some("customer-4821")
    );

    // The remedy reaches it.
    r.erase_all(
        "customer-4821",
        "DSAR-2026-0042",
        "dpo",
        ts("2026-08-01T09:00Z"),
    )
    .await
    .expect("by identifier");
    assert_eq!(r.resolve(&later).await.unwrap(), None);
}

#[tokio::test]
async fn a_repeated_request_returns_the_record_the_trail_holds() {
    // The erasure happened at the first request; a repeat is recorded against
    // it, and what the call returns is the trail's row, not the repeat's
    // arguments.
    let r = suppressing().await;
    let subject = r
        .register("customer-4821", IN_2026, Sparte::Strom)
        .await
        .unwrap();
    r.erase(&subject, "DSAR-1", "dpo", ts("2026-07-28T09:00Z"))
        .await
        .unwrap();

    let repeat = r
        .erase(&subject, "DSAR-2", "someone-else", ts("2026-09-01T09:00Z"))
        .await
        .unwrap();
    let trail = r.erasures(&ErasureQuery::new()).await.unwrap();
    assert_eq!(repeat, trail, "the return value and the trail disagree");
    assert_eq!(repeat[0].erased_at, ts("2026-07-28T09:00Z"));
}

#[tokio::test]
async fn a_dead_reference_cannot_vouch_for_a_subject_registered_since() {
    // Erased, then registered again: the old reference names nobody, and the
    // person is linked under a new one. Answering a repeat with the old record
    // would report an Article 17 request honoured while they stay attributable.
    let keyless = registry().await;
    let keyed = suppressing().await;
    for (r, lift) in [(keyless, false), (keyed, true)] {
        let old = r
            .register("customer-4821", IN_2026, Sparte::Strom)
            .await
            .unwrap();
        r.erase(&old, "DSAR-1", "dpo", ts("2026-07-28T09:00Z"))
            .await
            .unwrap();
        if lift {
            r.lift_suppression(
                "customer-4821",
                "new contract",
                "dpo",
                ts("2026-08-01T09:00Z"),
            )
            .await
            .unwrap();
        }
        let new = r
            .register("customer-4821", IN_2026, Sparte::Strom)
            .await
            .unwrap();
        assert_ne!(old, new);

        let err = r
            .erase(&old, "DSAR-2", "dpo", ts("2026-09-01T09:00Z"))
            .await
            .expect_err("the old reference proves nothing about today");
        assert!(
            matches!(err, meterstore::Error::SubjectUnresolvable { .. }) && !err.is_retryable(),
            "{err:?}"
        );
        assert!(r.resolve(&new).await.unwrap().is_some());

        // The remedy the error names works.
        r.erase_all("customer-4821", "DSAR-2", "dpo", ts("2026-09-01T09:00Z"))
            .await
            .unwrap();
        assert!(r.resolve(&new).await.unwrap().is_none());
    }
}

#[tokio::test]
async fn namespaces_isolate_registry_operations() {
    let (sql, db) = pool().await;
    let base = SubjectRegistry::with_erasure_secret(db.clone(), SECRET).unwrap();
    base.create_tables().await.unwrap();
    for invalid in ["", " ", "north\0south", "north\n"] {
        assert!(base.clone().with_namespace(invalid).is_err());
    }
    let a = base.clone().with_namespace("north").unwrap();
    let b = base.clone().with_namespace("south").unwrap();
    let early = ts("2026-07-01T00:00Z");
    let late = ts("2026-08-01T00:00Z");
    let x = a.register_in_epoch("same", 2024).await.unwrap();
    let y = b.register_in_epoch("same", 2024).await.unwrap();
    assert_ne!(x, y);
    assert_eq!(a.resolve(&y).await.unwrap(), None);
    assert!(a.resolvable(&[y.as_str().into()]).await.unwrap().is_empty());
    assert_eq!(a.references("same").await.unwrap(), vec![x.clone()]);

    // A local request naming an unknown token cannot authorize a cascade.
    let guarded = a.clone().with_cascade(
        ErasureCascade::new("DELETE FROM missing_application_table WHERE subject_ref = $1")
            .unwrap(),
    );
    guarded.erase(&y, "foreign", "a", early).await.unwrap();
    assert!(!b.is_erased(&y).await.unwrap());
    assert_eq!(b.resolve(&y).await.unwrap().as_deref(), Some("same"));
    let swept = a
        .expire_epochs_before(early, "expiry", "a", early)
        .await
        .unwrap();
    assert_eq!(swept.mappings, 1);
    assert!(a.is_erased(&x).await.unwrap());
    let expiry = ErasureQuery::new().trigger(ErasureTrigger::Retention);
    assert_eq!(
        a.erasures(&expiry).await.unwrap()[0].subject.as_ref(),
        Some(&x)
    );
    assert!(b.erasures(&expiry).await.unwrap().is_empty());
    assert_eq!(b.epochs("same").await.unwrap(), vec![2024]);
    let row = b.erase(&y, "local", "b", late).await.unwrap();
    assert_eq!(row[0].reason, "local");
    assert_eq!(row[0].namespace, "south");
    assert!(!a.is_suppressed("same").await.unwrap());

    let first = a.erase_all("pending", "first", "a", early).await.unwrap();
    assert!(first[0].subject.is_none());
    assert!(!b.is_suppressed("pending").await.unwrap());
    b.erase_all("pending", "second", "b", late).await.unwrap();
    let tags: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT natural_id_hmac) FROM meterstore_erasures WHERE subject_ref IS NULL",
    )
    .fetch_one(&sql)
    .await
    .unwrap();
    assert_eq!(tags, 2);

    let new_key = [7u8; 32];
    let rotated = SubjectRegistry::with_erasure_keys(db.clone(), &[&new_key, SECRET])
        .unwrap()
        .with_namespace("north")
        .unwrap();
    let repeat = rotated
        .erase_all("pending", "repeat", "a", late)
        .await
        .unwrap();
    assert_eq!(repeat, first);
    let q = ErasureQuery::new()
        .trigger(ErasureTrigger::Request)
        .limit(1);
    assert_eq!(rotated.erasures(&q).await.unwrap(), first);
    assert!(base.erasures(&q).await.unwrap().is_empty());
    assert_eq!(b.erasures(&q).await.unwrap()[0].reason, "second");
    let missing = SubjectRegistry::new(db).with_namespace("north").unwrap();
    assert_eq!(
        missing.orphaned_suppressions().await.unwrap()[0].suppressions,
        1
    );
    assert!(
        rotated
            .lift_suppression("pending", "approved", "a", late)
            .await
            .unwrap()
    );
    assert!(missing.orphaned_suppressions().await.unwrap().is_empty());
    assert!(rotated.erasures(&q).await.unwrap()[0].lifted.is_some());
    assert!(b.erasures(&q).await.unwrap()[0].lifted.is_none());
    assert!(b.is_suppressed("pending").await.unwrap());
    let fresh = rotated.register_in_epoch("pending", 2026).await.unwrap();
    rotated.erase(&fresh, "rotated", "a", late).await.unwrap();
    assert_eq!(rotated.erasures(&q).await.unwrap()[0].reason, "rotated");
    assert_eq!(b.erasures(&q).await.unwrap()[0].reason, "second");
}

#[tokio::test]
async fn dedicated_schemas_each_have_an_independent_default_namespace() {
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .unwrap();
    let sql = PgPool::connect(&url).await.unwrap();
    sqlx::query("CREATE SCHEMA north")
        .execute(&sql)
        .await
        .unwrap();
    sqlx::query("CREATE SCHEMA south")
        .execute(&sql)
        .await
        .unwrap();
    let north = meterstore::Database::connect(&format!("{url}&options=-csearch_path%3Dnorth"))
        .await
        .unwrap();
    let south = meterstore::Database::connect(&format!("{url}&options=-csearch_path%3Dsouth"))
        .await
        .unwrap();
    let a = SubjectRegistry::with_erasure_secret(north, SECRET).unwrap();
    let b = SubjectRegistry::with_erasure_secret(south, SECRET).unwrap();
    a.create_tables().await.unwrap();
    b.create_tables().await.unwrap();
    let erased = a
        .erase_all("pending", "request", "north", IN_2026)
        .await
        .unwrap();
    assert_eq!(erased[0].namespace, "default");
    assert_eq!(a.erasures(&ErasureQuery::new()).await.unwrap(), erased);
    assert!(b.erasures(&ErasureQuery::new()).await.unwrap().is_empty());
    b.register_in_epoch("pending", 2026).await.unwrap();
    assert!(a.references("pending").await.unwrap().is_empty());
}

#[tokio::test]
async fn incomplete_audit_context_and_future_cutoffs_cannot_destroy_mappings() {
    let (_, db) = pool().await;
    let r = SubjectRegistry::with_erasure_secret(db, SECRET).unwrap();
    r.create_tables().await.unwrap();
    let now = ts("2026-07-01T00:00Z");
    let reference = r.register_in_epoch("protected", 2024).await.unwrap();
    for (reason, actor) in [("ticket", "  "), (" ", "job")] {
        assert!(
            r.expire_epochs_before(now, reason, actor, now)
                .await
                .is_err()
        );
        assert!(r.erase(&reference, reason, actor, now).await.is_err());
        assert!(r.erase_all("pending", reason, actor, now).await.is_err());
    }
    assert!(
        r.expire_epochs_before(ts("2027-01-01T00:00Z"), "expiry", "job", now)
            .await
            .is_err()
    );
    assert_eq!(
        r.resolve(&reference).await.unwrap().as_deref(),
        Some("protected")
    );
    assert!(r.erasures(&ErasureQuery::new()).await.unwrap().is_empty());
    r.erase_all("pending", "request", "dpo", now).await.unwrap();
    assert!(
        r.lift_suppression("pending", "ticket", " ", now)
            .await
            .is_err()
    );
    assert!(r.is_suppressed("pending").await.unwrap());
}

#[tokio::test]
async fn mapping_expiry_counts_only_the_selected_purpose_without_changing_it() {
    use meterstore::Retention;
    let (_, db) = pool().await;
    let base = SubjectRegistry::with_erasure_secret(db, SECRET).unwrap();
    base.create_tables().await.unwrap();
    let billing = base.clone().with_namespace("north-billing").unwrap();
    let service = base.with_namespace("north-service").unwrap();
    for r in [&billing, &service] {
        for year in [2022, 2023, 2024] {
            r.register_in_epoch("same", year).await.unwrap();
        }
    }
    let now = ts("2025-12-31T23:00Z");
    let short = Retention::CalendarYears(2).cutoff(now);
    let long = Retention::CalendarYears(3).cutoff(now);
    service
        .erase_all("pending", "request", "dpo", now)
        .await
        .unwrap();
    let preview = billing.preview_mapping_expiry(short).await.unwrap();
    assert_eq!(preview.namespace, "north-billing");
    assert_eq!(preview.cutoff, short);
    assert_eq!(preview.epochs, [(2022, 1), (2023, 1)].into());
    assert_eq!(preview.mappings(), 2);
    assert_eq!(
        billing.epochs("same").await.unwrap(),
        vec![2022, 2023, 2024]
    );
    assert!(
        billing
            .erasures(&ErasureQuery::new())
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        service
            .preview_mapping_expiry(long)
            .await
            .unwrap()
            .mappings(),
        1
    );
    let expired = billing
        .expire_epochs_before(short, "billing", "job", now)
        .await
        .unwrap();
    assert_eq!(expired.mappings, preview.mappings());
    assert_eq!(
        billing
            .preview_mapping_expiry(short)
            .await
            .unwrap()
            .mappings(),
        0
    );
    assert_eq!(
        service.epochs("same").await.unwrap(),
        vec![2022, 2023, 2024]
    );
    service
        .expire_epochs_before(long, "service", "job", now)
        .await
        .unwrap();
    assert_eq!(service.epochs("same").await.unwrap(), vec![2023, 2024]);
    assert_eq!(billing.epochs("same").await.unwrap(), vec![2024]);
    assert!(service.is_suppressed("pending").await.unwrap());
    assert!(!billing.is_suppressed("pending").await.unwrap());
}
