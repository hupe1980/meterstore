+++
title = "Privacy and retention"
description = "Scope the subject registry by tenant, preview mapping expiry and audit erasures. Stored readings retain their MaLo identifier."
weight = 11

[extra]
seo_title = "Privacy and retention: § 60 MsbG and GDPR erasure"
+++

## Is a load profile personal data?

A load profile can reveal routines. A supplier may be able to join the
location identifier to a contract. Assess identifiability using the means
reasonably likely to be available to the controller or others
[GDPR Art. 4(1), Art. 4(5) and Recital 26](https://eur-lex.europa.eu/eli/reg/2016/679/oj/eng/).

## The statute points at deletion, not retention

[MsbG § 60 Abs. 6](https://www.gesetze-im-internet.de/messbg/__60.html)
requires the metering point operator to delete or anonymise personal metering
values when storage is no longer necessary for its tasks. The general upper
limit is three years from the end of the calendar year of collection. Account
for metrology requirements and any applicable Bundesnetzagentur determination
under § 47 Abs. 2 Nr. 13 or § 75. A ceiling gives no reason to keep data for
the entire period.

[MsbG § 52 Abs. 3 Satz 2](https://www.gesetze-im-internet.de/messbg/__52.html)
distinguishes anonymisation from pseudonymisation. A completed sweep proves
which registry links were removed. Your privacy owner must assess whether
the remaining data and downstream copies still permit identification.

## Pseudonymisation, not crypto-shredding

Crypto-shredding needs a key per data subject. Iceberg's envelope encryption
keys per *file*, which holds thousands of measuring points, and encrypting the
value column per subject destroys delta encoding, statistics and bloom filters.

The personal link is a mapping row in PostgreSQL. Removing it leaves the
subject reference, `malo_id`, timestamps and values in stored readings. Location
identifiers can also occur in file statistics. Restrict access to these
surfaces independently of registry access.

```rust
let readings = MeterStore::builder()
    .table(TableConfig::new("readings_versions").subject_column("subject_ref").build()?)
    .subject_registry(
        SubjectRegistry::with_erasure_secret(database.clone(), &secret)?
            .with_namespace("north")?
            // The application's own rows go with the mapping, in its transaction.
            .with_cascade(ErasureCascade::new("DELETE FROM billing_periods WHERE subject_ref = $1")?),
    );
    // … hot, cold

let catalog = MeterCatalog::builder().table(readings).build().await?;

// An opaque reference, for the collection year these readings belong to.
let subject = catalog.register_subject("customer-4821", interval.from(), sparte).await?;

// Unlink all collection years in this namespace. Readings retain their MaLo.
catalog.erase_subject_by_id("customer-4821", "DSAR-2026-0042", "privacy-team", now).await?;
```

**The catalog owns the subject API** because its tables share a registry. A deployment with a single `MeterStore` reaches it through
`store.subject_registry()`.

| Property | How it is met |
|---|---|
| **Live mapping** | Erasure deletes the mapping row. Restoring a backup can reintroduce it. |
| **Audit** | The trail records time, trigger, actor and reason. Lifting suppression updates the record. Keep personal details out of free text. |
| **Scope** | A request unlinks every mapped year of one identifier in this namespace. Expiry selects whole years. |
| **Storage** | Unlinking changes PostgreSQL registry rows. It leaves Iceberg data files intact. |

Declare the reference as an attribute. Putting it in the merge key would
prevent a correction with a different reference from superseding a reading.
Tables sharing a namespace, natural identifier and collection year share
one mapping. Choose a subject that distinguishes successive occupants of
the same measuring point.

**References are checked for shape and refused when they are identifiers.**
`register_subject` draws 128 bits from the OS CSPRNG. `SubjectRef::new`, for a
deployment minting its own, requires `s<year>_<token>` with the year spelled
canonically and a token of 22–128 characters from `A-Z a-z 0-9 . _ -`, and refuses
a token that **parses** as a MaLo-ID, a Messlokation, an EIC or a BDEW code. It
cannot tell a keyed hash from an unkeyed one — `s2026_<sha256 of an email>` passes
and survives erasure as a re-identification path — so it does not certify that a
reference you minted is unlinkable.

## The unit of erasure is a collection year

§ 60 Abs. 6 runs on *"der jeweilige Messwert"* — **each value**, three years after
the end of the calendar year it was collected in. So a reference belongs to **one
collection year**, and the year is part of it: `s2026_9f3c…`. Two years give two
references, which the sweep expires independently:

```rust
let y2022 = catalog.register_subject("customer-4821", jan_2022, Sparte::Strom).await?;
let y2026 = catalog.register_subject("customer-4821", jan_2026, Sparte::Strom).await?;
assert_ne!(y2022, y2026);
```

**Pass an instant from the data, not `now()`.** A backfill of 2024 arriving today
must carry 2024's reference. A reference used on another year's readings is
refused at the write.

### The year is the one the readings are balanced in

`erasure::retention_epoch(at, sparte)` is the rule for both the mint and the
write's check: the year of the day a reading is **settled** on, which for gas is
the Gastag. A gas reading at `2026-01-01T00:00Z` is still Gastag 2025-12-31, epoch
2025, so a Gastag spanning New Year stays one series with one reference. A
delivery that crosses a balancing-year boundary is split at it.

The **sweep** compares the `epoch` integer against plain calendar years, the
direction that never keeps personal data past its ceiling.

### Answering a request that names a person

A DSAR names a customer number, a contract or an occupancy — never the opaque
token, never a year — so the identifier is an entry point of its own:

```rust
// What is still linked, if anything.
let years = catalog.subject_epochs("customer-4821").await?;   // e.g. [2024, 2025, 2026]

// Unlink every one of them, in every table.
let records = catalog
    .erase_subject_by_id("customer-4821", "DSAR-2026-0042", "privacy-team", now)
    .await?;
```

`erase_subject`, given a reference, resolves it to its identifier and destroys
**every** epoch behind it, one audit record per year. A reference whose year the
sweep has already expired is **refused** with `Error::SubjectUnresolvable` and
nothing is written — use `erase_subject_by_id`. A reference an earlier request
erased returns that record while its suppression is in force, because nobody can
have registered the identifier since. Without a suppression key, or after the
suppression was lifted, the person may be linked again under a new reference that
the old one cannot find, so the repeat is refused the same way.

**The receipt commits with the unlinking.** The application's own rows an
erasure rewrites, and the receipt it keeps, are evidence only if they cannot
exist without the unlinking. `erase_all_with` (and `erase_with`) hand the
records about to commit to a closure, and run the statements it returns in the
registry's transaction, after the unlinking and before the commit:

```rust
registry.erase_all_with("customer-4821", "DSAR-2026-0042", "privacy-team", now, |records| {
    let pseudonym = records.last().and_then(|r| r.subject.as_ref());
    Ok(vec![
        ApplicationStatement::new("UPDATE invoices SET customer = $2 WHERE customer = $1")?
            .bind("customer-4821")
            .bind(pseudonym.map(|s| s.as_str().to_owned())),
        ApplicationStatement::new("INSERT INTO dsar_receipts (ticket) VALUES ($1)")?
            .bind("DSAR-2026-0042"),
    ])
}).await?;
```

A failing statement commits nothing — the mapping is intact and the request can
be repeated. A rule with no per-request value belongs in a cascade below.

**A request may arrive before the delivery does.** With a suppression key, the
tombstone is written anyway and the later delivery is refused
(`ErasureRecord::subject` is `None`). Without a key, nothing is recorded and the
call returns empty.

## Tenants sharing a registry

Use a stable, non-personal namespace from trusted tenant configuration. Pass the
natural identifier unchanged. If both `north` and `south` register `customer-4821`
in the same year, each gets a different reference. Erasing it in `north` leaves
the mapping in `south` intact.

| Deployment | Registry configuration |
|---|---|
| Shared PostgreSQL tables | Give each tenant a distinct `privacy.registry_namespace` or call `with_namespace("north")?` on its registry. |
| Separate PostgreSQL schemas | Point each pool at its tenant's schema using a trusted search path. The default namespace works within each schema. |

Use one catalog and retention schedule per registry. In Rust, configure the
namespace, keys and cascades once, then pass `registry.clone()` to each builder.
The catalog and scheduled sweep reject independently constructed registries,
even if the names match. Two schemas can both contain a registry called
`default`. Settings shares the handle automatically.

Keep the name identical
across all writers, readers and key rotations. Changing it selects a separate
registry. The literal `default` sees only its own rows. Names are case-sensitive.

Every audit row carries `ErasureRecord::namespace`, even when `subject` is
`None`. History includes retention and lift details and remains readable without
the suppression keys. A repeat request for a suppressed identifier returns the
stored evidence. Only a live mapping in this namespace authorizes a cascade.

The application must authorize the namespace before selecting a registry.
This setting scopes registry operations. It grants no database permissions and
does not filter measurement queries or select a PostgreSQL schema.

## Keeping a subject erased

After erasure, **nothing distinguishes an erased identifier from one never seen**,
so a broker replaying a batch from before the erasure would register the
identifier again and rebuild the link. `with_erasure_secret` therefore records a
**keyed hash** of the namespace and erased identifier, and `register` refuses anything that
matches. Keyed, because identifiers come from small structured spaces an unkeyed
hash could be enumerated over. `SubjectRegistry::new` omits the secret, and replay
then defeats erasure — wrong for anything fed by a message broker.

Match `meterstore::Error::SubjectSuppressed` to discard a suppressed delivery.
The refusal is non-retryable and carries no subject data. Matching the error
from registration itself keeps the decision in the transaction that checks the
tombstone. A separate `is_suppressed` call can race with erasure.

`lift_subject_suppression` on the catalog (`lift_suppression` on the registry)
undoes an erasure carried out against the wrong subject: it allows registering
again under a new reference, restores no old link, and is itself audited —
`lifted_at`, `lifted_by` and `lift_reason`, returned as `ErasureRecord::lifted`.

`meterstore.registrations_suppressed` counts refused registrations. Zero is the
expected reading; each one is an upstream system replaying pre-erasure data.

### Rotating the key

The key must outlive every erasure and is not recoverable from the database;
losing it disables suppression for the subjects it covers, permanently. **A
tombstone can never be re-keyed** — the identifier was destroyed when it was
written — so the key is a **ring**: the first key writes, every key is checked,
and rotation is additive.

```toml
[privacy]
registry_namespace = "north"
erasure_secret = "${METERSTORE_ERASURE_SECRET}"                  # writes
retired_erasure_secrets = ["${METERSTORE_ERASURE_SECRET_2025}"]  # still read
```

A retired key stops writing but stays in the ring for as long as its erasures
must stay suppressed — indefinitely, for Art. 17 DSGVO. Retired keys meet the same
32-byte floor, and `retired_erasure_secrets` without an `erasure_secret` is
refused at startup.

**A ring missing a key says so.** Each tombstone records a `key_id` derived from
the key that wrote it, so a deployment is told at startup which key is missing and
how many live suppressions it stopped honouring:

```text
WARN the erasure key ring no longer carries the key these suppressions were
     written under, so the subjects they cover can be re-registered by a replay;
     put the key back, or stop the replay upstream
     key_id=3f1a9c04d7b25e68 suppressions=412
```

`MeterCatalog::orphaned_suppressions` (or `SubjectRegistry::orphaned_suppressions`)
answers the same on demand, for a health endpoint; put a candidate key back and
watch the count shrink to identify one. Lifted suppressions are never counted.

**In memory the key is redacted *and* wiped**: `Debug` prints only whether one is
configured, and every clone a derived session holds is zeroized on drop. That does
not reach the buffer you passed in, an environment variable, or `hmac`'s per-call
key schedule. Object-store credentials are redacted but **not** wiped, since the
object store's own client holds them for the life of the process; the platform
credential chain is what keeps a key out of the process.

## The duty on a clock

A request and a scheduled expiry have different effects. Preview the
configured namespace and inspect the counts before choosing a schedule.
In this example, the operator has approved a three-year mapping lifetime.

```rust
let policy = Retention::CalendarYears(3);
let preview = catalog.preview_mapping_expiry(policy.cutoff(now)).await?;
println!("{} mappings in {}", preview.mappings(), preview.namespace);
```

The preview groups eligible mappings by year in one statement. A mapping
represents one subject in one year. An unmapped suppression contributes zero.
The count can change before the sweep runs. To enable scheduled expiry, use
a nonblank policy reference and actor without personal details.

```rust
let handle = catalog.maintenance()
    .expire_mappings_after(policy, "billing-policy-3", "retention-job")
    .spawn();
```

| Policy | Eligible mappings |
|---|---|
| `CalendarYears(3)` | A 2025 mapping becomes eligible at midnight in Berlin on 1 January 2029. |
| `Rolling(30 days)` | Only years that ended at least 30 days ago. On 15 January 2028, all of 2027 remains. |

Expiry reads the registry independently of the measurement view. Each batch
commits its audit rows with the deletion. Rerun after interruption to finish
the remaining mappings. Expiry creates no suppression tombstones.

For a one-off sweep, supply a cutoff no later than the execution time.
The result counts mappings, years and committed batches.

```rust
let swept = catalog.expire_mappings_before(cutoff, "billing-policy-3", "retention-job", now).await?;
println!("{} linkages, epochs {:?}", swept.mappings, swept.epochs);
```

Deleting the mapping rewrites no byte of the lake; whether it suffices while
`malo_id` stays in clear is the question [above](#pseudonymisation-not-crypto-shredding).

## Configuring it

A table declaring a `subject_column` needs a registry; `MeterStore::builder`
refuses one without at `build`. A configuration file builds the registry itself,
so `[privacy]` supplies the keys and any cascades:

```toml
[privacy]
registry_namespace = "north"
erasure_secret = "${METERSTORE_ERASURE_SECRET}"   # ≥ 32 bytes; optional

[[tables]]
name = "readings_versions"
subject_column = "subject_ref"
```

`create_tables` rejects incompatible registry columns during setup.
`Settings::connect()` builds one registry for the configured namespace.
Declare dependent rows as cascades. Each request binds the erased reference
as `$1`, the natural identifier it mapped as `$2` and the namespace as `$3`; a
cascade addresses the subject through `$1` or `$2`, because one naming only the
namespace would reach every subject in it. A failing cascade rolls back the
erasure.

```toml
[privacy]
erasure_cascade = [
  "DELETE FROM billing_periods WHERE subject_ref = $1",
  # Rows the application keys by what it knows, registered as "tenant:malo".
  "DELETE FROM meter_read_corrections WHERE tenant = split_part($2, ':', 1) AND malo_id = split_part($2, ':', 2)",
]
```

An erasure is refused with the retryable `CorrectionUnsettled` while a correction
below the watermark has not settled its application rows for the subject: no
cascade reaches them yet. A maintenance cycle settles it; repeat the request then.

Expiry skips request cascades. Configure `erasure_secret` to suppress
re-registration and retain the keys needed to recognise existing tags.
A deployment with neither a subject column nor an existing subject map
has no registry.

`meterstore erasures` reads the audit trail from a shell; there is no
`meterstore erase` ([why](@/docs/cli.md#no-meterstore-erase)).

## The trail as evidence

Each row records the operation that produced it. The `request` and
`retention` triggers distinguish direct requests from expiry. The reason and
actor record the supplied context. The same trigger labels the
`meterstore.subjects_erased` counter.

The registry selects its own rows before ordering by time and applying the limit.
`ErasureQuery` can narrow that history to a period and a duty.

```rust
let q3 = catalog.erasures(
    &ErasureQuery::new()
        .since("2026-07-01T00:00Z".parse()?)
        .until("2026-10-01T00:00Z".parse()?)
        .trigger(ErasureTrigger::Retention)
        .limit(10_000),
).await?;
```

The period is half-open, so consecutive quarters tile. A backwards period or a
non-positive limit is **refused** rather than returning an empty result that reads
as *"nothing was erased"*.

## What it requires of the deployment

Choose subject granularity within each namespace. If two purposes require
different linkage lifetimes, give each its own namespace, catalog and schedule.
A shared mapping expires for every table using it.

### Review what survives unlinking

For each purpose, record the responsible owner, collection-year boundary,
retention decision, any hold and who can approve reopening a restored copy.
Use a synthetic subject for the exercise.

| Surface | Evidence to collect |
|---|---|
| Live registry | Resolve the reference before and after the request. Check the local audit and suppression policy, including a request without a mapping. |
| Readings and lake metadata | Inspect the MaLo, reference, timestamps, profile and file statistics. Check whether a contract or another dataset still identifies the person. |
| Cascades, logs and exports | Verify each dependent deletion. Review tickets, actors, query logs, exports and downstream copies for identifying fields. |
| Backups and replicas | Restore an isolated copy from before the request. Reconcile requests, lifts and key availability before allowing reads or replay. |

An audit row proves a registry operation. It cannot certify anonymity across
the systems that retain these other links.

## General security posture

| Concern | Approach |
|---|---|
| Credentials | Environment-variable interpolation; never logged, `Debug` redacts a connection URL to its scheme |
| SQL injection | Whitelisted expression grammar, typed parameter binding. Caller values are never concatenated into SQL; declared column names are restricted to plain identifiers, since an identifier cannot be parameterised |
| Caller-supplied SQL | `query`, `sql` and `stream` plan without running and refuse anything that is not a query. DataFusion's surface is wider than `SELECT`: `CREATE EXTERNAL TABLE … LOCATION` reads any path the process can, `COPY … TO` writes one, and an external table over the warehouse's Parquet walks past a scoped session because it never touches the provider that enforces the scope. See [Confining a session](@/docs/querying.md#confining-a-session) |
| Least privilege | No `SUPERUSER`. `CREATE` on the schema and on the database (for the trusted `btree_gist` extension), ownership of its own tables for `DETACH`/`DROP`, and `SELECT`/`INSERT`/`DELETE` on `meterstore_pins`, `USAGE` on its sequence and `SELECT` on `meterstore_reclaimed` for every role that queries — see [Requirements](@/docs/getting-started.md#requirements) |
| Transport | PostgreSQL connections opened from configuration are **verified TLS by default** (`sslmode=verify-full`); the silently-falling-back modes are refused, and plaintext needs `sslmode=disable` written out — see [encrypted connections](@/docs/configuration.md#encrypted-connections). REST catalogue requests require HTTPS. Object storage is reached over the scheme its URI names |
| At rest | Object-store SSE. Per-subject encryption is deliberately not used |
| Serving surfaces | Read-only — the endpoints refuse mutating calls *and* the query path refuses non-query statements — and both hand back a service rather than binding a port, so authentication is yours to supply |
| Supply chain | `cargo-deny` in CI with a pinned lockfile. Every licence and advisory exception carries a written reason and a revisit condition |

Report a vulnerability privately through
[GitHub security advisories](https://github.com/hupe1980/meterstore/security/advisories/new),
never as a public issue; the [security policy](https://github.com/hupe1980/meterstore/blob/main/SECURITY.md)
states the supported versions and the scope.

Nothing here is legal advice. Deployments take their own.
