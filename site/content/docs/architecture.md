+++
title = "Architecture"
description = "MeterStore splits SQL queries at a tiering watermark. Iceberg commits the archived readings and their boundary in one snapshot."
weight = 2

[extra]
seo_title = "Architecture: the tiering watermark and crash-safe archival"
+++

## The boundary is a timestamp

```text
  MeterInterval::from() ──────────────────────────────────▶

  │◀──── Iceberg (cold, settled) ────▶│
                                      │◀── Postgres (hot) ──▶│
  epoch                       tiering_watermark            now
```

For a query planned at watermark `W`, Iceberg supplies starts before `W`
and PostgreSQL supplies starts at or after `W`. The two ranges combine
with `UNION ALL`. Detached partitions stay available to pinned readers.
Version resolution handles corrections within each range.

## The watermark rides inside the snapshot

The classic tiering bug is purging the source before the destination is durable.
MeterStore closes that window by storing the watermark in the Iceberg **snapshot
summary**:

```rust
let action = txn.fast_append()
    .add_data_files(data_files)
    .set_snapshot_properties(HashMap::from([
        ("meterstore.tiering_watermark".into(), watermark.to_property()),
        ("meterstore.archived_range".into(),    window.to_property()),
        ("meterstore.row_count".into(),         rows.to_string()),
    ]));

action.apply(txn)?.commit(catalog).await?;
```

Iceberg commits are a compare-and-swap on the catalogue's metadata pointer, so
data and watermark become durable together or not at all, with no external
checkpoint store to fall out of sync. Recovery reads the watermark from the
current snapshot and resumes; a crash mid-archival re-archives a range that was
never purged.

### Library commit retry is disabled

`iceberg-rust` retries a conflicting commit by **re-applying the same action**,
snapshot summary included. A late correction losing a race to an archival commit
would then silently republish its older watermark over intervals PostgreSQL had
already purged. MeterStore sets `commit.retry.num-retries = 0` on the table and
owns the loop, re-deriving the summary and the monotonicity check from the
refreshed base on every attempt.

## Archival, in order

```text
  read watermark W
  → target the closed partition covering [W, W + step)
  → DETACH PARTITION            (O(1); invisible to writers, readable by us)
  → SELECT … ORDER BY cursor    (streamed, keyset-paged)
  → write Parquet, commit Iceberg with watermark = W + step
  → leave the partition detached
  → assert the invariant

  …and on a later cycle, once no plan can still need it:
  → DROP TABLE partition        (O(1), no dead tuples)
```

Every step of that ordering is load-bearing:

- **Only closed partitions are archived.** Never up to `now()` — late data for
  the current window would land below the watermark. The horizon lags wall clock
  by `settlement_lag` (default 7 days), which must exceed the market's normal
  correction window.
- **Detach before scanning**, so no row can be inserted into a partition that is
  mid-archival. Invisible to *writers* — never to readers: the watermark is
  published by the cold commit, so throughout the scan the range still belongs to
  the hot tier and a query must still find those rows. It does, because the hot
  scan never reads the parent table — see below.
- **Commit cold, and do not drop hot.** The reverse ordering loses data
  permanently; dropping *immediately after* loses it from any query already in
  flight — see [the reader grace](#the-reader-grace).
- **Purge is `DROP TABLE`.** `DELETE` of 9.6 M rows a day means dead tuples, WAL
  amplification, index bloat and autovacuum storms.
- **Rows stream, never materialise.** Peak memory is the chunk size.

### The hot scan reads partitions, not the parent {#partition-wise-scanning}

A detached partition keeps its name and rows; only its parentage changes. So the
hot tier is scanned by enumerating its partitions and reading each **by name**.
Scanning the parent and adding whatever is detached would be two reads of one
catalogue, and a detach landing between them would silently drop a whole window.

A partition created after the enumeration is not scanned: it can only hold rows
written after the query was entitled to see them. Each partition's upper bound is
the *next partition's start* rather than the configured step, so a gap left by an
idle stretch over-estimates its reach. Over-inclusion costs a scan that returns
nothing; under-inclusion loses rows.

### The reader grace {#the-reader-grace}

A query decides its tier split from the watermark it reads when **planned**, and
reads the tiers when it **executes**. Archival between the two moves a window
across a boundary the plan has already committed to:

```text
  t0  plan at watermark W          → Postgres: [W, …)   Iceberg: […, W)
  t1  archival commits [W, W+1d)     watermark := W+1d
  t2  execute                      → the day is in neither half
```

So the purge is **deferred**. The partition stays detached after its commit —
invisible to writers, excluded by predicate from every plan made after the
advance, still read by any plan made before it — and a later cycle reclaims it
once two conditions hold: the commit that moved the boundary is older than
`reader_grace`, **and** no live plan is registered below the window.

```toml
[tables.archival]
reader_grace = "1h"    # hysteresis, kept whatever anybody is reading
max_pin_age  = "6h"    # above the longest query this deployment runs
```

The PostgreSQL hot tier registers a pin at planning time. Reclamation checks
pins in the transaction that drops a partition. A query that outlives its pin
can fail if the plan loses a required window. Set `max_pin_age` above the
longest query. A custom hot store without pin support relies on grace alone
and can silently omit a reclaimed window.

The grace is measured from `meterstore.archived_at` in the snapshot summary, not
Iceberg's commit timestamp. An interrupted run leaves exactly what a successful one
does, so recovery is the ordinary path. A cold store that cannot report snapshot
times cannot date an orphan, and gets no grace.

### Exactly one archiver per table

The detach window is only safe because one process owns it. `PostgresHot` holds
a session-scoped advisory lock as an RAII lease on a connection checked out for
the run, and unlocks explicitly on it. A lease dropped without that unlock — a
task aborted mid-run, a `timeout` around maintenance — still frees the lock when
its connection is checked in: every pool `Database` opens runs
`pg_advisory_unlock_all()` on release. The store opens its own pool for exactly
this reason; a pool built elsewhere could not be made to carry the hook.

Every replica can run the same schedule: one wins, the others report
`lease_contended` and stop. That is not a failure; alert on watermark lag, which
fires if *nobody* is winning.

Query processes take no lease, but they do write: every plan with a hot half
registers the boundary it was cut at in `meterstore_pins` and removes it when the
scan ends, so a querying role needs
[write grants there](@/docs/getting-started.md#requirements).

## The first run

A table with no snapshot has no watermark, which reads as the Unix epoch. So an
archival window whose partition does not exist extends to the next partition that
does, or to the archival horizon: one commit whatever the gap. The same rule
covers every later idle stretch — a commodity that stops reporting, a backfill
starting mid-history.

## Late corrections

A correction for an already-archived interval must **not** go to PostgreSQL,
where it would sit below the watermark and no query would see it.
`MeterStore::append` routes by `from` against the current watermark — the query
path's rule — and appends a below-watermark interval straight to Iceberg without
moving the boundary.

## Format version {#format-version}

MeterStore writes **Iceberg format v2** and verifies it at table creation. More
engines read v2 than v3, and an append-only table of microsecond timestamps has
no use for what v3 adds: deletion vectors, row lineage, nanosecond timestamps.

## Empty windows

A populated partition can be detached to stop writes. An empty stretch needs
a different guarantee. A late creator could otherwise insert a row after the
archiver lists partitions and before the Iceberg commit.

Each managed table has one row in `meterstore_creation`. Partition creation
holds a shared lock on that row through attachment. Before publishing a gap,
the archiver advances `closed_below` under an exclusive row update and checks
the entire proposed range again in a fresh PostgreSQL statement. An intervening
partition rolls the reservation back. The upper endpoint stays open.

PostgreSQL commits this short transaction before the remote request. The
reservation survives a lost lease or failed response. It governs **new
partitions only**. Reads use the committed Iceberg watermark and reclamation
still consults reader pins. All creators must use the managed path.
