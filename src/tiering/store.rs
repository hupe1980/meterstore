//! The two storage tiers, as traits.
//!
//! Both are defined here rather than beside their implementations so the
//! contract the archiver depends on is readable in one place — and so the
//! archiver can be tested against in-memory fakes without a database.

use async_trait::async_trait;
use jiff::Timestamp;

use futures::stream::BoxStream;

use crate::arrow::array::RecordBatch;
use crate::error::{Error, Result};
use crate::planner::TimeRange;
use crate::watermark::{ArchivalWindow, TieringWatermark};

/// A stream of record batches, owned so it can outlive the call that made it.
pub type BatchStream = BoxStream<'static, Result<RecordBatch>>;

/// Present an already-materialised set of batches as a stream.
///
/// For the paths where the rows genuinely are in memory — a correction batch
/// being appended, a test fixture — so that the streaming interface does not
/// force a second shape on callers that do not need one.
pub fn stream_of(batches: Vec<RecordBatch>) -> BatchStream {
    Box::pin(futures::stream::iter(batches.into_iter().map(Ok)))
}

/// What a chunked hot-tier scan needs to know about a table's shape.
///
/// The two halves travel together rather than as loose slices because they are
/// easy to transpose and the consequences differ: getting `extra` wrong drops
/// columns loudly, getting `merge_key` wrong drops **rows** silently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanSpec {
    /// The table's merge key.
    merge_key: Vec<String>,
    /// Deployment columns to select alongside the core schema.
    extra: Vec<String>,
    value_scale: i8,
    /// Rows per round trip, or `None` for the store's own default.
    chunk_rows: Option<usize>,
}

impl Default for ScanSpec {
    fn default() -> Self {
        Self::new(Vec::new(), Vec::new())
    }
}

impl ScanSpec {
    pub(crate) fn with_value_scale(mut self, scale: i8) -> Self {
        self.value_scale = scale;
        self
    }

    /// Scale of the native value in every returned Arrow batch.
    pub fn value_scale(&self) -> i8 {
        self.value_scale
    }

    /// A spec for a table with the given merge key and deployment columns.
    pub fn new(merge_key: Vec<String>, extra: Vec<String>) -> Self {
        Self {
            merge_key,
            extra,
            value_scale: crate::encode::schema::VALUE_SCALE,
            chunk_rows: None,
        }
    }

    /// Select one more deployment column, which the configuration no longer
    /// declares and the table still holds.
    pub(crate) fn with_extra_column(mut self, name: String) -> Self {
        if !self.extra.contains(&name) {
            self.extra.push(name);
        }
        self
    }

    /// Rows to fetch per round trip.
    ///
    /// **Rows, not measuring points.** An earlier setting bounded a chunk by
    /// `malo_id` range, which does not bound anything useful: meters differ by
    /// orders of magnitude in how much they report, so a fixed number of them is
    /// a variable amount of memory. A row count bounds the thing that actually
    /// has to fit.
    pub fn with_chunk_rows(mut self, rows: usize) -> Self {
        self.chunk_rows = Some(rows.max(1));
        self
    }

    /// The configured chunk size, if the caller set one.
    pub fn chunk_rows(&self) -> Option<usize> {
        self.chunk_rows
    }

    /// A spec for a table with no deployment columns.
    pub fn core() -> Self {
        Self::new(
            crate::encode::schema::MERGE_KEY
                .iter()
                .map(|s| (*s).to_string())
                .collect(),
            Vec::new(),
        )
    }

    /// The merge key.
    pub fn merge_key(&self) -> &[String] {
        &self.merge_key
    }

    /// The deployment columns to select.
    pub fn extra(&self) -> &[String] {
        &self.extra
    }

    /// The column tuple a chunked scan orders by and resumes from.
    ///
    /// Two properties, and the scan is wrong without either.
    ///
    /// **It must be unique per row.** A keyset cursor resumes at *strictly
    /// greater than* the last row it saw, so a chunk boundary landing inside a
    /// group of rows sharing the cursor silently discards the rest of that
    /// group. `(malo_id, from)` looks like a key and is not: the same measuring
    /// point and interval carries one row per OBIS channel, per identity column
    /// value, and per correction version. The hot table's primary key —
    /// the merge key plus `version` — is the narrowest tuple that is actually
    /// unique.
    ///
    /// **Its prefix must be the declared sort order.** Archived files carry
    /// `sorting_columns = (malo_id, from)` in the Parquet footer, and a
    /// reader is entitled to trust it. Ordering by `(malo_id, obis_code, from,
    /// …)` would still be unique but would make that declaration false, so the
    /// remaining key columns are appended *after* `(malo_id, from)` rather than
    /// interleaved with it.
    ///
    /// The two orderings agree only narrowly: PostgreSQL sorts `malo_id` under
    /// the database collation, Parquet declares byte order, and eleven ASCII
    /// digits are a set every collation orders identically. A text column that
    /// could hold anything else must stay *out* of the declared prefix — which is
    /// why an identity column joins the cursor after it, never inside it.
    pub fn cursor_columns(&self) -> Vec<String> {
        let mut columns: Vec<String> = crate::encode::schema::SORT_COLUMNS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        for column in &self.merge_key {
            if !columns.contains(column) {
                columns.push(column.clone());
            }
        }
        columns.push(crate::encode::schema::col::VERSION.to_string());
        columns
    }
}

/// How many partitions can still hold a row written now or later.
///
/// **This is the runway before inserts start failing**, and it has to be counted
/// from the partitions that exist rather than derived from configuration. A
/// figure computed as `settlement_lag + headroom / step` is a constant: it says
/// what the runway *should* be, is unaffected by an archiver that stopped
/// running, and can therefore never reach zero — which makes it worthless as the
/// leading indicator for the one failure that stops writes outright.
///
/// A partition starting at or after the aligned current instant can hold a row
/// with `from >= now`. Zero means the next insert has nowhere to land.
pub fn partitions_ahead(starts: &[Timestamp], now: Timestamp, step: jiff::SignedDuration) -> usize {
    // An instant that cannot be aligned is one no partition could ever hold, so
    // the honest count is zero — the same reading as "the frontier is exhausted",
    // which is what `partitions_ahead` is alerted on.
    let Ok(frontier) = crate::watermark::align_to_step(now, step) else {
        return 0;
    };
    starts.iter().filter(|start| **start >= frontier).count()
}

/// What the cold-tier writer needs to know before it sees any data.
///
/// A streaming write cannot look at the whole batch first, so anything the
/// Parquet writer must decide up front has to arrive separately.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WriteHints {
    /// Distinct `malo_id` values in what is about to be written.
    ///
    /// Sizes the bloom filter on the highest-leverage column of the cold
    /// one. `None` means unknown, and the writer falls back to a conservative
    /// default. Neither direction is a correctness matter — over-sizing costs
    /// metadata bytes, under-sizing costs false positives and therefore row
    /// groups read — which is why an estimate is acceptable here and a full
    /// materialisation to get an exact count would not be worth it.
    pub distinct_malo_ids: Option<u64>,
}

/// Identifies one time-range partition of the hot table.
///
/// Partitions are named from their lower bound, so the name is derivable from a
/// window and never needs to be looked up.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PartitionId {
    table: String,
    start: Timestamp,
}

/// `strftime` spelling of a partition's start, in UTC: `2026_07_20_0000`.
const PARTITION_SUFFIX: &str = "%Y_%m_%d_%H%M";

impl PartitionId {
    /// Build the identifier for the partition starting at `start`.
    pub fn new(table: impl Into<String>, start: Timestamp) -> Self {
        Self {
            table: table.into(),
            start,
        }
    }

    /// The partition covering a window's lower bound.
    pub fn for_window(table: impl Into<String>, window: ArchivalWindow) -> Self {
        Self::new(table, window.from())
    }

    /// The parent table.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// The partition's inclusive lower bound.
    pub fn start(&self) -> Timestamp {
        self.start
    }

    /// The partition's exclusive upper bound, given the granularity it was
    /// created at.
    ///
    /// The identifier records only the start, because that is what the relation
    /// name carries; the step comes from the table's configuration and is the
    /// same for every partition of it.
    pub fn end(&self, step: jiff::SignedDuration) -> Timestamp {
        self.start + step
    }

    /// Recover a partition identifier from a physical relation name.
    ///
    /// Inverse of [`PartitionId::relation_name`]. Used to rediscover partitions
    /// left behind by an interrupted run, where the only record of them is the
    /// catalog.
    pub fn from_relation_name(table: &str, relation: &str) -> Result<Self> {
        let suffix = relation
            .strip_prefix(table)
            .and_then(|r| r.strip_prefix('_'))
            .ok_or_else(|| {
                Error::decode(
                    "partition name",
                    format!("{relation:?} is not a partition of {table:?}"),
                )
            })?;
        let start = jiff::civil::DateTime::strptime(PARTITION_SUFFIX, suffix)
            .and_then(|at| jiff::tz::Offset::UTC.to_timestamp(at))
            .map_err(|e| Error::decode("partition name", format!("{suffix:?}: {e}")))?;
        Ok(Self {
            table: table.to_string(),
            start,
        })
    }

    /// The physical relation name, e.g. `readings_2026_07_20_0000`.
    ///
    /// Includes hour and minute so sub-daily partition steps do not collide.
    #[must_use]
    pub fn relation_name(&self) -> String {
        format!("{}_{}", self.table, self.start.strftime(PARTITION_SUFFIX))
    }
}

/// An exclusive claim on one table, for one purpose, held for the duration of a
/// run.
///
/// Two purposes take one: archiving ([`HotStore::try_archive_lease`]) and
/// appending a late correction to the cold tier
/// ([`HotStore::cold_append_lease`]). Both are states where a second writer
/// would produce rows nothing downstream could detect.
///
/// Held as a guard rather than checked as a flag, so the claim cannot outlive
/// the run that took it. Release is explicit because `Drop` cannot await; a
/// process that dies without releasing loses its session, and a session-scoped
/// lock dies with it.
#[async_trait]
pub trait TableLease: Send + Sync + std::fmt::Debug {
    /// Whether the guard excludes competing processes. A single-tier table
    /// requires this guarantee for cold replay checks.
    fn enforced(&self) -> bool {
        false
    }

    /// Give the claim up.
    async fn release(self: Box<Self>) -> Result<()>;
}

/// What [`HotStore::drop_partition`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reclamation {
    /// The partition is gone and `reclaimed_below` records it.
    Dropped,
    /// A live reader is pinned at or below this window, so the space stays.
    ///
    /// Not a failure and not a retry: the next cycle asks again, and the pin is
    /// either released or expired by then.
    HeldByReader,
}

/// A held reclamation floor, returned by [`HotStore::pin_reader`].
///
/// Opaque on purpose: the only thing a caller may do with it is hand it back to
/// [`HotStore::release_pin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaderPin(i64);

impl ReaderPin {
    /// Wrap a store-assigned identifier.
    pub const fn new(id: i64) -> Self {
        Self(id)
    }

    /// The store-assigned identifier.
    pub const fn id(self) -> i64 {
        self.0
    }
}

/// A cold write's application statements, recorded before its Iceberg commit.
///
/// PostgreSQL and Iceberg share no transaction, so a correction below the
/// watermark commits in two places. The intent is what makes that one outcome:
/// it is durable before the Iceberg commit, carries the commit id the snapshot
/// summary will hold, and is deleted in the transaction that runs the
/// statements. Whatever survives a crash is decided under the table's
/// cold-append lease by asking Iceberg whether `commit_id` landed.
///
/// `statements` and `outcome` are JSON documents this crate writes and reads;
/// a backend stores them as given.
#[derive(Clone, PartialEq, Eq)]
pub struct ColdIntent {
    /// The table the write is for.
    pub table: String,
    /// The `meterstore.commit_id` the Iceberg commit carries.
    pub commit_id: String,
    /// The snapshot the commit is conditional on: recovery looks for the commit
    /// between it and the head.
    pub base_snapshot: i64,
    /// The registry namespace of `subjects`.
    pub namespace: String,
    /// The subject references the correction's readings carry. An erasure looks
    /// here, because the statements hold rows its cascades cannot reach.
    pub subjects: Vec<String>,
    /// The application statements, as JSON.
    pub statements: String,
    /// The rows `meterstore_written` is filled from, as JSON.
    pub outcome: String,
}

/// Redacted: an intent carries the bound values of the application's
/// statements, which are as personal as the rows they write.
impl std::fmt::Debug for ColdIntent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ColdIntent")
            .field("table", &self.table)
            .field("commit_id", &self.commit_id)
            .field("base_snapshot", &self.base_snapshot)
            .finish_non_exhaustive()
    }
}

/// A cold write's statements, run and not yet committed.
///
/// Held open across the Iceberg commit, so a statement that fails refuses the
/// write before anything is published. Dropped without
/// [`commit`](Self::commit), it rolls back and leaves the intent for recovery.
#[async_trait]
pub trait StagedStatements: Send {
    /// Commit the statements, deleting the intent with them.
    async fn commit(self: Box<Self>) -> Result<()>;
}

/// Whether a cold commit is in the table's history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitLanding {
    /// A snapshot on the main branch carries the commit id.
    Landed,
    /// The head has moved past the base without it, so its condition no longer
    /// holds and it never will land.
    Absent,
    /// The head is still the base: the commit is not there, and a request the
    /// catalogue has yet to apply would still be admitted.
    Pending,
    /// The base snapshot is no longer reachable from the head — expired — so
    /// the history cannot answer.
    Unknown,
}

/// The hot tier: PostgreSQL, time-partitioned, holding `from >= watermark`.
#[async_trait]
pub trait HotStore: Send + Sync {
    /// Try to claim the right to archive `table`, without waiting.
    ///
    /// `Ok(None)` means another process holds the claim, which is an ordinary
    /// outcome for a scheduled job in a replicated deployment: the other process
    /// is doing the work, and this one should do nothing rather than block a
    /// worker or fail an alert.
    ///
    /// The default grants an **unenforced** lease and says so, because a store
    /// with no cross-process locking cannot honour the constraint — and quietly
    /// pretending to would be worse than a deployment that knows it runs one
    /// archiver. [`PostgresHot`] enforces it with a session-scoped advisory lock.
    ///
    /// [`PostgresHot`]: crate::hot::PostgresHot
    async fn try_archive_lease(&self, _table: &str) -> Result<Option<Box<dyn TableLease>>> {
        Ok(Some(Box::new(UnenforcedLease)))
    }

    /// Claim the right to append a late correction to `table`'s **cold** tier,
    /// waiting if another process holds it.
    ///
    /// The hot tier gets exclusion from its primary key. Iceberg has none, so
    /// two processes appending the same late correction both read no existing
    /// row, both write, and the reading is stored twice at one version —
    /// which version resolution cannot collapse, and which a historical scan
    /// then returns twice because the files provably hold a single version.
    ///
    /// **Waits**, unlike [`try_archive_lease`](Self::try_archive_lease): a
    /// second archiver has nothing to do, but a second correction has a write to
    /// land. The wait is bounded and late corrections are rare, so contention is
    /// brief.
    ///
    /// The default grants an **unenforced** lease and says so, for the same
    /// reason `try_archive_lease` does.
    async fn cold_append_lease(&self, _table: &str) -> Result<Box<dyn TableLease>> {
        Ok(Box::new(UnenforcedLease))
    }

    /// Record `intent` durably, then run its statements in a transaction that
    /// also deletes it, and return that transaction **uncommitted**.
    ///
    /// The caller commits to Iceberg and then commits the returned handle. A
    /// statement that fails here deletes the intent and fails the write before
    /// the Iceberg commit. The default refuses: a backend that cannot hold a
    /// transaction across the cold commit cannot run statements beside it.
    ///
    /// The intent is recorded while its subject references are held against
    /// erasure, so an erasure sees it or it finds the reference destroyed and
    /// is refused.
    async fn stage_cold_statements(
        &self,
        intent: &ColdIntent,
    ) -> Result<Box<dyn StagedStatements>> {
        Err(crate::Error::config(format!(
            "{} cannot run application statements beside a cold commit on this hot backend",
            intent.table
        )))
    }

    /// The intents of `table` that are still recorded, oldest first.
    async fn pending_intents(&self, _table: &str) -> Result<Vec<ColdIntent>> {
        Ok(Vec::new())
    }

    /// Run an intent's statements and delete it, in one transaction: its
    /// Iceberg commit landed.
    async fn complete_intent(&self, intent: &ColdIntent) -> Result<()> {
        Err(crate::Error::config(format!(
            "{} cannot complete a cold intent on this hot backend",
            intent.table
        )))
    }

    /// Delete an intent without running it: its Iceberg commit did not land.
    async fn abandon_intent(&self, _table: &str, _commit_id: &str) -> Result<()> {
        Ok(())
    }

    /// Ensure partitions exist from `from` through `until`.
    ///
    /// Called before writes, not only before archival: running out of
    /// pre-created partitions makes inserts fail outright.
    async fn ensure_partitions(
        &self,
        table: &str,
        from: Timestamp,
        until: Timestamp,
        step: jiff::SignedDuration,
    ) -> Result<Vec<PartitionId>>;

    /// Create the table, its primary key, and any deployment columns.
    ///
    /// The time model decides two pieces of DDL: whether `to` is
    /// `NOT NULL` with a forward check, and whether the partition carries the
    /// overlap exclusion. Instants cannot overlap, and a
    /// [`Point`](crate::config::TimeModel::Point) table has no span to check.
    async fn create_tables(&self, config: &crate::ValidatedTableConfig) -> Result<()>;

    /// Append rows to the live table.
    ///
    /// Every row must satisfy `from >= watermark`; the caller routes. Writing
    /// below the watermark would place a row in a tier no query reads it from,
    /// which is silent data loss rather than an error.
    ///
    /// `merge_key` must be the same key the table was created with — it is the
    /// conflict target that makes a redelivery idempotent, and a mismatch is
    /// rejected by the database rather than silently inserting a duplicate.
    async fn append(
        &self,
        table: &str,
        merge_key: &[String],
        batches: &[RecordBatch],
    ) -> Result<u64>;

    /// Scan the live table over a half-open interval range.
    ///
    /// Unlike [`HotStore::scan_detached`], this reads the attached table and is
    /// the path a query takes. `range` is the hot half of a tier split, so it
    /// never reaches below the watermark.
    ///
    /// Returns a **stream**, not a collection: a query may span the whole hot
    /// window, and materialising it before the first row reaches the engine
    /// would bound throughput by memory rather than by the query.
    async fn scan_range(
        &self,
        table: &str,
        range: TimeRange,
        spec: &ScanSpec,
    ) -> Result<BatchStream>;

    /// Whether a partition relation exists, attached or detached.
    async fn partition_exists(&self, partition: &PartitionId) -> Result<bool>;

    /// Every partition lower bound this store holds for `table`, ascending,
    /// attached or detached.
    ///
    /// The archiver uses it to step over a stretch that holds no partitions in
    /// **one** commit rather than one per window. That is not a micro-
    /// optimisation: a table that has never been archived reports the epoch
    /// watermark, so without it a fresh deployment commits one empty Iceberg
    /// snapshot per day since 1970 before it reaches any data.
    ///
    /// `None` means the store cannot enumerate them — deliberately distinct from
    /// `Some(vec![])`, which means it can and there are none. The archiver keeps
    /// the one-window-per-commit behaviour for the former and would otherwise
    /// read "no partitions anywhere" out of "cannot say".
    async fn partition_starts(&self, _table: &str) -> Result<Option<Vec<Timestamp>>> {
        Ok(None)
    }

    /// Atomically confirm the entire window is empty and prevent future
    /// partition creation there, including after lease loss. A failed cold
    /// publication retries with the reservation intact. This is solely a
    /// writer constraint. Readers follow the committed cold watermark.
    async fn reserve_empty(&self, _table: &str, _window: ArchivalWindow) -> Result<()> {
        Err(Error::config(
            "empty archival requires partition creation exclusion",
        ))
    }

    /// Detach a partition, making it invisible to writers while remaining
    /// readable by the caller.
    ///
    /// Detaching before the scan is what stops a row being inserted into a
    /// partition that is mid-archival.
    ///
    /// **Idempotent**, and that is a contract rather than a convenience: an
    /// already-detached partition is the state an interrupted archival leaves
    /// behind, so a run that could not detach one again could not resume. An
    /// implementation that refuses instead stalls archival for that table at the
    /// one crash point in the middle of the operation.
    async fn detach_partition(&self, partition: &PartitionId) -> Result<()>;

    /// Stream a detached partition's rows in the declared sort order.
    ///
    /// A **stream**, for the same reason `scan_range` is one and more urgently:
    /// a day at 100 k measuring points is ~9.6 M rows, and materialising a
    /// partition before writing any of it would make archival's peak memory
    /// proportional to the window rather than to the chunk size — which is the
    /// memory budget it would blow first.
    async fn scan_detached(&self, partition: &PartitionId, spec: &ScanSpec) -> Result<BatchStream>;

    /// Distinct `malo_id` values in a detached partition, if the store can say.
    ///
    /// Feeds [`WriteHints::distinct_malo_ids`]. `None` is a legitimate answer —
    /// the writer then picks a default — so a store that cannot answer cheaply
    /// should not guess.
    async fn distinct_malo_ids(&self, _partition: &PartitionId) -> Result<Option<u64>> {
        Ok(None)
    }

    /// Drop a detached partition, recording that its window is gone.
    ///
    /// This is the purge, and it must remain `DROP TABLE`: a row-wise `DELETE`
    /// at metering volume produces millions of dead tuples per day and the
    /// vacuum debt that follows.
    ///
    /// `reclaimed_below` is the window's exclusive upper bound, and the store
    /// must remember the highest it has seen, **durably and in the same
    /// transaction as the drop**. A scan is then able to tell the one state it
    /// otherwise cannot: a window with no partition because the space was taken
    /// back, against a window with no partition because nothing was ever written
    /// there. Both look identical to an enumeration, and only the first means a
    /// query is about to come back short.
    ///
    /// The caller supplies it because the bound is `partition.end(step)` and the
    /// step is the table's configuration, not this partition's.
    ///
    /// **The store decides, not the caller.** A reader that pinned a boundary at
    /// or below this window is still entitled to it, and the store is the only
    /// place where that question can be asked in the *same transaction* as the
    /// drop — so it is asked here and the answer is
    /// [`Reclamation::HeldByReader`], which is an ordinary outcome and not a
    /// failure. A store with no pin registry always drops.
    async fn drop_partition(
        &self,
        partition: &PartitionId,
        reclaimed_below: Timestamp,
    ) -> Result<Reclamation>;

    /// Hold the reclamation floor at `watermark` until the pin is released or
    /// `expires_at` passes.
    ///
    /// A query plans against a boundary and scans later — lazily, on first poll,
    /// which for a `UNION ALL` drained cold-side-first is however long the cold
    /// scan takes. Archival in between can take the partition the plan was
    /// entitled to. The wall-clock [`reader_grace`] is the *hysteresis* that
    /// keeps the reclaimer from thrashing; this is the **quiescence** beside it,
    /// and the two are a conjunction.
    ///
    /// Two properties an implementation must have, because they are what the
    /// systems that ship this get wrong:
    ///
    /// * **The pin and the drop must be one transaction's worth of apart.** A
    ///   pin the reclaimer cannot see while it decides protects nothing.
    /// * **Pins must expire.** `expires_at` is a cap, not a hint: without it one
    ///   crashed query holds a partition forever, which is a worse failure than
    ///   the one being fixed. Past it the floor advances and the over-running
    ///   query fails naming the window it lost, which is the loud failure this
    ///   crate prefers.
    ///
    /// The default grants **no** pin and says so with `None`, exactly as
    /// [`try_archive_lease`](Self::try_archive_lease) does: a store that cannot
    /// hold a floor must not pretend to, and the caller then has the grace alone.
    ///
    /// [`reader_grace`]: crate::config::TableConfig::reader_grace
    async fn pin_reader(
        &self,
        _table: &str,
        _watermark: Timestamp,
        _expires_at: Timestamp,
    ) -> Result<Option<ReaderPin>> {
        Ok(None)
    }

    /// Release a pin taken by [`pin_reader`](Self::pin_reader).
    ///
    /// Best-effort by construction — it runs from a `Drop`, and a query killed
    /// with its process never reaches it. That is what `expires_at` is for.
    /// Releasing an already-expired pin is not an error.
    async fn release_pin(&self, _pin: ReaderPin) -> Result<()> {
        Ok(())
    }

    /// The exclusive upper bound of everything this store has reclaimed for
    /// `table`, or `None` if it has reclaimed nothing.
    ///
    /// A store that cannot remember returns `None` and loses the detection, not
    /// the data.
    async fn reclaimed_below(&self, _table: &str) -> Result<Option<Timestamp>> {
        Ok(None)
    }

    /// Insert, and report what each row did to the value that was current.
    ///
    /// [`append`](Self::append) returns a count, which cannot distinguish a new
    /// reading from a correction from a backfill that changed nothing. A caller
    /// building an audit trail needs that distinction, and reading the prior
    /// state in a separate query races the write — wrong exactly when two
    /// corrections arrive together, which is when an audit trail matters.
    ///
    /// Implementations must take the prior state and the insert in **one
    /// transaction**, or the report is the race it exists to avoid.
    async fn append_reporting(
        &self,
        table: &str,
        merge_key: &[String],
        batches: &[RecordBatch],
    ) -> Result<Vec<crate::session::Displacement>>;

    /// Whether the hot table holds a column of this name.
    ///
    /// Archival asks before it scans a column only the cold table is known to
    /// have. The default says yes, which is right for a backend whose tiers
    /// always share one shape.
    async fn has_column(&self, _table: &str, _column: &str) -> Result<bool> {
        Ok(true)
    }

    /// Publish a single hot batch under a stable archive boundary.
    ///
    /// If any row lies below the cold watermark, return
    /// [`Error::BoundaryMoved`] before creating partitions or publishing rows.
    /// Otherwise ensure the partitions the rows need and publish the batch in one
    /// transaction, from whose first read to its commit archival cannot take a
    /// window it reaches; a window already taken is `BoundaryMoved` too. A write
    /// need not wait for the archival of a window it does not reach. Custom backends
    /// must implement this contract to accept authoritative hot writes. With
    /// expected predecessors, `expected[i]` is row `i`'s, and every row must be
    /// its predecessor's successor. Compare every row's current scoped version
    /// at the full key before publishing any, in the same transaction. An absent
    /// or different predecessor is a
    /// [`PredecessorMismatch`](Error::PredecessorMismatch) and publishes nothing.
    ///
    /// Run the statements of `rows` in that transaction after the readings and
    /// before the commit, holding its subject references against erasure; one
    /// that fails, or a reference that is gone, publishes nothing. A backend that
    /// cannot run them must refuse a non-empty list rather than commit without
    /// them.
    async fn append_single_tier(
        &self,
        config: &crate::ValidatedTableConfig,
        _batch: &RecordBatch,
        _cold: &dyn ColdStore,
        _expected: Option<&[crate::ScopedVersion]>,
        _rows: crate::ApplicationRows<'_>,
    ) -> Result<Vec<crate::session::Displacement>> {
        Err(crate::Error::config(format!(
            "{} requires single-tier appends, which this hot backend does not support",
            config.name()
        )))
    }

    /// Destroy the table and every partition of it.
    ///
    /// **This is not the purge.** [`drop_partition`](Self::drop_partition)
    /// reclaims space for rows already durable in the cold tier and destroys
    /// nothing. This destroys the hot half of a table outright, and is only
    /// correct as one step of decommissioning the whole table.
    ///
    /// Its bookkeeping goes with it — the reclaimed mark and any reader pins —
    /// because a table created again under the name would otherwise refuse
    /// every scan below a mark that describes rows it never held. Dropping what
    /// is already gone is not an error, so an interrupted purge can be re-run.
    async fn drop_table(&self, table: &str) -> Result<()>;

    /// Partitions that are detached but not yet dropped.
    ///
    /// Non-empty means a previous run died between the cold commit and the drop.
    /// The data is intact and invisible; the next run reclaims it.
    async fn orphaned_partitions(&self, table: &str) -> Result<Vec<PartitionId>>;

    /// Count rows the hot tier holds that belong to the cold one — those with
    /// `from < watermark`. Must be zero.
    ///
    /// **One direction, and that is the whole of what a hot store can answer.**
    /// The other half of the invariant — that every row at or above the watermark
    /// is here rather than in Iceberg — is not observable from this side: a hot
    /// store cannot see what the cold one holds. That half is established by the
    /// archiver's commit ordering instead, which never drops a partition until
    /// its rows are durable in the cold tier.
    async fn invariant_violations(&self, table: &str, watermark: TieringWatermark) -> Result<u64>;
}

/// The cold tier: Iceberg, holding `from < watermark`.
#[async_trait]
pub trait ColdStore: Send + Sync {
    /// Create the table with the deployment's declared extra columns.
    ///
    /// The configuration names the deployment's identity columns. The cold tier makes
    /// them the leading partition fields, so a tenant-scoped scan prunes at the
    /// manifest rather than by row filter.
    ///
    /// The maintenance policy is the contract this table should state in the
    /// format's own vocabulary, so a tool that never read this crate's
    /// documentation still honours it. A store with nowhere to put it ignores it
    /// — the contract is then a paragraph again, which is where it started.
    async fn create_tables(&self, config: &crate::ValidatedTableConfig) -> Result<()>;

    /// Destroy the table, its metadata and its data files.
    ///
    /// The only way this crate deletes stored readings. Everything else is
    /// append-only: a correction is a new version, erasure destroys a
    /// mapping rather than rows, and a hot partition drop reclaims space for
    /// rows that are already durable here.
    async fn purge_table(&self, table: &str) -> Result<()>;

    /// The durable watermark, read from the current snapshot's summary.
    ///
    /// Returns the epoch watermark when the table has no snapshots yet.
    async fn watermark(&self, table: &str) -> Result<TieringWatermark>;

    /// The archival step this table's committed windows were cut on.
    ///
    /// `None` when nothing records one — a table with no history, or a store
    /// that does not keep it. **Absent is not a mismatch**: the archiver
    /// establishes the step on the next commit rather than refusing, because a
    /// check that cannot run must not become a check that fails.
    async fn archival_step(&self, _table: &str) -> Result<Option<jiff::SignedDuration>> {
        Ok(None)
    }

    /// Append `batches` and advance the watermark, atomically.
    ///
    /// Atomicity is the whole contract: the rows and the watermark that
    /// describes them must become durable together, or a crash leaves a
    /// watermark claiming data that was never written.
    ///
    /// `now` is the caller's clock, recorded in the summary as
    /// [`ARCHIVED_AT_PROPERTY`](crate::watermark::ARCHIVED_AT_PROPERTY). It is
    /// what the reader grace is measured against, so that every archival
    /// decision reads the same clock rather than half of them reading Iceberg's.
    async fn append_and_commit(
        &self,
        table: &str,
        batches: BatchStream,
        hints: WriteHints,
        window: ArchivalWindow,
        step: jiff::SignedDuration,
        now: Timestamp,
    ) -> Result<CommitInfo>;

    /// Expire snapshots older than `retain_for`, keeping at least `retain_last`.
    async fn expire_snapshots(
        &self,
        table: &str,
        retain_for: jiff::SignedDuration,
        retain_last: usize,
        now: Timestamp,
    ) -> Result<usize>;

    /// Append rows without moving the watermark.
    ///
    /// Used for corrections to already-archived intervals, which cannot go to
    /// the hot tier without placing a row below the watermark.
    async fn append_only(
        &self,
        table: &str,
        batches: BatchStream,
        hints: WriteHints,
    ) -> Result<CommitInfo>;

    /// The current head of the table's main branch. A conditional correction
    /// reads this exact snapshot and commits only if it is still the head.
    async fn current_snapshot_id(&self, table: &str) -> Result<Option<i64>> {
        Err(Error::config(format!(
            "{table} does not support conditional cold writes"
        )))
    }

    /// Publish a correction only if `snapshot` remains the current head,
    /// stamping `commit_id` in the snapshot summary.
    /// A changed head returns [`Error::ConcurrentWrite`] without publication.
    async fn append_if_snapshot(
        &self,
        table: &str,
        _snapshot: i64,
        _commit_id: &str,
        _batches: BatchStream,
        _hints: WriteHints,
    ) -> Result<CommitInfo> {
        Err(Error::config(format!(
            "{table} does not support conditional cold writes"
        )))
    }

    /// Whether the commit stamped `commit_id` is on the main branch after
    /// `base`.
    async fn commit_landed(
        &self,
        table: &str,
        _base: i64,
        _commit_id: &str,
    ) -> Result<CommitLanding> {
        Err(Error::config(format!(
            "{table} cannot look a commit up by its id"
        )))
    }

    /// Put the tiering boundary back on the current snapshot.
    ///
    /// A commit from anything other than MeterStore — the out-of-band compaction
    /// this crate recommends — carries no watermark, so the boundary lookup has to
    /// walk back the parent chain to find one. That works, and it makes snapshot
    /// expiry dangerous: a hole anywhere in the chain strands the boundary and
    /// every query fails at once.
    ///
    /// Re-stamping republishes what the history already says, so it cannot move
    /// the boundary. `Ok(None)` when the current snapshot already carries it.
    /// The default is a no-op, for a store whose snapshots are not Iceberg's.
    async fn reassert_watermark(&self, _table: &str) -> Result<Option<CommitInfo>> {
        Ok(None)
    }

    /// Per-file statistics for the data files overlapping `range`.
    ///
    /// Feeds the decision to skip version resolution entirely, which needs two
    /// facts per file: the versions it holds, and the span of `from` it covers —
    /// files covering disjoint spans cannot share a merge key, so they are free
    /// to disagree about versions. See [`planner::version::plan`].
    ///
    /// The default is deliberately pessimistic — one file nothing is known about,
    /// which forces resolution — so a store that cannot supply statistics is slow
    /// rather than wrong.
    ///
    /// [`planner::version::plan`]: crate::planner::version::plan
    async fn version_stats(
        &self,
        _table: &str,
        _range: (Timestamp, Timestamp),
    ) -> Result<Vec<crate::planner::FileStats>> {
        Ok(vec![crate::planner::FileStats::unknown()])
    }

    /// A DataFusion provider pinned to a past state of the table.
    ///
    /// The read side of [`ReadMode::AsOf`]. The default **fails** rather than
    /// falling back to the current snapshot: a reproducible read that silently
    /// returns current data is worse than one that does not run, because the
    /// number it produces looks like a settlement rerun and is not one.
    ///
    /// [`ReadMode::AsOf`]: crate::planner::ReadMode::AsOf
    async fn snapshot_provider(
        &self,
        _table: &str,
        _at: crate::planner::SnapshotSelector,
    ) -> Result<std::sync::Arc<dyn datafusion::catalog::TableProvider>> {
        Err(Error::config(
            "this cold store cannot pin a past snapshot, so as-of reads are unavailable",
        ))
    }

    /// The snapshot `at` selects, and the tiering boundary it was read under.
    ///
    /// A snapshot whose history no longer states a boundary is refused: the
    /// boundary bounds an as-of scan, so a default one reads as an empty table.
    async fn pin(
        &self,
        _table: &str,
        _at: crate::planner::SnapshotSelector,
    ) -> Result<(i64, TieringWatermark)> {
        Err(Error::config(
            "this cold store cannot pin a past snapshot, so as-of reads are unavailable",
        ))
    }

    /// Snapshots MeterStore has committed, newest first.
    ///
    /// Exposed so an operator can find the snapshot a settlement ran against
    /// without reading Iceberg metadata by hand. Empty when the table has no
    /// history yet.
    async fn snapshots(&self, _table: &str) -> Result<Vec<SnapshotInfo>> {
        Ok(Vec::new())
    }

    /// The schema the cold table actually has, if it can be read.
    ///
    /// `None` means the store cannot report one, in which case the schema check
    /// is skipped rather than assumed to pass.
    async fn stored_schema(
        &self,
        _table: &str,
    ) -> Result<Option<crate::arrow::datatypes::SchemaRef>> {
        Ok(None)
    }

    /// Whether there is a warehouse to archive into.
    ///
    /// `false` only for [`NoWarehouse`](crate::cold::NoWarehouse), a deployment
    /// running on PostgreSQL alone. Archival and maintenance ask this before
    /// they take a lease, detach a partition or commit, and refuse: a window
    /// detached for a commit that cannot happen is a window no query reads.
    fn has_warehouse(&self) -> bool {
        true
    }
}

/// The lease a store with no cross-process locking can offer.
///
/// Named for what it is. A deployment running one writer per table is fine with
/// it; one running several against a store that cannot lock has a correctness
/// problem no lease type can fix.
#[derive(Debug)]
pub struct UnenforcedLease;

#[async_trait]
impl TableLease for UnenforcedLease {
    async fn release(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

/// One committed state of the cold table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotInfo {
    /// Iceberg snapshot id — the exact selector for a reproducible read.
    pub snapshot_id: i64,
    /// When the commit landed.
    pub committed_at: Timestamp,
    /// The tiering watermark this snapshot published, if it carries one.
    ///
    /// `None` for a snapshot written by something other than MeterStore — an
    /// out-of-band compaction, say. Those are legitimate and readable; they just
    /// do not move the tier boundary.
    pub watermark: Option<TieringWatermark>,
    /// When *this crate* committed it, on the clock the caller supplied.
    ///
    /// Distinct from [`committed_at`](Self::committed_at), which is Iceberg's
    /// own timestamp and therefore a different clock. `None` for a foreign
    /// commit, and for a store that does not record one.
    pub archived_at: Option<Timestamp>,
    /// Rows the commit added, as recorded in its summary.
    pub rows: Option<u64>,
}

/// Shared ownership of a hot store is a normal need: the archiver takes one
/// while the application keeps writing through another handle.
#[async_trait]
impl<T: HotStore + ?Sized> HotStore for std::sync::Arc<T> {
    async fn try_archive_lease(&self, table: &str) -> Result<Option<Box<dyn TableLease>>> {
        (**self).try_archive_lease(table).await
    }

    async fn cold_append_lease(&self, table: &str) -> Result<Box<dyn TableLease>> {
        (**self).cold_append_lease(table).await
    }

    async fn stage_cold_statements(
        &self,
        intent: &ColdIntent,
    ) -> Result<Box<dyn StagedStatements>> {
        (**self).stage_cold_statements(intent).await
    }

    async fn pending_intents(&self, table: &str) -> Result<Vec<ColdIntent>> {
        (**self).pending_intents(table).await
    }

    async fn complete_intent(&self, intent: &ColdIntent) -> Result<()> {
        (**self).complete_intent(intent).await
    }

    async fn abandon_intent(&self, table: &str, commit_id: &str) -> Result<()> {
        (**self).abandon_intent(table, commit_id).await
    }

    async fn ensure_partitions(
        &self,
        table: &str,
        from: Timestamp,
        until: Timestamp,
        step: jiff::SignedDuration,
    ) -> Result<Vec<PartitionId>> {
        (**self).ensure_partitions(table, from, until, step).await
    }

    async fn create_tables(&self, config: &crate::ValidatedTableConfig) -> Result<()> {
        (**self).create_tables(config).await
    }

    async fn append(
        &self,
        table: &str,
        merge_key: &[String],
        batches: &[RecordBatch],
    ) -> Result<u64> {
        (**self).append(table, merge_key, batches).await
    }

    async fn scan_range(
        &self,
        table: &str,
        range: TimeRange,
        spec: &ScanSpec,
    ) -> Result<BatchStream> {
        (**self).scan_range(table, range, spec).await
    }

    async fn partition_exists(&self, partition: &PartitionId) -> Result<bool> {
        (**self).partition_exists(partition).await
    }

    async fn reserve_empty(&self, table: &str, window: ArchivalWindow) -> Result<()> {
        (**self).reserve_empty(table, window).await
    }

    async fn partition_starts(&self, table: &str) -> Result<Option<Vec<Timestamp>>> {
        (**self).partition_starts(table).await
    }

    async fn detach_partition(&self, partition: &PartitionId) -> Result<()> {
        (**self).detach_partition(partition).await
    }

    async fn scan_detached(&self, partition: &PartitionId, spec: &ScanSpec) -> Result<BatchStream> {
        (**self).scan_detached(partition, spec).await
    }

    async fn append_reporting(
        &self,
        table: &str,
        merge_key: &[String],
        batches: &[RecordBatch],
    ) -> Result<Vec<crate::session::Displacement>> {
        (**self).append_reporting(table, merge_key, batches).await
    }

    async fn has_column(&self, table: &str, column: &str) -> Result<bool> {
        (**self).has_column(table, column).await
    }

    async fn append_single_tier(
        &self,
        config: &crate::ValidatedTableConfig,
        batch: &RecordBatch,
        cold: &dyn ColdStore,
        expected: Option<&[crate::ScopedVersion]>,
        rows: crate::ApplicationRows<'_>,
    ) -> Result<Vec<crate::session::Displacement>> {
        (**self)
            .append_single_tier(config, batch, cold, expected, rows)
            .await
    }

    async fn drop_table(&self, table: &str) -> Result<()> {
        (**self).drop_table(table).await
    }

    async fn distinct_malo_ids(&self, partition: &PartitionId) -> Result<Option<u64>> {
        (**self).distinct_malo_ids(partition).await
    }

    async fn drop_partition(
        &self,
        partition: &PartitionId,
        reclaimed_below: Timestamp,
    ) -> Result<Reclamation> {
        (**self).drop_partition(partition, reclaimed_below).await
    }

    async fn reclaimed_below(&self, table: &str) -> Result<Option<Timestamp>> {
        (**self).reclaimed_below(table).await
    }

    async fn pin_reader(
        &self,
        table: &str,
        watermark: Timestamp,
        expires_at: Timestamp,
    ) -> Result<Option<ReaderPin>> {
        (**self).pin_reader(table, watermark, expires_at).await
    }

    async fn release_pin(&self, pin: ReaderPin) -> Result<()> {
        (**self).release_pin(pin).await
    }

    async fn orphaned_partitions(&self, table: &str) -> Result<Vec<PartitionId>> {
        (**self).orphaned_partitions(table).await
    }

    async fn invariant_violations(&self, table: &str, watermark: TieringWatermark) -> Result<u64> {
        (**self).invariant_violations(table, watermark).await
    }
}

/// As for [`HotStore`]: a cold store is commonly shared between the archiver
/// and whatever serves reads from it.
#[async_trait]
impl<T: ColdStore + ?Sized> ColdStore for std::sync::Arc<T> {
    async fn create_tables(&self, config: &crate::ValidatedTableConfig) -> Result<()> {
        (**self).create_tables(config).await
    }

    async fn purge_table(&self, table: &str) -> Result<()> {
        (**self).purge_table(table).await
    }

    async fn watermark(&self, table: &str) -> Result<TieringWatermark> {
        (**self).watermark(table).await
    }

    async fn archival_step(&self, table: &str) -> Result<Option<jiff::SignedDuration>> {
        (**self).archival_step(table).await
    }

    async fn append_and_commit(
        &self,
        table: &str,
        batches: BatchStream,
        hints: WriteHints,
        window: ArchivalWindow,
        step: jiff::SignedDuration,
        now: Timestamp,
    ) -> Result<CommitInfo> {
        (**self)
            .append_and_commit(table, batches, hints, window, step, now)
            .await
    }

    async fn expire_snapshots(
        &self,
        table: &str,
        retain_for: jiff::SignedDuration,
        retain_last: usize,
        now: Timestamp,
    ) -> Result<usize> {
        (**self)
            .expire_snapshots(table, retain_for, retain_last, now)
            .await
    }

    async fn version_stats(
        &self,
        table: &str,
        range: (Timestamp, Timestamp),
    ) -> Result<Vec<crate::planner::FileStats>> {
        (**self).version_stats(table, range).await
    }

    async fn current_snapshot_id(&self, table: &str) -> Result<Option<i64>> {
        (**self).current_snapshot_id(table).await
    }

    async fn append_if_snapshot(
        &self,
        table: &str,
        snapshot: i64,
        commit_id: &str,
        batches: BatchStream,
        hints: WriteHints,
    ) -> Result<CommitInfo> {
        (**self)
            .append_if_snapshot(table, snapshot, commit_id, batches, hints)
            .await
    }

    async fn commit_landed(
        &self,
        table: &str,
        base: i64,
        commit_id: &str,
    ) -> Result<CommitLanding> {
        (**self).commit_landed(table, base, commit_id).await
    }

    async fn reassert_watermark(&self, table: &str) -> Result<Option<CommitInfo>> {
        (**self).reassert_watermark(table).await
    }

    async fn append_only(
        &self,
        table: &str,
        batches: BatchStream,
        hints: WriteHints,
    ) -> Result<CommitInfo> {
        (**self).append_only(table, batches, hints).await
    }

    async fn snapshot_provider(
        &self,
        table: &str,
        at: crate::planner::SnapshotSelector,
    ) -> Result<std::sync::Arc<dyn datafusion::catalog::TableProvider>> {
        (**self).snapshot_provider(table, at).await
    }

    async fn pin(
        &self,
        table: &str,
        at: crate::planner::SnapshotSelector,
    ) -> Result<(i64, TieringWatermark)> {
        (**self).pin(table, at).await
    }

    async fn snapshots(&self, table: &str) -> Result<Vec<SnapshotInfo>> {
        (**self).snapshots(table).await
    }

    async fn stored_schema(
        &self,
        table: &str,
    ) -> Result<Option<crate::arrow::datatypes::SchemaRef>> {
        (**self).stored_schema(table).await
    }

    fn has_warehouse(&self) -> bool {
        (**self).has_warehouse()
    }
}

/// The result of a successful cold-tier commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitInfo {
    /// Iceberg snapshot identifier.
    pub snapshot_id: i64,
    /// Rows written.
    pub rows: u64,
    /// The watermark after this commit.
    pub watermark: TieringWatermark,
    /// Bytes of data file this commit added, and over how many files.
    ///
    /// `None` for a commit that added none — an empty window, or a re-stamp.
    /// The **observed** figure behind
    /// [`declared_file_size`](crate::config::TableConfig::declared_file_size):
    /// what a maintenance tool's eligibility test will actually be measuring,
    /// which no setting decides and only a commit can report.
    pub added: Option<AddedFiles>,
}

/// What one commit added to the cold tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddedFiles {
    /// Total bytes across the files added.
    pub bytes: u64,
    /// How many files those bytes are spread over.
    pub files: u64,
}

impl AddedFiles {
    /// Mean bytes per file, which is the figure a compactor's threshold is
    /// compared against.
    #[must_use]
    pub const fn mean_file_bytes(self) -> u64 {
        match self.files {
            0 => 0,
            n => self.bytes / n,
        }
    }
}

/// What a foreign maintenance tool must honour, in Iceberg's own property names.
///
/// Every rule in `MAINTENANCE.md` that a scheduled job can break is a rule the
/// job will break, because a runbook is not in the loop when a tool runs at
/// defaults. These are the same rules written where the tool reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaintenancePolicy {
    /// `write.target-file-size-bytes`, or `None` to publish none.
    ///
    /// **Not** the writer's roll threshold. That defaults to 512 MiB — the very
    /// figure a compactor assumes when the property is absent — so publishing it
    /// would leave every eligibility test coming out exactly as it does now. The
    /// number that changes the answer is the size the writer *actually produces*,
    /// which the window and the portfolio decide rather than any setting, so it
    /// has to be declared by the deployment that measured it.
    pub declared_file_size: Option<u64>,
    /// `history.expire.max-snapshot-age-ms`.
    pub snapshot_retention: jiff::SignedDuration,
    /// `history.expire.min-snapshots-to-keep`.
    pub min_snapshots_to_keep: usize,
}

impl Default for MaintenancePolicy {
    /// What a table gets when nobody said otherwise: the crate's own retention
    /// defaults, and no declared file size, because there is nothing to derive
    /// one from.
    fn default() -> Self {
        Self {
            declared_file_size: None,
            snapshot_retention: crate::config::defaults::SNAPSHOT_RETENTION,
            min_snapshots_to_keep: crate::config::defaults::MIN_SNAPSHOTS_TO_KEEP,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ts;

    #[test]
    fn relation_name_is_derived_from_the_lower_bound() {
        let p = PartitionId::new("readings", ts("2026-07-20T00:00Z"));
        assert_eq!(p.relation_name(), "readings_2026_07_20_0000");
    }

    #[test]
    fn sub_daily_partitions_do_not_collide() {
        let a = PartitionId::new("readings", ts("2026-07-20T00:00Z"));
        let b = PartitionId::new("readings", ts("2026-07-20T06:00Z"));
        assert_ne!(a.relation_name(), b.relation_name());
    }

    #[test]
    fn a_sibling_tables_partition_is_never_read_as_this_tables() {
        // `partitions_of` selects on `relname LIKE '<table>\_%'`, so a sibling
        // table's partitions reach this table's enumeration — and that
        // enumeration decides what the archiver detaches and *drops*. The suffix
        // must parse whole, which is what keeps them apart.
        for sibling in ["readings_2026", "readings_gas", "readings_2026_07"] {
            let partition = PartitionId::new(sibling, ts("2026-07-20T00:00Z"));
            let name = partition.relation_name();
            assert!(
                name.starts_with("readings_"),
                "{name} is what the LIKE pattern offers"
            );
            assert!(
                PartitionId::from_relation_name("readings", &name).is_err(),
                "{name} belongs to {sibling} and must not parse as a partition of readings"
            );
            // And it still parses as its own table's, so the sibling is intact.
            assert_eq!(
                PartitionId::from_relation_name(sibling, &name).unwrap(),
                partition
            );
        }
    }

    #[test]
    fn partition_for_window_uses_the_windows_lower_bound() {
        let w = ArchivalWindow::new(ts("2026-07-20T00:00Z"), ts("2026-07-21T00:00Z")).unwrap();
        let p = PartitionId::for_window("readings", w);
        assert_eq!(p.start(), w.from());
        assert_eq!(p.relation_name(), "readings_2026_07_20_0000");
    }

    #[test]
    fn relation_name_round_trips() {
        let p = PartitionId::new("readings", ts("2026-07-20T06:30Z"));
        let name = p.relation_name();
        assert_eq!(
            PartitionId::from_relation_name("readings", &name).unwrap(),
            p
        );
    }

    #[test]
    fn from_relation_name_rejects_foreign_relations() {
        assert!(PartitionId::from_relation_name("readings", "other_2026_07_20_0000").is_err());
        assert!(PartitionId::from_relation_name("readings", "readings").is_err());
        assert!(PartitionId::from_relation_name("readings", "readings_garbage").is_err());
    }

    #[test]
    fn partitions_order_by_start() {
        let mut v = [
            PartitionId::new("readings", ts("2026-07-21T00:00Z")),
            PartitionId::new("readings", ts("2026-07-19T00:00Z")),
            PartitionId::new("readings", ts("2026-07-20T00:00Z")),
        ];
        v.sort();
        assert_eq!(v[0].start(), ts("2026-07-19T00:00Z"));
        assert_eq!(v[2].start(), ts("2026-07-21T00:00Z"));
    }
}
