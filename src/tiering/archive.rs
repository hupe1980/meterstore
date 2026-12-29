//! The archival job.
//!
//! The ordering below is the whole correctness argument, so it is worth stating
//! plainly:
//!
//! For an absent window, reserve the entire empty range against creation
//! before publication. Retry a failed commit with the reservation in place.
//! For a populated window the partition itself provides exclusion.
//!
//! 1. **Detach, then scan.** Detaching first makes the partition invisible to
//!    writers while the archiver still reads it, so no row can be inserted into
//!    a partition that is mid-archival.
//!
//!    Invisible to *writers* — not to readers. The watermark is published by the
//!    cold commit at step 2, so for the whole of the scan the range still
//!    belongs to the hot tier and a query asks PostgreSQL for it.
//!    [`HotStore::scan_range`] therefore reads the hot tier **partition by
//!    partition**, never through the parent: a partition relation keeps its
//!    rows when it is detached and only its parentage changes, so a scan finds
//!    them wherever this run has got to. Reading the parent and adding whatever
//!    is currently detached is two reads of one catalogue, and a detach between
//!    them loses the window entirely.
//! 2. **Commit cold; do not drop hot.** The partition stays detached once its
//!    window is durable in Iceberg. Dropping it here would be correct only if no
//!    reader could still need it, and one can: a query reads the watermark when
//!    it is **planned** and reads the tiers when it **executes**, so a plan made
//!    a moment before the commit sends `[W, …)` to PostgreSQL and `[…, W)` to
//!    Iceberg — and if the partition holding `[W, W+step)` is gone by the time
//!    that plan runs, the window is in neither half and the answer is one window
//!    short with nothing reporting it.
//! 3. **Reclaim on a later cycle.** Orphan reclamation drops a detached partition
//!    once its committing snapshot is older than
//!    [`reader_grace`](crate::config::TableConfig::reader_grace) and no reader is
//!    pinned below it. The pin registry, consulted in the dropping transaction,
//!    is what keeps a live plan whole; the grace is hysteresis.
//!
//! The third step is the *normal* path rather than a repair, so the
//! crash-recovery route is exercised on every run instead of only after a
//! crash. The reverse order — drop before commit — loses data permanently.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use jiff::Timestamp;
use tracing::{debug, info, warn};

use crate::config::ValidatedTableConfig;
use crate::error::{Error, Result};
use crate::tiering::store::{
    BatchStream, ColdStore, HotStore, PartitionId, Reclamation, WriteHints,
};
use crate::watermark::{ArchivalWindow, TieringWatermark, next_window};

/// A restored hot tier must never have discarded a window the selected
/// cold catalogue cannot cover. Check before archival can hide the gap.
pub(crate) async fn checked_watermark(
    hot: &dyn HotStore,
    cold: &dyn ColdStore,
    table: &str,
) -> Result<TieringWatermark> {
    // Read the floor first. Concurrent reclamation can only cover a
    // published window. The opposite order can pair a fresh drop with
    // a stale snapshot and page an operator on a healthy deployment.
    let floor = hot.reclaimed_below(table).await?;
    let watermark = cold.watermark(table).await?;
    if let Some(bound) = floor
        && bound > watermark.get()
    {
        return Err(Error::InvariantViolated {
            table: table.to_string(),
            detail: format!("hot reclamation through {bound} exceeds cold watermark {watermark}"),
        });
    }
    Ok(watermark)
}

/// Tally rows as they pass, without holding on to them.
///
/// The archiver has to compare what it scanned against what the cold store
/// committed, and a streaming write gives it no other place to learn the
/// first number.
fn count_rows(batches: BatchStream, counter: Arc<AtomicU64>) -> BatchStream {
    use futures::StreamExt;
    Box::pin(batches.map(move |batch| {
        if let Ok(ref b) = batch {
            counter.fetch_add(b.num_rows() as u64, Ordering::Relaxed);
        }
        batch
    }))
}

/// What one archival run did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivalOutcome {
    /// The window archived, if any.
    pub window: Option<ArchivalWindow>,
    /// Rows moved to the cold tier.
    pub rows: u64,
    /// The watermark after the run.
    pub watermark: TieringWatermark,
    /// Orphaned partitions reclaimed before the run.
    pub partitions_reclaimed: usize,
    /// Hot partitions pre-created for future writes.
    pub partitions_created: usize,
    /// Whether another process held the archive lease, so this run did nothing.
    ///
    /// Not a failure. In a replicated deployment every replica runs the schedule
    /// and exactly one wins; the others report this and stop. An alert on
    /// archival failures should ignore it, and an alert on watermark lag will
    /// still fire if *nobody* is winning.
    pub lease_contended: bool,

    /// Whether the run stopped because a statement declined to wait for a lock.
    ///
    /// Also not a failure, and for a related reason: detaching a partition needs
    /// an `ACCESS EXCLUSIVE` lock on a table that ingest is writing to, and
    /// PostgreSQL grants locks in arrival order — so a request that *waits*
    /// blocks every reader and writer behind it. The statement gives up instead
    /// ([`PostgresHot::ddl_lock_timeout`]), and this says so.
    ///
    /// **Nothing was changed.** The next cycle retries. Alert on watermark lag,
    /// which is what a *persistently* deferred table looks like — a run deferring
    /// once means a long query was in flight, which is ordinary.
    ///
    /// [`PostgresHot::ddl_lock_timeout`]: crate::PostgresHot::ddl_lock_timeout
    pub deferred: bool,

    /// What this run's cold commit added, when it wrote data files.
    ///
    /// The **observed** size behind
    /// [`declared_file_size`](crate::config::TableConfig::declared_file_size),
    /// which no setting decides — the window and the portfolio do. Reported
    /// rather than guessed, on the one occasion it is measurable.
    pub added: Option<crate::tiering::store::AddedFiles>,
}

impl ArchivalOutcome {
    /// Whether this run moved any data.
    pub fn archived_anything(&self) -> bool {
        self.window.is_some()
    }

    /// Whether this run did nothing for a reason that is not a fault.
    ///
    /// Another archiver held the lease, or a lock was not available. Both are
    /// states a healthy deployment passes through, and neither is worth an alert
    /// on its own — [`watermark`](Self::watermark) falling behind is.
    pub const fn is_benign_noop(&self) -> bool {
        self.lease_contended || self.deferred
    }

    /// A run that did nothing because another archiver holds the lease.
    fn contended(watermark: TieringWatermark) -> Self {
        Self {
            window: None,
            rows: 0,
            watermark,
            partitions_reclaimed: 0,
            partitions_created: 0,
            lease_contended: true,
            deferred: false,
            added: None,
        }
    }

    /// A run that stopped because a statement declined to wait for a lock.
    fn deferred(watermark: TieringWatermark) -> Self {
        Self {
            window: None,
            rows: 0,
            watermark,
            partitions_reclaimed: 0,
            partitions_created: 0,
            lease_contended: false,
            deferred: true,
            added: None,
        }
    }
}

/// Moves settled intervals from the hot store to the cold store.
pub struct Archiver<H, C> {
    hot: H,
    cold: C,
    config: ValidatedTableConfig,
}

impl<H: HotStore, C: ColdStore> Archiver<H, C> {
    /// Build an archiver for one table.
    pub fn new(hot: H, cold: C, config: ValidatedTableConfig) -> Self {
        Self { hot, cold, config }
    }

    /// The table this archiver manages.
    pub fn table(&self) -> &str {
        self.config.name()
    }

    /// Run one archival cycle.
    ///
    /// Archives at most one window. Callers that want to catch up run this in a
    /// loop until [`ArchivalOutcome::archived_anything`] is false — one window
    /// per commit keeps each cold-tier transaction bounded and independently
    /// recoverable.
    pub async fn run_once(&self, now: Timestamp) -> Result<ArchivalOutcome> {
        // Before the lease, before any partition is touched: a window detached
        // for a commit that cannot happen is a window no query reads.
        if !self.cold.has_warehouse() {
            return Err(Error::config(format!(
                "{}: archival needs a warehouse, and this store runs on PostgreSQL \
                 alone. Every row stays in the hot tier; configure [cold] to archive",
                self.config.name()
            )));
        }
        let started = std::time::Instant::now();
        let metrics = crate::observe::metrics();
        let attrs = crate::observe::table(self.config.name());

        // Exactly one archiver per table. The window between detaching a
        // partition and dropping it is the only state where the tiering
        // invariant is relaxed, and it is only safe because one process owns it.
        // Two archivers would both target the window above the same watermark,
        // and one would commit rows the other had already taken.
        //
        // Every exit records the gauges and counts a failure, the ones before
        // the lease included: a hot tier that cannot hand out a lease is an
        // outage, and its lag has to keep rising through it.
        let lease = match self.hot.try_archive_lease(self.config.name()).await {
            Ok(Some(lease)) => lease,
            Ok(None) => {
                debug!(
                    table = self.config.name(),
                    "archive lease held elsewhere; skipping"
                );
                self.record_gauges(now).await;
                let contended = self
                    .cold
                    .watermark(self.config.name())
                    .await
                    .map(ArchivalOutcome::contended);
                if contended.is_err() {
                    metrics.archival_failures.add(1, &attrs);
                }
                return contended;
            }
            Err(e) => {
                metrics.archival_failures.add(1, &attrs);
                self.record_gauges(now).await;
                return Err(e);
            }
        };

        // A statement that declined to wait for a lock changed nothing, so the
        // cycle is a no-op rather than a failure — the same shape as losing the
        // lease. Reported as such so an alert on `archival.failures` does not
        // fire every time a long analytical query happens to overlap a detach.
        let outcome = match self.run_once_inner(now).await {
            Err(Error::LockTimeout {
                relation,
                operation,
                waited_ms,
            }) => {
                warn!(
                    table = self.config.name(),
                    relation, operation, waited_ms, "archival deferred: lock not available"
                );
                metrics.archival_deferred.add(1, &attrs);
                // No `?`: the lease below is released on every path, and an
                // early return here would put its connection back in the pool
                // still holding the session lock.
                self.cold
                    .watermark(self.config.name())
                    .await
                    .map(ArchivalOutcome::deferred)
            }
            other => other,
        };

        // Released whether or not the run succeeded. A failed run must not keep
        // the table locked against the next attempt.
        if let Err(e) = lease.release().await {
            // The lease does not die with this session: it holds a **pooled**
            // connection, so a failed release returns it to the pool alive and
            // still holding the session lock.
            // Every later `pg_try_advisory_lock` on a different connection then
            // refuses, archival is wedged, and it is reported as
            // `lease_contended` — which operators are told not to alert on. It
            // self-heals only when the pool's `max_lifetime` recycles the
            // connection.
            //
            // Every pool `Database` opens runs `pg_advisory_unlock_all()` in
            // its `after_release` hook, which clears it at check-in.
            warn!(
                table = self.config.name(),
                error = %e,
                "could not release the archive lease; the pool's after_release hook \
                 clears it when the connection is checked in"
            );
        }

        if outcome.is_err() {
            metrics.archival_failures.add(1, &attrs);
        }
        if let Ok(ref o) = outcome {
            metrics.archival_rows.add(o.rows, &attrs);
            metrics
                .partitions_reclaimed
                .add(o.partitions_reclaimed as u64, &attrs);
            if o.archived_anything() {
                metrics.windows_archived.add(1, &attrs);
                metrics
                    .archival_duration
                    .record(started.elapsed().as_secs_f64(), &attrs);
            }
        }
        self.record_gauges(now).await;
        outcome
    }

    /// Record the two gauges an operator alerts on, whatever the run did.
    ///
    /// Both exist to show an outage while it happens: a failing archiver, a
    /// quarantined table and a replica that lost the lease all leave the
    /// boundary where it was, and lag has to keep rising through that.
    /// Recorded only after a successful run, a gauge would hold its last
    /// healthy value for exactly as long as the outage it is meant to show.
    /// Best effort: a tier that cannot answer leaves the gauge as it is, and
    /// the run's own error reports why.
    async fn record_gauges(&self, now: Timestamp) {
        let table = self.config.name();
        let attrs = crate::observe::table(table);
        let metrics = crate::observe::metrics();
        if let Ok(watermark) = self.cold.watermark(table).await {
            metrics
                .watermark_lag
                .record((now - watermark.get()).as_secs().max(0) as u64, &attrs);
        }
        // Counted from the partitions that exist, never from configuration: a
        // configured expectation is a constant, unaffected by an archiver that
        // stopped creating partitions, and so could never reach the zero it is
        // alerted on.
        if let Ok(Some(starts)) = self.hot.partition_starts(table).await {
            metrics.hot_partitions_ahead.record(
                crate::tiering::store::partitions_ahead(&starts, now, self.config.archival_step())
                    as u64,
                &attrs,
            );
        }
    }

    /// The archival cycle itself, wrapped by `run_once` for instrumentation.
    async fn run_once_inner(&self, now: Timestamp) -> Result<ArchivalOutcome> {
        let table = self.config.name();

        // 0. Refuse to archive into a layout nobody agreed on. Checked
        //    every run rather than at construction, because the cold table can be
        //    changed out of band — by a maintenance tool this crate does not
        //    control, or by a second deployment on an older configuration. Failing here
        //    freezes the watermark, which is the point: the rows stay in
        //    PostgreSQL, where they can still be corrected.
        let spec = self.verify_schema(table).await?;
        self.verify_archival_step(table).await?;

        // 1. Reclaim the partitions earlier runs archived, once no query
        //    planned against the older boundary can still be reading them.
        let watermark = checked_watermark(&self.hot, &self.cold, table).await?;
        let partitions_reclaimed = self.reclaim_orphans(table, now, watermark).await?;

        // 2. Keep the write frontier supplied with partitions. Done before
        //    archiving so a failure here surfaces even on an idle cycle —
        //    running out of partitions makes inserts fail, not just archival.
        let partitions_created = self
            .hot
            .ensure_partitions(
                table,
                now,
                now + self.config.partition_headroom(),
                self.config.archival_step(),
            )
            .await?
            .len();

        // 3. Pick a closed window, if one is due.
        let Some(window) = next_window(
            watermark,
            now,
            self.config.settlement_lag(),
            self.config.archival_step(),
        )?
        else {
            debug!(table, %watermark, "no closed window due");
            return Ok(ArchivalOutcome {
                window: None,
                rows: 0,
                watermark,
                partitions_reclaimed,
                partitions_created,
                lease_contended: false,
                deferred: false,
                added: None,
            });
        };

        // 4. A window with no partition holds nothing, and there may be a great
        //    many of them in a row. Absorb the whole empty stretch into one
        //    commit rather than one per step.
        let window = self.widen_over_empty(table, window, now).await?;

        let (rows, added) = match self.archive_window(table, window, &spec, now).await {
            // Another writer archived this window — a lost lease is the only way
            // two get here, and the commit guard is what stopped the second. The
            // partition this run detached is covered by the boundary now, so a
            // later run reclaims it as it reclaims any other.
            Err(Error::AlreadyArchived { .. }) => {
                let watermark = self.cold.watermark(table).await?;
                return Ok(ArchivalOutcome::contended(watermark));
            }
            other => other?,
        };
        let watermark = watermark.advance_to(table, window.resulting_watermark())?;

        info!(
            table,
            from = %window.from(),
            to = %window.to(),
            rows,
            %watermark,
            "archived window"
        );

        Ok(ArchivalOutcome {
            window: Some(window),
            rows,
            watermark,
            partitions_reclaimed,
            partitions_created,
            lease_contended: false,
            deferred: false,
            added,
        })
    }

    /// Extend a window that holds no partition over the whole empty stretch.
    ///
    /// A table that has never been archived has its watermark at the **Unix
    /// epoch**, and [`next_window`] starts from the watermark — so without this
    /// a deployment created in 2026 commits one empty Iceberg snapshot per day
    /// since 1970 before it reaches a real row, and retains every one of them.
    /// The same shape recurs whenever a table is idle for a stretch.
    ///
    /// Widening is safe because rows live in partitions: a range with no
    /// partition holds no rows, so the watermark may pass over it in one move.
    /// The widened window still stops at the archival horizon and stays a whole
    /// multiple of `archival_step`, so a window still maps to exactly one
    /// partition when there is one.
    ///
    /// A store that cannot enumerate its partitions
    /// ([`HotStore::partition_starts`] returning `None`) keeps the
    /// one-window-per-commit behaviour, because "cannot say" must not be read as
    /// "nothing anywhere".
    async fn widen_over_empty(
        &self,
        table: &str,
        window: ArchivalWindow,
        now: Timestamp,
    ) -> Result<ArchivalWindow> {
        if self
            .hot
            .partition_exists(&PartitionId::for_window(table, window))
            .await?
        {
            return Ok(window);
        }
        let Some(starts) = self.hot.partition_starts(table).await? else {
            self.hot.reserve_empty(table, window).await?;
            return Ok(window);
        };

        let horizon = now - self.config.settlement_lag();
        // The next partition that does exist bounds the gap; with none, the
        // horizon does. Never past the horizon either way.
        let target = starts
            .into_iter()
            .filter(|start| *start >= window.to())
            .min()
            .unwrap_or(horizon)
            .min(horizon);

        let from = window.from();
        let step = self.config.archival_step().as_secs().max(1);
        // `next_window` already established that one whole step fits below the
        // horizon, so this is at least 1 and the window never shrinks.
        let steps = ((target - from).as_secs() / step).max(1);
        let widened =
            ArchivalWindow::new(from, from + jiff::SignedDuration::from_secs(steps * step))?;

        self.hot.reserve_empty(table, widened).await?;
        if widened != window {
            info!(
                table,
                from = %widened.from(),
                to = %widened.to(),
                steps,
                "no partition holds this range; advancing the watermark over it in one commit"
            );
        }
        Ok(widened)
    }

    /// Archive one window: detach, scan, commit, drop.
    async fn archive_window(
        &self,
        table: &str,
        window: ArchivalWindow,
        spec: &crate::tiering::store::ScanSpec,
        now: Timestamp,
    ) -> Result<(u64, Option<crate::tiering::store::AddedFiles>)> {
        let partition = PartitionId::for_window(table, window);

        // A window with no partition holds no rows: either nothing was ever
        // written for that period, or it predates deployment. It must still be
        // archived as an empty window, because refusing to advance the watermark
        // over a gap would stall archival on it permanently.
        if !self.hot.partition_exists(&partition).await? {
            debug!(
                table,
                from = %window.from(),
                "no partition for window; archiving as empty"
            );
            self.cold
                .append_and_commit(
                    table,
                    crate::tiering::store::stream_of(Vec::new()),
                    WriteHints::default(),
                    window,
                    self.config.archival_step(),
                    now,
                )
                .await?;
            return Ok((0, None));
        }

        // Detach first: the partition stays readable here but is invisible to
        // writers, so the set of rows being archived cannot grow underneath us.
        self.hot.detach_partition(&partition).await?;

        // Asked before the scan, while the partition is still whole: it sizes
        // the bloom filter on `malo_id`, which the writer fixes before it sees a
        // row and is the highest-leverage setting in the cold layout.
        let hints = WriteHints {
            distinct_malo_ids: self.hot.distinct_malo_ids(&partition).await?,
        };

        let batches = self.hot.scan_detached(&partition, spec).await?;

        // The rows are counted **as they stream**, not collected. Materialising
        // a partition to count it would put archival's peak memory in
        // proportion to the window — ~9.6 M rows for a day at 100 k measuring
        // points — which is the memory budget it would blow first. The counter is
        // shared so the check below still compares what was scanned against what
        // was committed.
        let scanned = Arc::new(AtomicU64::new(0));
        let counted = count_rows(batches, Arc::clone(&scanned));

        // Commit before dropping. If the process dies here the partition is
        // orphaned but intact, and the next run reclaims it.
        let commit = self
            .cold
            .append_and_commit(
                table,
                counted,
                hints,
                window,
                self.config.archival_step(),
                now,
            )
            .await?;

        // **The one number the crate can observe and the configuration cannot.**
        //
        // `write.target-file-size-bytes` is what every compactor's "is this file
        // small?" test is a fraction of, and it is only right when it is the size
        // the writer actually produces — which the window and the portfolio
        // decide, not any setting. So the crate refuses to guess it and reports
        // it instead, here, on the one occasion it is measured.
        //
        // Said on every commit that writes data while nothing is declared, and
        // silent the moment something is. A runbook is not in the loop when a
        // scheduled tool runs at its defaults; this is.
        if self.config.declared_file_size().is_none()
            && let Some(added) = commit.added
        {
            warn!(
                table,
                bytes_per_file = added.mean_file_bytes(),
                files = added.files,
                "this table publishes no write.target-file-size-bytes, so a maintenance \
                 tool reads these files against its own 512 MiB default and compacts them \
                 — which destroys the per-file statistics merge elision is proved from. \
                 Set declared_file_size to the figure above"
            );
        }

        let rows = scanned.load(Ordering::Relaxed);
        if commit.rows != rows {
            return Err(Error::InvariantViolated {
                table: table.to_string(),
                detail: format!(
                    "cold store committed {} rows but {rows} were scanned",
                    commit.rows
                ),
            });
        }

        // The partition is **not** dropped here.
        //
        // A query decides its tier split from the watermark it reads at *plan*
        // time and reads the tiers at *execute* time. The commit above has just
        // moved the boundary, so a plan made a moment earlier is now asking
        // PostgreSQL for `[W, …)` and Iceberg for `[…, W)` — and this window
        // belongs to neither. Dropping the partition now would make that plan
        // return a window short, silently, which is the one failure mode
        // everything else here is arranged to prevent.
        //
        // So the partition stays detached: invisible to writers, excluded by
        // predicate from every plan made *after* the advance, and still read by
        // any plan made before it (`HotStore::scan_range` includes detached
        // relations). `reclaim_orphans` drops it a cycle later, once no reader pin
        // (`meterstore_pins`) covers it and its committing snapshot is older
        // than `reader_grace`.
        debug!(
            table,
            partition = %partition.relation_name(),
            "window committed; partition retained for the reader grace"
        );

        Ok((rows, commit.added))
    }

    /// Halt the table if the cold schema cannot hold what we are about to write,
    /// and say which columns the archival scan carries.
    ///
    /// Those are the declared deployment columns **and every nullable one the
    /// cold table still holds that is no longer declared**. Both tiers keep such
    /// a column, and rows written before the declaration was withdrawn carry
    /// values in it; a scan of the declared columns alone would archive them as
    /// null, and dropping the partition would then destroy the values. One that
    /// PostgreSQL does not hold carries nothing and is left out of the scan.
    ///
    /// A store whose cold store cannot report its schema is not quarantined; it
    /// simply cannot be checked, and quarantining it would claim a mismatch
    /// nobody observed.
    async fn verify_schema(&self, table: &str) -> Result<crate::tiering::store::ScanSpec> {
        let mut spec = self.config.scan_spec();
        let Some(stored) = self.cold.stored_schema(table).await? else {
            return Ok(spec);
        };
        let configured = self.config.storage_schema();
        let compatibility = crate::evolution::compare(&configured, &stored);
        compatibility.require_safe(table)?;
        compatibility.require_applied(table)?;
        for change in &compatibility.changes {
            // A column added to the Iceberg table by another tool, or left there
            // by a PostgreSQL that was rebuilt: no hot row carries it, and the
            // writer stores null for a nullable column the batch lacks.
            if let crate::evolution::SchemaChange::Dropped { name, safe: true } = change
                && self.hot.has_column(table, name).await?
            {
                spec = spec.with_extra_column(name.clone());
            }
        }
        Ok(spec)
    }

    /// Refuse a run whose configured step differs from the one the table's
    /// committed windows were cut on.
    ///
    /// `next_window`'s alignment guard checks only the watermark, a single
    /// instant, so it passes whenever the new grid happens to contain it. A
    /// doubled step then archives one of the window's two partitions and moves
    /// the watermark past both, stranding the second's rows below the boundary
    /// in a relation no plan scans — only `invariant_violations` counts them. A
    /// halved step is invisible to the guard altogether: the whole partition is
    /// committed under a summary claiming half of it. Comparing against what was
    /// actually committed catches both.
    ///
    /// **Absent is not a mismatch.** A table with no history, or one whose
    /// snapshots predate the recorded step, has nothing to compare — the next
    /// commit establishes it.
    async fn verify_archival_step(&self, table: &str) -> Result<()> {
        let configured = self.config.archival_step();
        let Some(committed) = self.cold.archival_step(table).await? else {
            return Ok(());
        };
        if committed == configured {
            return Ok(());
        }
        Err(Error::config(format!(
            "{table} has archived windows cut on a step of {} seconds and this run is \
             configured for {} seconds. A window must correspond to exactly one hot \
             partition, so changing the step in place strands rows below the watermark \
             in a relation no query will scan: create a new table at the new step",
            committed.as_secs(),
            configured.as_secs(),
        )))
    }

    /// Reclaim detached partitions whose windows are durable in the cold tier
    /// and that no live query can still be reading.
    ///
    /// * **Covered by the watermark** — the data is durable. A partition is
    ///   detached before its scan and the watermark advances only when the cold
    ///   commit lands, so anything wholly below the boundary is committed.
    /// * **Older than [`reader_grace`]**, dated from the Iceberg snapshot that
    ///   first covered it, so it needs no bookkeeping and survives a restart.
    /// * **No reader pinned below it** — where the hot store keeps a pin
    ///   registry, the drop consults it in its own transaction
    ///   ([`Reclamation::HeldByReader`]). The grace is hysteresis; the registry
    ///   is what keeps a live plan whole.
    ///
    /// A cold store that reports no snapshots cannot date an orphan, so such a
    /// deployment gets no grace rather than an unbounded partition leak.
    ///
    /// [`reader_grace`]: crate::config::TableConfig::reader_grace
    async fn reclaim_orphans(
        &self,
        table: &str,
        now: Timestamp,
        watermark: TieringWatermark,
    ) -> Result<usize> {
        let orphans = self.hot.orphaned_partitions(table).await?;
        if orphans.is_empty() {
            return Ok(0);
        }

        let snapshots = self.cold.snapshots(table).await?;
        let step = self.config.archival_step();
        let grace = self.config.reader_grace();
        let mut reclaimed = 0;

        // The partition this cycle is about to archive, if a window is due. An
        // orphan matching it is not a fault — it is an interrupted run's
        // leftovers, and step 4 will pick it up.
        let resumable =
            crate::watermark::next_window(watermark, now, self.config.settlement_lag(), step)
                .ok()
                .flatten()
                .map(|window| PartitionId::for_window(table, window));

        for partition in orphans {
            if partition.start() < watermark.get() {
                // The commit that first covered this partition, and therefore
                // the moment after which no *new* plan could route a query to
                // it. Plans made before it are what the grace waits out.
                let covered_at = snapshots
                    .iter()
                    .filter(|s| s.watermark.is_some_and(|w| w.get() >= partition.end(step)))
                    .filter_map(|s| s.archived_at)
                    .min();

                if let Some(at) = covered_at
                    && now - at < grace
                {
                    debug!(
                        table,
                        partition = %partition.relation_name(),
                        committed_at = %at,
                        "archived partition still within the reader grace; keeping it"
                    );
                    continue;
                }

                debug!(
                    table,
                    partition = %partition.relation_name(),
                    "reclaiming an archived partition past the reader grace"
                );
                // A lock this drop declines to wait for must not stop the cycle.
                // The window is already durable and the partition is already
                // invisible, so the only cost of leaving it one more cycle is
                // its disk — whereas failing here would stall archival behind a
                // long query holding a lock on a relation nobody reads.
                match self
                    .hot
                    .drop_partition(&partition, partition.end(step))
                    .await
                {
                    Ok(Reclamation::Dropped) => reclaimed += 1,
                    // A live query is still entitled to this window. The grace
                    // says it is old enough and the registry says somebody is
                    // reading it, and the registry is the term that knows —
                    // so the space stays and the next cycle asks again.
                    Ok(Reclamation::HeldByReader) => {
                        crate::observe::metrics()
                            .reclaim_held
                            .add(1, &crate::observe::table(table));
                        debug!(
                            table,
                            partition = %partition.relation_name(),
                            "a live reader is pinned below this window; keeping it"
                        )
                    }
                    Err(Error::LockTimeout { .. }) => warn!(
                        table,
                        partition = %partition.relation_name(),
                        "could not reclaim an archived partition; retrying next cycle"
                    ),
                    Err(other) => return Err(other),
                }
            } else if resumable.as_ref() == Some(&partition) {
                // Detached, not covered, and exactly the window that is due:
                // a previous run died between the detach and the cold commit.
                //
                // Nothing is lost and nothing needs an operator. The partition
                // still holds every row, the watermark never moved, and the
                // window it names is the one `archive_window` is about to take —
                // which is why `detach_partition` is idempotent. Leaving it for
                // step 4 is the recovery.
                //
                // Refusing here instead would stop archival for the table
                // permanently: this runs *before* the window is picked, so the
                // error would abort every subsequent cycle at step 1, and
                // `Maintenance::run_once` reports it per table and carries on —
                // so the deployment would read healthy while one hot tier grows
                // without bound.
                debug!(
                    table,
                    partition = %partition.relation_name(),
                    "an interrupted run left this window detached; archiving it again"
                );
            } else {
                // Detached, not covered, and *not* the window that is due. No
                // archival run produces this: it is a partition somebody
                // detached by hand, or one left by a run at a different
                // `archival_step`. Dropping it would lose data and archiving it
                // would advance the watermark over a gap, so it needs an
                // operator.
                return Err(Error::InvariantViolated {
                    table: table.to_string(),
                    detail: format!(
                        "partition {} is detached, not covered by watermark {watermark}, \
                         and is not the window now due; it must be re-attached before \
                         archival can continue",
                        partition.relation_name()
                    ),
                });
            }
        }

        Ok(reclaimed)
    }

    /// Archive until nothing further is due, up to `max_windows`.
    pub async fn catch_up(
        &self,
        now: Timestamp,
        max_windows: usize,
    ) -> Result<Vec<ArchivalOutcome>> {
        let mut outcomes = Vec::new();
        for _ in 0..max_windows {
            let outcome = self.run_once(now).await?;
            let done = !outcome.archived_anything();
            outcomes.push(outcome);
            if done {
                break;
            }
        }
        Ok(outcomes)
    }

    /// Assert that the hot store holds exactly the rows at or above the
    /// watermark.
    pub async fn verify_invariant(&self) -> Result<()> {
        let table = self.config.name();
        let watermark = checked_watermark(&self.hot, &self.cold, table).await?;
        let violations = self.hot.invariant_violations(table, watermark).await?;
        if violations > 0 {
            return Err(Error::InvariantViolated {
                table: table.to_string(),
                detail: format!(
                    "{violations} rows are in the wrong tier for watermark {watermark}"
                ),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow::array::RecordBatch;
    use crate::config::TableConfig;
    use crate::tiering::store::CommitInfo;
    use crate::tiering::store::ScanSpec;
    use crate::tiering::store::SnapshotInfo;

    use crate::ts;
    use async_trait::async_trait;
    use jiff::SignedDuration;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    /// Where a fake store should fail, to exercise each crash window.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    enum FailAt {
        #[default]
        Never,
        AfterDetach,
        AfterColdCommit,
    }

    /// Where a DDL statement declines to wait for a lock.
    ///
    /// The two places matter for different reasons: a detach that times out has
    /// changed nothing and the cycle defers, while a drop that times out happens
    /// **after** the cold commit, so the window is archived and what is left is an
    /// orphan.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    enum LockAt {
        #[default]
        Never,
        Detach,
        Drop,
    }

    fn lock_timeout(relation: &str, operation: &str) -> Error {
        Error::LockTimeout {
            relation: relation.to_string(),
            operation: operation.to_string(),
            waited_ms: Some(3_000),
        }
    }

    #[derive(Default)]
    struct FakeHotInner {
        /// start -> row count, for live partitions
        live: BTreeMap<Timestamp, u64>,
        detached: BTreeMap<Timestamp, u64>,
        dropped: Vec<Timestamp>,
        created: Vec<Timestamp>,
        /// The high-water mark `drop_partition` maintains, as the real store does.
        reclaimed_below: Option<Timestamp>,
        /// Live reader pins: id -> the boundary that plan was cut at.
        pins: BTreeMap<i64, Timestamp>,
    }

    struct FakeHot {
        inner: Mutex<FakeHotInner>,
        fail_at: FailAt,
        /// Stands in for another process already holding the archive lease.
        lease_held_elsewhere: bool,
        /// Whether this store can answer `partition_starts`.
        enumerates_partitions: bool,
        /// Where a lock is refused, standing in for `lock_timeout` firing.
        lock_at: LockAt,
    }

    impl FakeHot {
        fn with_rows(rows: &[(Timestamp, u64)]) -> Self {
            let mut inner = FakeHotInner::default();
            for (start, n) in rows {
                inner.live.insert(*start, *n);
            }
            Self {
                inner: Mutex::new(inner),
                fail_at: FailAt::Never,
                lease_held_elsewhere: false,
                enumerates_partitions: true,
                lock_at: LockAt::Never,
            }
        }

        fn locked_at(mut self, at: LockAt) -> Self {
            self.lock_at = at;
            self
        }

        fn failing(mut self, at: FailAt) -> Self {
            self.fail_at = at;
            self
        }

        fn lease_held_elsewhere(mut self) -> Self {
            self.lease_held_elsewhere = true;
            self
        }

        /// A store that cannot enumerate its partitions, like a third-party
        /// `HotStore` that takes the trait's default.
        fn without_partition_listing(mut self) -> Self {
            self.enumerates_partitions = false;
            self
        }

        fn dropped(&self) -> Vec<Timestamp> {
            self.inner.lock().unwrap().dropped.clone()
        }

        fn detached_starts(&self) -> Vec<Timestamp> {
            self.inner
                .lock()
                .unwrap()
                .detached
                .keys()
                .copied()
                .collect()
        }
    }

    #[async_trait]
    impl HotStore for FakeHot {
        async fn append_reporting(
            &self,
            _table: &str,
            _merge_key: &[String],
            _batches: &[RecordBatch],
        ) -> Result<Vec<crate::session::Displacement>> {
            Ok(Vec::new())
        }

        async fn drop_table(&self, _table: &str) -> Result<()> {
            Ok(())
        }

        async fn try_archive_lease(
            &self,
            _table: &str,
        ) -> Result<Option<Box<dyn crate::tiering::store::TableLease>>> {
            Ok(if self.lease_held_elsewhere {
                None
            } else {
                Some(Box::new(crate::tiering::store::UnenforcedLease))
            })
        }

        async fn create_tables(&self, _: &crate::ValidatedTableConfig) -> Result<()> {
            Ok(())
        }

        async fn append(&self, _t: &str, _k: &[String], batches: &[RecordBatch]) -> Result<u64> {
            Ok(batches.iter().map(|b| b.num_rows() as u64).sum())
        }

        async fn ensure_partitions(
            &self,
            table: &str,
            from: Timestamp,
            until: Timestamp,
            step: SignedDuration,
        ) -> Result<Vec<PartitionId>> {
            let mut inner = self.inner.lock().unwrap();
            let mut made = Vec::new();
            let mut t = from;
            while t < until {
                if let std::collections::btree_map::Entry::Vacant(e) = inner.live.entry(t) {
                    e.insert(0);
                    inner.created.push(t);
                    made.push(PartitionId::new(table, t));
                }
                t += step;
            }
            Ok(made)
        }

        async fn scan_range(
            &self,
            _table: &str,
            range: crate::planner::TimeRange,
            _spec: &ScanSpec,
        ) -> Result<crate::tiering::store::BatchStream> {
            let rows: u64 = {
                let inner = self.inner.lock().unwrap();
                inner
                    .live
                    .iter()
                    .filter(|(start, _)| {
                        range.start().is_none_or(|s| **start >= s)
                            && range.end().is_none_or(|e| **start < e)
                    })
                    .map(|(_, n)| *n)
                    .sum()
            };
            Ok(if rows == 0 {
                Box::pin(futures::stream::empty())
            } else {
                let b = fake_batch(rows);
                Box::pin(futures::stream::once(async move { Ok(b) }))
            })
        }

        async fn partition_exists(&self, partition: &PartitionId) -> Result<bool> {
            let inner = self.inner.lock().unwrap();
            Ok(inner.live.contains_key(&partition.start())
                || inner.detached.contains_key(&partition.start()))
        }

        async fn reserve_empty(&self, _table: &str, _window: ArchivalWindow) -> Result<()> {
            Ok(())
        }

        async fn partition_starts(&self, _table: &str) -> Result<Option<Vec<Timestamp>>> {
            if !self.enumerates_partitions {
                return Ok(None);
            }
            let inner = self.inner.lock().unwrap();
            let mut starts: Vec<Timestamp> = inner
                .live
                .keys()
                .chain(inner.detached.keys())
                .copied()
                .collect();
            starts.sort();
            starts.dedup();
            Ok(Some(starts))
        }

        async fn detach_partition(&self, partition: &PartitionId) -> Result<()> {
            if self.lock_at == LockAt::Detach {
                return Err(lock_timeout(partition.table(), "detach partition"));
            }
            let mut inner = self.inner.lock().unwrap();
            // Idempotent, because the trait says so: re-detaching an
            // already-detached partition must not disturb it. Taking the
            // `live` entry unconditionally would insert a row count of zero
            // over the real one, and a resumed archival would then commit an
            // empty window over rows that are still there.
            if !inner.detached.contains_key(&partition.start()) {
                let rows = inner.live.remove(&partition.start()).unwrap_or(0);
                inner.detached.insert(partition.start(), rows);
            }
            if self.fail_at == FailAt::AfterDetach {
                return Err(Error::config("injected failure after detach"));
            }
            Ok(())
        }

        async fn scan_detached(
            &self,
            partition: &PartitionId,
            _spec: &ScanSpec,
        ) -> Result<crate::tiering::store::BatchStream> {
            let inner = self.inner.lock().unwrap();
            let rows = *inner
                .detached
                .get(&partition.start())
                .ok_or_else(|| Error::config("scan of a partition that is not detached"))?;
            Ok(crate::tiering::store::stream_of(if rows == 0 {
                vec![]
            } else {
                vec![fake_batch(rows)]
            }))
        }

        async fn drop_partition(
            &self,
            partition: &PartitionId,
            reclaimed_below: Timestamp,
        ) -> Result<Reclamation> {
            if self.lock_at == LockAt::Drop {
                return Err(lock_timeout(&partition.relation_name(), "drop partition"));
            }
            let mut inner = self.inner.lock().unwrap();
            // The real store asks this inside the drop's own transaction; here
            // it is the same question under the same lock.
            if inner.pins.values().any(|pinned| *pinned < reclaimed_below) {
                return Ok(Reclamation::HeldByReader);
            }
            inner.detached.remove(&partition.start());
            inner.dropped.push(partition.start());
            // Monotonic, exactly as the real store's `GREATEST` is.
            inner.reclaimed_below = Some(
                inner
                    .reclaimed_below
                    .map_or(reclaimed_below, |held| held.max(reclaimed_below)),
            );
            Ok(Reclamation::Dropped)
        }

        async fn pin_reader(
            &self,
            _table: &str,
            watermark: Timestamp,
            _expires_at: Timestamp,
        ) -> Result<Option<crate::tiering::store::ReaderPin>> {
            let mut inner = self.inner.lock().unwrap();
            let id = inner.pins.len() as i64 + 1;
            inner.pins.insert(id, watermark);
            Ok(Some(crate::tiering::store::ReaderPin::new(id)))
        }

        async fn release_pin(&self, pin: crate::tiering::store::ReaderPin) -> Result<()> {
            self.inner.lock().unwrap().pins.remove(&pin.id());
            Ok(())
        }

        async fn reclaimed_below(&self, _table: &str) -> Result<Option<Timestamp>> {
            Ok(self.inner.lock().unwrap().reclaimed_below)
        }

        async fn orphaned_partitions(&self, table: &str) -> Result<Vec<PartitionId>> {
            let inner = self.inner.lock().unwrap();
            Ok(inner
                .detached
                .keys()
                .map(|s| PartitionId::new(table, *s))
                .collect())
        }

        async fn invariant_violations(
            &self,
            _table: &str,
            watermark: TieringWatermark,
        ) -> Result<u64> {
            let inner = self.inner.lock().unwrap();
            Ok(inner
                .live
                .iter()
                .filter(|(start, rows)| **start < watermark.get() && **rows > 0)
                .count() as u64)
        }
    }

    struct FakeCold {
        watermark: Mutex<TieringWatermark>,
        /// The step the last commit was told, as the real store records it in
        /// the snapshot summary — **not** derived from the window, which a
        /// widened commit makes wider than the step.
        step: Mutex<Option<jiff::SignedDuration>>,
        committed: Mutex<Vec<(ArchivalWindow, u64)>>,
        /// What each commit published, with the instant it landed — the same
        /// pair a real snapshot summary carries, and what dates an orphan.
        snapshots: Mutex<Vec<SnapshotInfo>>,
        fail_at: FailAt,
    }

    impl FakeCold {
        fn new(watermark: Timestamp) -> Self {
            Self {
                watermark: Mutex::new(TieringWatermark::new(watermark)),
                step: Mutex::new(None),
                committed: Mutex::new(Vec::new()),
                snapshots: Mutex::new(Vec::new()),
                fail_at: FailAt::Never,
            }
        }

        /// A store carrying a history, for the tests that need a *second*
        /// archiver over the same committed windows.
        fn new_with_commits(commits: Vec<(ArchivalWindow, u64)>) -> Self {
            let watermark = commits
                .last()
                .map_or(TieringWatermark::empty(), |(w, _)| w.resulting_watermark());
            Self {
                watermark: Mutex::new(watermark),
                step: Mutex::new(None),
                committed: Mutex::new(commits),
                snapshots: Mutex::new(Vec::new()),
                fail_at: FailAt::Never,
            }
        }

        fn failing(mut self, at: FailAt) -> Self {
            self.fail_at = at;
            self
        }

        fn commits(&self) -> Vec<(ArchivalWindow, u64)> {
            self.committed.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl ColdStore for FakeCold {
        async fn purge_table(&self, _table: &str) -> Result<()> {
            Ok(())
        }

        async fn create_tables(&self, _: &crate::ValidatedTableConfig) -> Result<()> {
            Ok(())
        }

        async fn watermark(&self, _table: &str) -> Result<TieringWatermark> {
            Ok(*self.watermark.lock().unwrap())
        }

        /// Derived from the committed windows, as the real store derives it from
        /// the snapshot summary: a fake that always answered `None` would make
        /// every test of the step check pass without running it.
        async fn archival_step(&self, _table: &str) -> Result<Option<jiff::SignedDuration>> {
            Ok(*self.step.lock().unwrap())
        }

        async fn append_and_commit(
            &self,
            _table: &str,
            batches: crate::tiering::store::BatchStream,
            _hints: WriteHints,
            window: ArchivalWindow,
            step: jiff::SignedDuration,
            now: Timestamp,
        ) -> Result<CommitInfo> {
            let rows = drain(batches).await?;
            *self.step.lock().unwrap() = Some(step);
            // Atomic: rows and watermark land together.
            *self.watermark.lock().unwrap() = window.resulting_watermark();
            self.committed.lock().unwrap().push((window, rows));
            let at = now;
            self.snapshots.lock().unwrap().push(SnapshotInfo {
                snapshot_id: self.committed.lock().unwrap().len() as i64,
                committed_at: at,
                archived_at: Some(at),
                watermark: Some(window.resulting_watermark()),
                rows: Some(rows),
            });

            if self.fail_at == FailAt::AfterColdCommit {
                return Err(Error::config("injected failure after cold commit"));
            }
            Ok(CommitInfo {
                snapshot_id: 1,
                rows,
                watermark: window.resulting_watermark(),
                added: None,
            })
        }

        async fn snapshots(&self, _table: &str) -> Result<Vec<SnapshotInfo>> {
            Ok(self.snapshots.lock().unwrap().clone())
        }

        async fn expire_snapshots(
            &self,
            _t: &str,
            _retain_for: jiff::SignedDuration,
            _retain_last: usize,
            _now: Timestamp,
        ) -> Result<usize> {
            Ok(0)
        }

        async fn append_only(
            &self,
            _table: &str,
            batches: crate::tiering::store::BatchStream,
            _hints: WriteHints,
        ) -> Result<CommitInfo> {
            let rows = drain(batches).await?;
            Ok(CommitInfo {
                snapshot_id: 2,
                rows,
                watermark: *self.watermark.lock().unwrap(),
                added: None,
            })
        }
    }

    /// Consume a stream, returning the row count — what a real cold store does
    /// on the way to writing Parquet.
    async fn drain(batches: crate::tiering::store::BatchStream) -> Result<u64> {
        use futures::StreamExt;
        let mut stream = batches;
        let mut rows = 0u64;
        while let Some(batch) = stream.next().await {
            rows += batch?.num_rows() as u64;
        }
        Ok(rows)
    }

    fn fake_batch(rows: u64) -> RecordBatch {
        use crate::arrow::array::StringArray;
        use std::sync::Arc;
        let schema = crate::encode::schema::storage_schema(&[]);
        let n = rows as usize;
        // Only the row count matters to the archiver; build a minimal valid batch.
        RecordBatch::try_new(
            schema.clone(),
            schema
                .fields()
                .iter()
                .map(|f| match f.data_type() {
                    crate::arrow::datatypes::DataType::Utf8 => {
                        Arc::new(StringArray::from(vec!["x"; n])) as _
                    }
                    crate::arrow::datatypes::DataType::UInt8 => {
                        Arc::new(crate::arrow::array::UInt8Array::from(vec![0u8; n])) as _
                    }
                    crate::arrow::datatypes::DataType::Date32 => {
                        Arc::new(crate::arrow::array::Date32Array::from(vec![0i32; n])) as _
                    }
                    crate::arrow::datatypes::DataType::Timestamp(_, _) => Arc::new(
                        crate::arrow::array::TimestampMicrosecondArray::from(vec![0i64; n])
                            .with_timezone("UTC"),
                    )
                        as _,
                    crate::arrow::datatypes::DataType::Decimal128(p, s) => Arc::new(
                        crate::arrow::array::Decimal128Array::from(vec![0i128; n])
                            .with_precision_and_scale(*p, *s)
                            .unwrap(),
                    )
                        as _,
                    other => panic!("unhandled type {other:?}"),
                })
                .collect(),
        )
        .unwrap()
    }

    fn config() -> ValidatedTableConfig {
        TableConfig::new("readings")
            .settlement_lag(SignedDuration::from_hours(24 * 7))
            .build()
            .unwrap()
    }

    const D20: Timestamp = Timestamp::constant(1784505600, 0); // 2026-07-20T00:00Z
    const D19: Timestamp = Timestamp::constant(1784419200, 0); // 2026-07-19T00:00Z
    const D21: Timestamp = Timestamp::constant(1784592000, 0); // 2026-07-21T00:00Z
    const D22: Timestamp = Timestamp::constant(1784678400, 0); // 2026-07-22T00:00Z

    #[tokio::test]
    async fn archives_one_closed_window() {
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();

        assert!(out.archived_anything());
        assert_eq!(out.rows, 96);
        assert_eq!(out.watermark.get(), D21);
        assert_eq!(archiver.cold.commits().len(), 1);

        // The window is durable, and the partition is **kept**: a query planned
        // a moment before this commit still asks the hot tier for the range it
        // holds. Reclaiming it is the next cycle's job.
        assert!(archiver.hot.dropped().is_empty());
        assert_eq!(archiver.hot.detached_starts(), vec![D20]);
    }

    #[tokio::test]
    async fn an_archived_partition_survives_the_reader_grace_and_not_a_moment_longer() {
        // The window between reading the watermark and reading the tiers is the
        // one place the tiering invariant can be observed broken, and it is
        // observed by a *reader*: a plan built at watermark W sends `[W, …)` to
        // PostgreSQL, so the rows must still be there when it runs.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20);
        let commit_at = ts("2026-07-30T00:00Z");
        let archiver = Archiver::new(hot, cold, config());

        archiver.run_once(commit_at).await.unwrap();
        assert_eq!(archiver.hot.detached_starts(), vec![D20]);

        // One second short of the grace: still readable.
        let grace = config().reader_grace();
        let out = archiver
            .run_once(commit_at + grace - SignedDuration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(out.partitions_reclaimed, 0);
        assert!(archiver.hot.dropped().is_empty());
        assert_eq!(archiver.hot.detached_starts(), vec![D20]);

        // Past it, and with nothing registered as reading: the space goes.
        let out = archiver.run_once(commit_at + grace).await.unwrap();
        assert_eq!(out.partitions_reclaimed, 1);
        assert_eq!(archiver.hot.dropped(), vec![D20]);
        assert!(archiver.hot.detached_starts().is_empty());
    }

    #[tokio::test]
    async fn a_pinned_reader_holds_a_window_the_grace_has_already_released() {
        // The grace is a clock and a clock does not know whether anybody is
        // reading. The registry is the term that does, and the two are a
        // conjunction: past the grace *and* unpinned.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20);
        let commit_at = ts("2026-07-30T00:00Z");
        let archiver = Archiver::new(hot, cold, config());
        archiver.run_once(commit_at).await.unwrap();

        // A plan cut at the boundary this partition sits below. It is entitled
        // to `[D20, …)`, which is exactly what reclaiming `[D20, D21)` takes.
        let pin = archiver
            .hot
            .pin_reader("readings", D20, commit_at + SignedDuration::from_hours(24))
            .await
            .unwrap()
            .expect("the fake store pins");

        let past_grace = commit_at + config().reader_grace() + SignedDuration::from_hours(1);
        let out = archiver.run_once(past_grace).await.unwrap();
        assert_eq!(out.partitions_reclaimed, 0);
        assert!(archiver.hot.dropped().is_empty());
        assert_eq!(archiver.hot.detached_starts(), vec![D20]);

        // Released, and the very next cycle takes it. Nothing waits out a
        // second grace: the hysteresis was already satisfied.
        archiver.hot.release_pin(pin).await.unwrap();
        let out = archiver.run_once(past_grace).await.unwrap();
        assert_eq!(out.partitions_reclaimed, 1);
        assert_eq!(archiver.hot.dropped(), vec![D20]);
    }

    #[tokio::test]
    async fn a_pin_above_the_window_does_not_hold_it() {
        // The counterexample the test above needs to mean anything. A registry
        // that deferred whenever *any* pin existed would pass it while
        // stopping reclamation for every deployment that ever runs a query.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20);
        let commit_at = ts("2026-07-30T00:00Z");
        let archiver = Archiver::new(hot, cold, config());
        archiver.run_once(commit_at).await.unwrap();

        // Cut at D21: this plan's hot half starts where the window ends, so it
        // never asks for a row `[D20, D21)` holds.
        archiver
            .hot
            .pin_reader("readings", D21, commit_at + SignedDuration::from_hours(24))
            .await
            .unwrap()
            .expect("the fake store pins");

        let out = archiver
            .run_once(commit_at + config().reader_grace())
            .await
            .unwrap();
        assert_eq!(out.partitions_reclaimed, 1);
        assert_eq!(archiver.hot.dropped(), vec![D20]);
    }

    #[tokio::test]
    async fn a_cold_store_that_cannot_date_a_commit_gets_no_grace() {
        // `snapshots` is a provided method returning nothing by default, so a
        // third-party cold store cannot say when a window became cold. Keeping
        // the partition forever would leak disk without bound; the trade is
        // stated on `TableConfig::reader_grace` rather than made silently.
        struct UndatedCold(FakeCold);

        #[async_trait]
        impl ColdStore for UndatedCold {
            async fn purge_table(&self, t: &str) -> Result<()> {
                self.0.purge_table(t).await
            }
            async fn create_tables(&self, config: &crate::ValidatedTableConfig) -> Result<()> {
                self.0.create_tables(config).await
            }
            async fn watermark(&self, t: &str) -> Result<TieringWatermark> {
                self.0.watermark(t).await
            }
            async fn append_and_commit(
                &self,
                t: &str,
                b: crate::tiering::store::BatchStream,
                h: WriteHints,
                w: ArchivalWindow,
                step: jiff::SignedDuration,
                now: Timestamp,
            ) -> Result<CommitInfo> {
                self.0.append_and_commit(t, b, h, w, step, now).await
            }
            async fn expire_snapshots(
                &self,
                t: &str,
                r: jiff::SignedDuration,
                k: usize,
                n: Timestamp,
            ) -> Result<usize> {
                self.0.expire_snapshots(t, r, k, n).await
            }
            async fn append_only(
                &self,
                t: &str,
                b: crate::tiering::store::BatchStream,
                h: WriteHints,
            ) -> Result<CommitInfo> {
                self.0.append_only(t, b, h).await
            }
        }

        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let archiver = Archiver::new(hot, UndatedCold(FakeCold::new(D20)), config());

        let at = ts("2026-07-30T00:00Z");
        archiver.run_once(at).await.unwrap();
        // Reclaimed on the very next cycle, however soon it runs.
        let out = archiver
            .run_once(at + SignedDuration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(out.partitions_reclaimed, 1);
        assert_eq!(archiver.hot.dropped(), vec![D20]);
    }

    #[tokio::test]
    async fn does_nothing_when_no_window_is_closed() {
        // Watermark is recent, so the next window still lies inside the lag.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver.run_once(ts("2026-07-22T00:00Z")).await.unwrap();

        assert!(!out.archived_anything());
        assert_eq!(out.rows, 0);
        assert!(archiver.hot.dropped().is_empty());
        assert!(
            archiver.cold.commits().is_empty(),
            "nothing may be committed"
        );
    }

    #[tokio::test]
    async fn commits_cold_before_dropping_hot() {
        // Injected failure immediately after the cold commit: the partition must
        // still exist, detached, so no data is lost.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20).failing(FailAt::AfterColdCommit);
        let archiver = Archiver::new(hot, cold, config());

        assert!(archiver.run_once(ts("2026-07-30T00:00Z")).await.is_err());

        assert!(
            archiver.hot.dropped().is_empty(),
            "must not drop after a failed commit"
        );
        assert_eq!(
            archiver.hot.detached_starts(),
            vec![D20],
            "partition must survive, detached and intact"
        );
    }

    #[tokio::test]
    async fn reclaims_an_orphan_left_by_an_interrupted_run() {
        // Reproduce the crash above, then run again.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20).failing(FailAt::AfterColdCommit);
        let archiver = Archiver::new(hot, cold, config());
        let _ = archiver.run_once(ts("2026-07-30T00:00Z")).await;

        // The cold commit did land, so the watermark advanced past the orphan.
        let hot = FakeHot {
            inner: Mutex::new(archiver.hot.inner.into_inner().unwrap()),
            fail_at: FailAt::Never,
            lease_held_elsewhere: false,
            enumerates_partitions: true,
            lock_at: LockAt::Never,
        };
        let cold = FakeCold {
            watermark: Mutex::new(*archiver.cold.watermark.lock().unwrap()),
            step: Mutex::new(*archiver.cold.step.lock().unwrap()),
            committed: Mutex::new(archiver.cold.commits()),
            snapshots: Mutex::new(archiver.cold.snapshots.lock().unwrap().clone()),
            fail_at: FailAt::Never,
        };
        let archiver = Archiver::new(hot, cold, config());

        // Past the reader grace, so no plan made before the crashed run's commit
        // can still be reading the partition it left behind.
        let out = archiver
            .run_once(ts("2026-07-30T00:00Z") + config().reader_grace())
            .await
            .unwrap();

        assert_eq!(out.partitions_reclaimed, 1);
        assert!(archiver.hot.dropped().contains(&D20));
        assert!(archiver.hot.detached_starts().is_empty());
    }

    #[tokio::test]
    async fn a_step_change_under_an_archived_table_is_refused() {
        // The failure the alignment guard cannot see. 2026-07-20 is epoch-day
        // 20654 — even — so a watermark there is *also* aligned to a two-day
        // step, and `next_window` passes it. The window then spans D20 and D21
        // while `PartitionId::for_window` names only D20, so one partition is
        // archived, the boundary advances past both, and D21's rows sit below the
        // watermark in a relation no plan will scan again.
        // The watermark must land somewhere the *old* guard accepts, or the test
        // passes for the wrong reason. Archiving `[D19, D20)` at one day leaves
        // the boundary at D20 — epoch-day 20654, even — which is also aligned to
        // a two-day grid, so `next_window` is satisfied and only the recorded
        // step can object.
        let hot = FakeHot::with_rows(&[(D19, 96), (D20, 96), (D21, 96)]);
        let archiver = Archiver::new(hot, FakeCold::new(D19), config());
        let now = ts("2026-07-30T00:00Z");
        archiver
            .run_once(now)
            .await
            .expect("first window at one day");
        assert_eq!(
            archiver.cold.watermark.lock().unwrap().get(),
            D20,
            "the fixture depends on the boundary landing on an even epoch-day"
        );

        // Same table, same history, a step twice as wide.
        let widened = TableConfig::new("readings")
            .settlement_lag(SignedDuration::from_hours(24 * 7))
            .archival_step(SignedDuration::from_hours(24 * 2))
            .build()
            .unwrap();
        let cold = FakeCold::new_with_commits(archiver.cold.commits());
        *cold.step.lock().unwrap() = *archiver.cold.step.lock().unwrap();
        let archiver = Archiver::new(FakeHot::with_rows(&[(D20, 96), (D21, 96)]), cold, widened);

        let err = archiver.run_once(now).await.unwrap_err();
        let detail = format!("{err:?}");
        assert!(
            detail.contains("archived windows cut on a step of"),
            "must be refused by the *recorded* step, not by the alignment guard: {detail}"
        );
    }

    #[tokio::test]
    async fn a_table_with_no_committed_step_is_not_refused() {
        // The counterexample the guard needs. Absent is not a mismatch: a table
        // with no history has no step to disagree with, and refusing there would
        // refuse every first run.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let archiver = Archiver::new(hot, FakeCold::new(D20), config());
        archiver
            .run_once(ts("2026-07-30T00:00Z"))
            .await
            .expect("a table with nothing committed establishes the step");
    }

    #[tokio::test]
    async fn a_crash_between_detach_and_commit_is_resumed_not_wedged() {
        // The one crash point in the middle of archival. The partition is
        // detached, holds every row, and the watermark never moved — which is
        // exactly the state `archive_window` wants it in, so the next run
        // finishes the job.
        //
        // `reclaim_orphans` runs *before* the window is picked, so refusing this
        // state there would abort every later cycle at step 1 and stop archival
        // for the table for good.
        let hot = FakeHot::with_rows(&[(D20, 96)]).failing(FailAt::AfterDetach);
        let archiver = Archiver::new(hot, FakeCold::new(D20), config());
        let now = ts("2026-07-30T00:00Z");
        let _ = archiver.run_once(now).await;

        let hot = FakeHot {
            inner: Mutex::new(archiver.hot.inner.into_inner().unwrap()),
            fail_at: FailAt::Never,
            lease_held_elsewhere: false,
            enumerates_partitions: true,
            lock_at: LockAt::Never,
        };
        let archiver = Archiver::new(hot, FakeCold::new(D20), config());

        let outcome = archiver
            .run_once(now)
            .await
            .expect("the interrupted window is resumable, not an operator's problem");

        assert_eq!(
            outcome.rows, 96,
            "every row is archived, not an empty window"
        );
        assert_eq!(outcome.watermark.get(), D21, "and the boundary advances");
        assert!(
            archiver.hot.dropped().is_empty(),
            "the partition stays for the reader grace; it is not dropped in the same run"
        );
    }

    #[tokio::test]
    async fn refuses_an_orphan_that_is_not_the_window_now_due() {
        // Detached, uncovered, and *not* what an interrupted run leaves: no
        // archival produces this. Dropping it would lose data and archiving it
        // would advance the watermark over the gap between, so this is the case
        // that genuinely needs an operator.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        {
            let mut inner = hot.inner.lock().unwrap();
            let rows = inner.live.remove(&D22).unwrap_or(48);
            inner.detached.insert(D22, rows);
        }
        let archiver = Archiver::new(hot, FakeCold::new(D20), config());

        let err = archiver
            .run_once(ts("2026-07-30T00:00Z"))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvariantViolated { .. }), "{err:?}");
        assert!(
            archiver.hot.dropped().is_empty(),
            "must not drop uncommitted data"
        );
    }

    #[tokio::test]
    async fn archiving_is_idempotent_across_repeated_runs() {
        let hot = FakeHot::with_rows(&[(D20, 96), (D21, 96)]);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());
        let now = ts("2026-07-30T00:00Z");

        let first = archiver.catch_up(now, 10).await.unwrap();
        let archived: u64 = first.iter().map(|o| o.rows).sum();

        // Three windows are due (07-20, 07-21, 07-22); only two hold rows.
        assert_eq!(archived, 192);
        assert_eq!(archiver.cold.commits().len(), 3);

        // Running again must move nothing and must not double-count.
        let second = archiver.catch_up(now, 10).await.unwrap();
        assert!(second.iter().all(|o| !o.archived_anything()));
        assert_eq!(
            archiver.cold.commits().len(),
            3,
            "no window may be re-archived"
        );
    }

    #[tokio::test]
    async fn an_empty_stretch_is_crossed_in_one_commit() {
        // A day with no readings is normal — a meter can simply not report — and
        // an empty window must still advance the watermark, or archival stalls on
        // the gap forever and the hot tier grows without bound.
        //
        // But it must not advance one step at a time: nothing is there, so the
        // whole stretch up to the archival horizon is one commit.
        let hot = FakeHot::with_rows(&[]);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();

        assert!(out.archived_anything());
        assert_eq!(out.rows, 0);
        // now - settlement_lag, not one step past the old boundary.
        assert_eq!(out.watermark.get(), ts("2026-07-23T00:00Z"));
        assert_eq!(archiver.cold.commits().len(), 1);
    }

    #[tokio::test]
    async fn a_table_that_has_never_archived_reaches_the_present_in_one_commit() {
        // The first run of a fresh deployment, which is the case this exists for.
        // With no snapshot the watermark is the Unix epoch, so stepping one day
        // at a time would mean ~20 600 empty Iceberg commits — days of catch-up
        // and a snapshot list that never recovers — before a single real row.
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(Timestamp::UNIX_EPOCH);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();

        assert_eq!(archiver.cold.commits().len(), 1, "one commit, not 20 600");
        assert_eq!(out.rows, 0, "the skipped stretch holds nothing");
        // Stops exactly at the first partition that does hold rows, so the next
        // run archives it normally rather than skipping over it.
        assert_eq!(out.watermark.get(), D20);

        let next = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();
        assert_eq!(next.rows, 96);
        assert_eq!(next.watermark.get(), D21);
    }

    #[tokio::test]
    async fn the_skip_never_reaches_into_the_settlement_lag() {
        // The whole point of the lag: a window newer than the horizon is still
        // receiving corrections, so the boundary must not pass it however empty
        // the range looks.
        let hot = FakeHot::with_rows(&[]);
        let cold = FakeCold::new(Timestamp::UNIX_EPOCH);
        let archiver = Archiver::new(hot, cold, config());

        let now = ts("2026-07-30T12:00Z");
        let out = archiver.run_once(now).await.unwrap();

        assert!(out.watermark.get() <= now - SignedDuration::from_hours(24 * 7));
        // Still a whole multiple of the step, measured from the epoch, so a
        // window keeps mapping to exactly one partition.
        assert_eq!(
            out.watermark.get(),
            crate::watermark::align_to_step(out.watermark.get(), SignedDuration::from_hours(24))
                .unwrap()
        );
    }

    #[tokio::test]
    async fn a_store_that_cannot_list_partitions_keeps_stepping() {
        // `partition_starts` returning `None` means "cannot say", which must not
        // be read as "no partitions anywhere" — that would advance the boundary
        // over rows the store simply could not describe.
        let hot = FakeHot::with_rows(&[]).without_partition_listing();
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();

        assert_eq!(out.watermark.get(), D21, "one step, as before");
    }

    #[tokio::test]
    async fn catch_up_advances_gaplessly() {
        let hot = FakeHot::with_rows(&[(D20, 10), (D21, 20)]);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        archiver
            .catch_up(ts("2026-07-30T00:00Z"), 10)
            .await
            .unwrap();

        let commits = archiver.cold.commits();
        for pair in commits.windows(2) {
            assert_eq!(pair[0].0.to(), pair[1].0.from(), "windows must be gapless");
        }
    }

    #[tokio::test]
    async fn pre_creates_partitions_even_on_an_idle_cycle() {
        // Running out of partitions makes inserts fail, so this must not be
        // conditional on there being work to archive.
        let hot = FakeHot::with_rows(&[]);
        let cold = FakeCold::new(ts("2026-07-29T00:00Z"));
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();

        assert!(!out.archived_anything());
        assert!(out.partitions_created > 0, "headroom must be maintained");
    }

    #[tokio::test]
    async fn detects_rows_stranded_in_the_wrong_tier() {
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D21); // claims D20 is already cold
        let archiver = Archiver::new(hot, cold, config());

        let err = archiver.verify_invariant().await.unwrap_err();
        assert!(matches!(err, Error::InvariantViolated { .. }));
    }

    #[tokio::test]
    async fn a_contended_lease_makes_the_run_a_no_op() {
        // Exactly one archiver per table. A second replica running the
        // same schedule must discover it has nothing to do — not block, not
        // fail, and above all not detach a partition the first one owns.
        let hot = FakeHot::with_rows(&[(D20, 96)]).lease_held_elsewhere();
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();

        assert!(out.lease_contended);
        assert!(!out.archived_anything());
        assert_eq!(out.watermark.get(), D20, "the boundary must not move");
        assert!(archiver.hot.detached_starts().is_empty());
        assert!(archiver.hot.dropped().is_empty());
        assert!(archiver.cold.commits().is_empty());
    }

    #[tokio::test]
    async fn a_detach_that_cannot_get_its_lock_defers_the_cycle() {
        // PostgreSQL grants locks in arrival order, so a detach that *waits* for
        // its ACCESS EXCLUSIVE lock blocks every reader and writer behind it.
        // The statement gives up instead — and giving up is not a failure: it
        // changed nothing, so the run is a reported no-op and the next cycle
        // tries again.
        let hot = FakeHot::with_rows(&[(D20, 96)]).locked_at(LockAt::Detach);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver
            .run_once(ts("2026-07-30T00:00Z"))
            .await
            .expect("a deferred run is not a failure");

        assert!(out.deferred);
        assert!(out.is_benign_noop());
        assert!(!out.archived_anything());
        assert_eq!(out.watermark.get(), D20, "the boundary must not move");
        assert!(archiver.cold.commits().is_empty(), "nothing was committed");
    }

    #[tokio::test]
    async fn a_drop_that_cannot_get_its_lock_leaves_an_orphan_rather_than_failing() {
        // The drop runs *after* the cold commit, so by then the window is
        // durable and the watermark is about to advance over it. Failing the run
        // would re-archive a window that is already committed; what actually
        // happens is the state an interrupted run leaves — an orphaned detached
        // partition — which the next cycle reclaims.
        let hot = FakeHot::with_rows(&[(D20, 96)]).locked_at(LockAt::Drop);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver
            .run_once(ts("2026-07-30T00:00Z"))
            .await
            .expect("the window is committed, so the run succeeded");

        assert!(!out.deferred, "the archival itself completed");
        assert!(out.archived_anything());
        assert_eq!(out.rows, 96);
        assert_eq!(archiver.cold.commits().len(), 1);
        assert_eq!(
            archiver.hot.detached_starts(),
            vec![D20],
            "left detached, which is exactly the orphan shape"
        );

        // And the next cycle reclaims it, now that the lock is free.
        let hot = FakeHot::with_rows(&[]);
        {
            let mut inner = hot.inner.lock().unwrap();
            inner.detached.insert(D20, 96);
        }
        let archiver = Archiver::new(hot, FakeCold::new(D21), config());
        let out = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();
        assert_eq!(out.partitions_reclaimed, 1);
        assert!(archiver.hot.detached_starts().is_empty());
    }

    #[tokio::test]
    async fn a_granted_lease_is_reported_as_uncontended() {
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        let out = archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();
        assert!(!out.lease_contended);
    }

    #[tokio::test]
    async fn invariant_holds_after_a_clean_archival() {
        let hot = FakeHot::with_rows(&[(D20, 96)]);
        let cold = FakeCold::new(D20);
        let archiver = Archiver::new(hot, cold, config());

        archiver.run_once(ts("2026-07-30T00:00Z")).await.unwrap();
        archiver.verify_invariant().await.unwrap();
    }
}
