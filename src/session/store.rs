//! The `MeterStore` handle.
//!
//! Assembles both tiers into a query engine so callers do not have to. Without
//! it, using MeterStore means constructing a `PostgresHot`, an `IcebergCold`, a
//! cold table provider, a `TieredTableProvider`, a `SessionContext`, and
//! registering the calendar functions — six steps in a fixed order, every one of
//! which is the same every time.

use std::sync::Arc;

use datafusion::catalog::TableProvider;
use datafusion::dataframe::DataFrame;
use datafusion::prelude::SessionContext;
use jiff::Timestamp;
use tracing::{debug, info, warn};

use crate::config::ValidatedTableConfig;
use crate::error::{Error, Result};
use crate::planner::{ReadMode, TieredTableProvider};
use crate::tiering::store::{ColdStore, HotStore};
use crate::tiering::{ArchivalOutcome, Archiver};
use crate::watermark::TieringWatermark;

/// The name queries should use for a physical table.
///
/// Deliberately *not* the physical name. The physical table holds **every
/// version** of every reading — the audit trail — and summing it double-counts
/// corrected intervals. The resolved name is a view that keeps only the value
/// currently in force.
pub(crate) fn resolved_name(physical: &str) -> &str {
    physical.strip_suffix("_versions").unwrap_or(physical)
}

/// The name the raw, unresolved table is registered under.
///
/// Exposed deliberately: corrections history is what makes the store auditable,
/// and a query that wants every version should be able to ask for it — just not
/// by accident.
fn raw_name(physical: &str) -> String {
    if physical.ends_with("_versions") {
        physical.to_string()
    } else {
        format!("{physical}_versions")
    }
}

/// A queryable, archivable metering store.
#[derive(Clone)]
pub struct MeterStore {
    ctx: SessionContext,
    hot: Arc<dyn HotStore>,
    cold: Arc<dyn ColdStore>,
    config: ValidatedTableConfig,
    /// The cold half's DataFusion provider.
    ///
    /// Kept so a derived session — [`as_of`](MeterStore::as_of) — can be built
    /// from the same tiers without the caller reassembling them.
    cold_provider: Arc<dyn TableProvider>,
    /// Present when the deployment declared a subject column and a registry.
    registry: Option<crate::erasure::SubjectRegistry>,
    /// The mode every provider in this session was built with.
    ///
    /// Kept so a result can report which one produced it: a figure computed
    /// under `Historical` and one computed under `Unified` are different claims,
    /// and only the first is reproducible.
    mode: ReadMode,
    /// Identity equalities every query in this session is confined to.
    ///
    /// Empty for an ordinary store. Set by [`MeterStore::scoped`], and carried
    /// into any session derived from this one so a reproducible read of a scoped
    /// store stays scoped.
    row_scope: Vec<(String, datafusion::scalar::ScalarValue)>,
    /// What `meter_completeness` needs to report on this table, kept so a
    /// catalog sharing the session can register one function over all of its
    /// tables.
    completeness: super::completeness::CompletenessBinding,
    /// The boundary that was in force at the pinned snapshot, for an as-of
    /// session.
    ///
    /// A reproducible read must report the watermark it *ran against*, which is
    /// the one the pinned snapshot published — not today's. Reporting the current
    /// boundary alongside a settlement rerun would attach a number from one
    /// moment to a boundary from another, which is precisely the confusion
    /// carrying provenance exists to prevent.
    pinned_watermark: Option<TieringWatermark>,
}

impl std::fmt::Debug for MeterStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MeterStore")
            .field("table", &self.config.name())
            .finish_non_exhaustive()
    }
}

impl MeterStore {
    /// Start building a store.
    pub fn builder() -> MeterStoreBuilder {
        MeterStoreBuilder::default()
    }

    /// The DataFusion session, for callers who need the engine directly.
    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }

    /// The table this store manages.
    pub fn table(&self) -> &str {
        self.config.name()
    }

    /// The name queries should use — the version-resolved table.
    pub fn resolved_table(&self) -> String {
        resolved_name(self.config.name()).to_string()
    }

    /// The name of the raw table, holding every version.
    pub fn raw_table(&self) -> String {
        raw_name(self.config.name())
    }

    /// Run a SQL query across both tiers.
    ///
    /// Returns DataFusion's own `DataFrame`, so every expression, window function
    /// and output format works and there is no second query language to maintain.
    /// Use [`query`](Self::query) instead when the result needs its provenance.
    ///
    /// # Caller-supplied SQL: confine the session, not the statement
    ///
    /// Where the text comes from outside, the confinement has to be a property of
    /// the **session** — the statement is the thing you do not control.
    /// [`scoped`](Self::scoped) injects a merge-key equality *below the
    /// projection*, so no statement can omit it, alias around it or `UNION` past
    /// it; [`MeterCatalog::isolated`](super::MeterCatalog::isolated) does the same
    /// for relations. The two compose. Matching relation names against a
    /// deny-list does not: that boundary holds until someone adds a table.
    ///
    /// # Queries only
    ///
    /// Anything else is refused. DataFusion's SQL surface is wider than
    /// `SELECT`, and the wider part never touches a table provider — so
    /// `CREATE EXTERNAL TABLE … LOCATION` reads any path the process can,
    /// including the warehouse's own Parquet, and `COPY … TO` writes one. Both
    /// arrive as queries, and `ctx.sql` executes DDL as it plans it.
    ///
    /// The plan is therefore built without being run, checked, and only then
    /// handed back. That is what makes [`scoped`](Self::scoped) and
    /// [`MeterCatalog::isolated`](super::MeterCatalog::isolated) boundaries
    /// rather than conventions. [`context`](Self::context) is the unrestricted
    /// door.
    pub async fn sql(&self, query: &str) -> Result<DataFrame> {
        let state = self.ctx.state();
        // `create_logical_plan`, never `ctx.sql`: the latter *executes* a DDL
        // statement while planning it, so by the time there is a plan to inspect
        // the table has been created and the file written.
        let plan = state
            .create_logical_plan(query)
            .await
            .map_err(Error::from)?;
        require_read_only(&plan)?;
        if !self.row_scope.is_empty() && measures_execution(&plan) {
            return Err(Error::config(
                "EXPLAIN ANALYZE is not accepted on a scoped session: its operator metrics \
                 count the rows the scope removes, which are other parties' rows. Use EXPLAIN \
                 for the plan, or measure on an unscoped session",
            ));
        }
        Ok(DataFrame::new(state, plan))
    }

    /// The read mode this session was built with.
    pub fn read_mode(&self) -> ReadMode {
        self.mode
    }

    /// Run a query and keep the provenance of the result.
    ///
    /// The tier boundary and the tiers actually read are what make a figure
    /// reconcilable later. A `SUM` alone cannot say whether it crossed the
    /// boundary, and two identical queries a minute apart can read the same rows
    /// from different tiers.
    ///
    /// Both facts are already available at plan time, so this costs a plan walk
    /// rather than a second query.
    ///
    /// Everything [`sql`](Self::sql) says about caller-supplied text applies: it
    /// is refused unless it is a query, and a scan is confined by
    /// [`scoped`](Self::scoped) and
    /// [`MeterCatalog::isolated`](super::MeterCatalog::isolated) rather than by
    /// anything in the text.
    pub async fn query(&self, sql: &str) -> Result<super::QueryResult> {
        self.query_with_params(sql, Vec::new()).await
    }

    /// [`query`](Self::query) with positional parameters.
    ///
    /// Values reach the engine as bound parameters and are never concatenated
    /// into the SQL text, so a caller may pass a `malo_id` straight from
    /// a market message.
    pub async fn query_with_params(
        &self,
        sql: &str,
        params: Vec<datafusion::scalar::ScalarValue>,
    ) -> Result<super::QueryResult> {
        let watermark = match self.pinned_watermark {
            Some(pinned) => pinned,
            None => self.watermark().await?,
        };
        self.run(
            sql,
            params,
            vec![(self.config.name().to_string(), watermark)],
        )
        .await
    }

    /// What a statement would produce, **without running it**.
    ///
    /// Plans the query — so a syntax error, an unknown column or an unknown
    /// relation is reported here — and returns the schema it would produce, the
    /// boundary it would run against and the tiers it would read, then stops.
    ///
    /// This is what a surface needing a schema before any row should call.
    /// Answering such a request by executing the query makes an Arrow Flight
    /// client's ordinary `GetFlightInfo` → `DoGet` sequence cost two full scans,
    /// and makes "preparing" a statement run it.
    ///
    /// Planning still reads the tier boundary, and for the resolved table the
    /// per-file statistics that decide elision — a catalogue read rather than a
    /// scan, which is the right price for describing a statement.
    pub async fn describe(&self, sql: &str) -> Result<super::QueryDescription> {
        let watermark = match self.pinned_watermark {
            Some(pinned) => pinned,
            None => self.watermark().await?,
        };
        self.describe_with(sql, vec![(self.config.name().to_string(), watermark)])
            .await
    }

    /// [`describe`](Self::describe), attributed to the given boundaries.
    pub(crate) async fn describe_with(
        &self,
        sql: &str,
        watermarks: Vec<(String, TieringWatermark)>,
    ) -> Result<super::QueryDescription> {
        // The **physical** plan's schema, which is what `run` and `stream_at`
        // report. Taking the logical one instead would plan the statement twice
        // and let the surface that describes a query disagree with the surface
        // that runs it — about nullability, or field metadata — which is the one
        // thing a `describe` exists to rule out.
        let plan = self.plan_against(sql, Vec::new(), &watermarks).await?;
        let schema = plan.schema();

        Ok(super::QueryDescription::new(
            schema,
            watermarks,
            super::query::tiers_of(&plan),
            self.mode,
        ))
    }

    /// Plan and execute, attributing the result to the given boundaries.
    ///
    /// Split out so a [`MeterCatalog`] can run a statement that mentions several
    /// tables and have the result carry all of their watermarks — the same
    /// execution path, told the truth about how many boundaries were involved.
    ///
    /// [`MeterCatalog`]: super::MeterCatalog
    pub(crate) async fn run(
        &self,
        sql: &str,
        params: Vec<datafusion::scalar::ScalarValue>,
        watermarks: Vec<(String, TieringWatermark)>,
    ) -> Result<super::QueryResult> {
        let plan = self.plan_against(sql, params, &watermarks).await?;
        let schema = plan.schema();

        // Read off the plan before executing it: the plan *is* the tier decision,
        // it belongs to this query alone, and asking the providers afterwards
        // would race any other query in flight.
        let tiers = super::query::tiers_of(&plan);

        let batches = datafusion::physical_plan::collect(plan, self.ctx.task_ctx())
            .await
            .map_err(Error::from)?;

        Ok(super::QueryResult::new(
            batches, schema, watermarks, tiers, self.mode,
        ))
    }

    /// Run a query and **stream** its rows, keeping the provenance.
    ///
    /// [`query`](Self::query) collects every batch before returning one, which is
    /// right for the figures this store mostly produces — a settlement total, a
    /// daily curve, a completeness report all fit in memory by construction. It
    /// is wrong for the case where the rows *are* the answer: a BI tool pulling a
    /// year of quarter-hour readings over Flight SQL, or an export.
    ///
    /// This plans the statement, reads the provenance off the plan, and hands
    /// back a stream of batches. Operators such as sorts can retain input
    /// independently of how quickly the caller consumes output.
    ///
    /// The [`QueryDescription`] comes back **first**, before any row, because a
    /// caller that has to put the boundary on the wire needs it before it starts
    /// writing. It is the same type [`describe`](Self::describe) returns, so
    /// the two surfaces cannot disagree about what a statement produces.
    ///
    /// This is what Flight SQL serves, so it is the surface most likely to be
    /// handed **caller-supplied SQL**: confine the session with
    /// [`scoped`](Self::scoped) and
    /// [`MeterCatalog::isolated`](super::MeterCatalog::isolated).
    ///
    /// [`QueryDescription`]: super::QueryDescription
    pub async fn stream(
        &self,
        sql: &str,
    ) -> Result<(
        super::QueryDescription,
        datafusion::execution::SendableRecordBatchStream,
    )> {
        self.stream_with_params(sql, Vec::new()).await
    }

    /// [`stream`](Self::stream) with positional parameters.
    ///
    /// Values reach the engine bound, never concatenated into the SQL text, so a
    /// caller may pass a `malo_id` straight from a market message.
    pub async fn stream_with_params(
        &self,
        sql: &str,
        params: Vec<datafusion::scalar::ScalarValue>,
    ) -> Result<(
        super::QueryDescription,
        datafusion::execution::SendableRecordBatchStream,
    )> {
        super::SqlSurface::stream_sql(self, sql, params, None).await
    }

    /// The streaming counterpart of [`run`](Self::run), attributed to the given
    /// boundaries — so a [`MeterCatalog`] can stream a multi-table statement.
    ///
    /// [`MeterCatalog`]: super::MeterCatalog
    pub(crate) async fn stream_at(
        &self,
        sql: &str,
        params: Vec<datafusion::scalar::ScalarValue>,
        watermarks: Vec<(String, TieringWatermark)>,
        memory: Option<Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<(
        super::QueryDescription,
        datafusion::execution::SendableRecordBatchStream,
    )> {
        let plan = self.plan_against(sql, params, &watermarks).await?;
        let schema = plan.schema();
        // Off the plan, before execution: the plan *is* the tier decision, and
        // asking the providers afterwards would race any other query in flight.
        let tiers = super::query::tiers_of(&plan);

        let task = if let Some(pool) = memory {
            use datafusion::execution::{
                TaskContext,
                disk_manager::{DiskManager, DiskManagerMode},
                runtime_env::RuntimeEnvBuilder,
            };
            let runtime = RuntimeEnvBuilder::from_runtime_env(&self.ctx.runtime_env())
                .with_memory_pool(pool)
                .with_disk_manager_builder(
                    DiskManager::builder().with_mode(DiskManagerMode::Disabled),
                )
                .build_arc()?;
            Arc::new(TaskContext::from(&self.ctx).with_runtime(runtime))
        } else {
            self.ctx.task_ctx()
        };
        let stream = datafusion::physical_plan::execute_stream(plan, task).map_err(Error::from)?;

        Ok((
            super::QueryDescription::new(schema, watermarks, tiers, self.mode),
            stream,
        ))
    }

    /// Plan a statement, binding any parameters.
    /// Build a physical plan pinned to the boundaries the caller will report.
    ///
    /// The providers decide the tier split during **physical** planning, so the
    /// boundaries travel with the plan rather than being read a second time —
    /// see [`PlannedWatermarks`], which is where the argument lives.
    ///
    /// [`PlannedWatermarks`]: crate::planner::PlannedWatermarks
    pub(crate) async fn plan_against(
        &self,
        sql: &str,
        params: Vec<datafusion::scalar::ScalarValue>,
        watermarks: &[(String, TieringWatermark)],
    ) -> Result<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let mut frame = self.sql(sql).await?;
        if !params.is_empty() {
            frame = frame.with_param_values(params).map_err(Error::from)?;
        }
        if watermarks.is_empty() {
            return frame.create_physical_plan().await.map_err(Error::from);
        }

        let pinned = watermarks.iter().fold(
            crate::planner::PlannedWatermarks::default(),
            |acc, (table, watermark)| acc.with(table.clone(), *watermark),
        );
        let (mut state, logical) = frame.into_parts();
        state.config_mut().set_extension(Arc::new(pinned));
        state
            .create_physical_plan(&logical)
            .await
            .map_err(Error::from)
    }

    /// This store's validated configuration.
    pub fn config(&self) -> &ValidatedTableConfig {
        &self.config
    }

    /// Read one measuring point as the domain type.
    ///
    /// The typed path: rows come back version-resolved and tier-split, as
    /// a [`MeasurementSeries`] the `metering` crate computes with directly.
    ///
    /// # The identifier is parsed, not taken on trust
    ///
    /// A MaLo-ID carries a check digit, so a transposition in the one thing that
    /// selects *whose* readings come back is detectable — and this is the last
    /// place it can still be detected, because past here a wrong-but-plausible
    /// identifier simply returns an empty series and no error. Accepts either a
    /// string, which is checked here, or a [`MaloId`] already parsed at the
    /// caller's own boundary, which costs nothing:
    ///
    /// ```no_run
    /// # async fn f(store: &meterstore::MeterStore) -> meterstore::Result<()> {
    /// let series = store.series("41373559241")?.collect().await?;
    /// # Ok(()) }
    /// ```
    ///
    /// # A series is one channel of one reading
    ///
    /// `collect` **refuses** a range that spans two channels or two readings.
    /// A meter reporting import and export carries two OBIS codes at the same
    /// instants; a shared store carries a row per tenant; a Mehrfamilienhaus
    /// carries a row per Messlokation. Each of those is a second interval at the
    /// same instant, and [`MeasurementSeries`] has no way to say so — folded,
    /// `metering::aggregate` sums both and the month comes back doubled.
    ///
    /// Name the one you meant with
    /// [`obis`](super::SeriesQuery::obis) or
    /// [`column_eq`](super::SeriesQuery::column_eq), or confine the session with
    /// [`scoped`](Self::scoped). A column that is not in the merge key never
    /// splits a series, so a Bilanzkreis reassigned between two deliveries is
    /// still one series.
    ///
    /// [`MeasurementSeries`]: crate::delivery::MeasurementSeries
    /// [`MaloId`]: metering::ids::MaloId
    pub fn series<M>(&self, malo_id: M) -> Result<super::SeriesQuery<'_>>
    where
        M: TryInto<metering::ids::MaloId>,
        M::Error: std::fmt::Display,
    {
        Ok(super::SeriesQuery::new(
            self,
            crate::encode::parse_malo(malo_id)?,
        ))
    }
    /// Read one measuring point's **registers** as the domain type.
    ///
    /// The point counterpart of [`series`](Self::series), and a builder for the
    /// same reasons: a point table identifies a reading by its Messlokation, so a
    /// Marktlokation with two meters returns two registers at every instant and a
    /// caller needs to be able to name one — and "what does the meter read now"
    /// is the question a register is asked most often, which
    /// [`ReadingsQuery::latest`] answers with a `LIMIT 1` rather than by folding
    /// a decade.
    ///
    /// ```no_run
    /// # async fn f(store: &meterstore::MeterStore) -> meterstore::Result<()> {
    /// let now = store
    ///     .readings("41373559241")?
    ///     .melo("DE0001234567890123456789012345")?
    ///     .obis("1-8-0")?
    ///     .latest()
    ///     .await?;
    /// # let _ = now;
    /// # Ok(()) }
    /// ```
    ///
    /// Only a table declared
    /// [`TimeModel::Point`](crate::config::TimeModel::Point) has registers to
    /// read; an interval table refuses, because `value` means interval energy
    /// there.
    ///
    /// [`ReadingsQuery::latest`]: crate::session::ReadingsQuery::latest
    pub fn readings<M>(&self, malo_id: M) -> Result<super::ReadingsQuery<'_>>
    where
        M: TryInto<metering::ids::MaloId>,
        M::Error: std::fmt::Display,
    {
        self.require_time_model(crate::config::TimeModel::Point, "readings")?;
        Ok(super::ReadingsQuery::new(
            self,
            crate::encode::parse_malo(malo_id)?,
        ))
    }

    /// Completeness of every channel over a range.
    ///
    /// A missing interval is information, not an empty set. The expected count
    /// comes from each series' declared resolution and `metering`'s DST-aware
    /// calendar, so a 92-interval spring day is complete and a 96-interval autumn
    /// day is four short.
    ///
    /// Awaited directly for the plain report:
    ///
    /// ```no_run
    /// # async fn example(store: &meterstore::MeterStore) -> meterstore::Result<()> {
    /// # let (from, to) = (jiff::Timestamp::UNIX_EPOCH, jiff::Timestamp::UNIX_EPOCH);
    /// for row in store.completeness(from, to).await? {
    ///     if !row.is_complete() { /* … */ }
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// [`seen_since`](super::CompletenessQuery::seen_since) adds the one finding
    /// a range can never make about itself: a channel that delivered **nothing**
    /// produces no rows, so it is absent from the report rather than reported as
    /// empty — the strongest form of incompleteness, and the invisible one.
    ///
    /// [`malo`](super::CompletenessQuery::malo),
    /// [`obis`](super::CompletenessQuery::obis) and
    /// [`column_eq`](super::CompletenessQuery::column_eq) narrow it, in the scan
    /// rather than in the answer — a question about one meter should not cost a
    /// scan of the portfolio.
    ///
    /// # The range is the whole of what is judged
    ///
    /// Every balancing day between `from` and `to` counts, including days the
    /// channel delivered nothing on — which is what makes the report a check
    /// rather than a summary of what arrived.
    ///
    /// So a range reaching past the last delivery says so: run mid-month over a
    /// whole month, it reports the remainder as missing. Ask about a period that
    /// is over, or set `to` to the last settled instant. Consulting a clock
    /// instead would make one query answer differently over time.
    pub fn completeness(
        &self,
        from: jiff::Timestamp,
        to: jiff::Timestamp,
    ) -> super::CompletenessQuery<'_> {
        super::CompletenessQuery::new(self, from, to)
    }

    /// The resolved provider and merge-key discriminators a completeness run needs.
    pub(crate) async fn completeness_inputs(
        &self,
    ) -> Result<(
        std::sync::Arc<dyn datafusion::catalog::TableProvider>,
        String,
        Vec<String>,
    )> {
        let name = self.resolved_table();
        let resolved = self
            .ctx
            .table_provider(name.as_str())
            .await
            .map_err(Error::from)?;
        Ok((resolved, name, self.config.discriminator_columns()))
    }

    /// A session pinned to a past state, for a reproducible read.
    ///
    /// An Iceberg snapshot plus an optional version ceiling reconstructs what was
    /// known at a point in time, such as a settlement's Datenstand
    /// `[BK6-24-174 MaBiS Kap. 3.10 Tabelle 2]`.
    ///
    /// The returned store is **cold-only** and reads no PostgreSQL, because the
    /// hot tier keeps no history of itself: including it would make the answer
    /// depend on when the query ran.
    ///
    /// Pass `max_version` when the *domain* version axis must be pinned too. The
    /// snapshot alone pins what the store had been told; a snapshot taken after a
    /// correction landed holds both versions and resolution prefers the newer
    /// one, so without a ceiling a rerun reproduces the store's knowledge rather
    /// than the settlement's inputs.
    pub async fn as_of(
        &self,
        snapshot: crate::planner::SnapshotSelector,
        max_version: Option<crate::version::Version>,
    ) -> Result<Self> {
        // Resolved once, here, and the session pinned by id. Resolved again at
        // every scan, a later commit stamped at or before the instant — a writer
        // whose clock runs behind — or an expiry of the snapshot it chose would
        // make the session read a different snapshot from the one whose boundary
        // it reports. A bad selector fails here too, rather than inside the first
        // query as an opaque scan failure.
        let (snapshot_id, pinned_watermark) = self.cold.pin(self.config.name(), snapshot).await?;
        let snapshot = crate::planner::SnapshotSelector::Id(snapshot_id);

        // A reproducible read of a scoped store stays scoped, and keeps its
        // registry: a boundary that a derived session drops is not a boundary.
        // `to_builder` is where that list lives.
        let mut store = self
            .to_builder()
            .read_mode(ReadMode::AsOf {
                snapshot,
                max_version,
            })
            .build()
            .await?;
        store.pinned_watermark = Some(pinned_watermark);
        Ok(store)
    }

    /// A session that reads the data **as it was known at** `at`, across both tiers.
    ///
    /// The transaction-time counterpart to [`as_of`](Self::as_of). Where `as_of`
    /// pins the cold tier to an Iceberg snapshot and is therefore cold-only, this
    /// pins the row-level `recorded_at` axis every row carries in both tiers — so
    /// it answers "what did we believe at time `at`" for the recent (hot) window
    /// too, not only settled history. Only versions recorded at or before `at`
    /// enter resolution, so a correction delivered afterwards, and an interval
    /// first stored afterwards, are both invisible.
    ///
    /// Unlike `as_of` this pins no snapshot and needs no Iceberg machinery: it
    /// stays reproducible because archival only ever *moves* a row (with its
    /// `recorded_at`) between tiers, never rewrites the axis. The returned store
    /// reads at the current watermark; the ceiling, not the watermark, is what
    /// makes the read historical.
    pub async fn as_known_at(&self, at: jiff::Timestamp) -> Result<Self> {
        self.derive(ReadMode::AsKnownAt(at)).await
    }

    /// The same store, reading a different set of tiers.
    ///
    /// The general form of [`as_known_at`](Self::as_known_at), and the one a
    /// service reaches for when the *caller* chooses:
    /// [`Historical`](ReadMode::Historical) answers a reporting query off the
    /// lake with no load on the operational database, and
    /// [`Operational`](ReadMode::Operational) answers a monitoring query off the
    /// recent window without an Iceberg round trip.
    ///
    /// Everything else about the session carries over — the row scope, the
    /// subject registry, both tiers — because a boundary a derived session drops
    /// is not a boundary.
    ///
    /// [`AsOf`](ReadMode::AsOf) is **refused** here. It has to resolve its
    /// snapshot and walk back the boundary that snapshot published, neither of
    /// which a mode value carries; [`as_of`](Self::as_of) is that constructor and
    /// it takes the arguments it needs.
    pub async fn in_read_mode(&self, mode: ReadMode) -> Result<Self> {
        if let ReadMode::AsOf { .. } = mode {
            return Err(Error::config(
                "a pinned snapshot is not just a read mode: it has to be resolved, and \
                 the boundary it published has to be walked back from it, or a settlement \
                 rerun reports the epoch as the boundary it ran against. Use \
                 MeterStore::as_of, which does both",
            ));
        }
        self.derive(mode).await
    }

    /// A session over the same tiers, table and confinement, in another mode.
    ///
    /// Written once because every derived session has to carry the *same* things
    /// forward, and the failure of forgetting one is silent: a scoped store whose
    /// derived session dropped the scope answers caller-supplied SQL over every
    /// tenant.
    async fn derive(&self, mode: ReadMode) -> Result<Self> {
        self.to_builder().read_mode(mode).build().await
    }

    /// Everything a derived session has to carry forward, as a builder.
    ///
    /// **The single place that list is written**, and the reason it is single:
    /// five sessions derive from a store — [`as_of`](Self::as_of),
    /// [`in_read_mode`](Self::in_read_mode), [`scoped`](Self::scoped),
    /// [`in_own_session`](Self::in_own_session) and
    /// [`MeterCatalog`](super::MeterCatalog)'s rebuild — and a field one of them
    /// forgets is silent. A scoped store whose derived session dropped the scope
    /// answers caller-supplied SQL over every tenant.
    ///
    /// The session is deliberately **not** carried: a derived store gets its own
    /// unless a caller puts it back with [`session`](MeterStoreBuilder::session),
    /// which is what a catalog does to keep its tables in one. Nor is
    /// `pinned_watermark`, which belongs to a resolved snapshot rather than to
    /// the configuration.
    pub(crate) fn to_builder(&self) -> MeterStoreBuilder {
        let mut builder = MeterStoreBuilder::default()
            .hot(Arc::clone(&self.hot))
            .cold(Arc::clone(&self.cold), Arc::clone(&self.cold_provider))
            .table(self.config.clone())
            .read_mode(self.mode)
            .row_scope(self.row_scope.clone());
        if let Some(registry) = self.registry.clone() {
            builder = builder.subject_registry(registry);
        }
        builder
    }

    /// The row scope this store would have if confined to `column = value`.
    ///
    /// The check half of [`scoped`](Self::scoped), separated so a catalog can
    /// run it over **every** table before confining any of them: a scope applied
    /// to three tables and refused by the fourth would otherwise leave a caller
    /// holding a boundary that covers some of their data.
    pub(crate) fn narrowed_scope(
        &self,
        column: &str,
        value: &str,
    ) -> Result<Option<Vec<(String, datafusion::scalar::ScalarValue)>>> {
        let identity = self.config.discriminator_columns();
        if !identity.iter().any(|c| c == column) {
            let declared = match identity.is_empty() {
                true => "none are declared".to_string(),
                false => format!("this table is keyed by [{}]", identity.join(", ")),
            };
            return Err(Error::config(format!(
                "{column:?} is not part of the merge key of {}, so a session cannot be \
                 scoped to it — {declared}. Only a merge-key column partitions readings, \
                 and only then does filtering leave one reading's version history intact: \
                 scoping on an attribute would return a different resolved value, not \
                 fewer rows",
                self.config.name(),
            )));
        }

        // A scoped session can never come to see more than it already could.
        // Re-scoping the same column to a *different* value would do exactly
        // that — hand a tenant-scoped store to less-trusted code and it could
        // widen to any other tenant — so it is refused rather than replaced.
        // Refused rather than narrowed to nothing, too: `tenant = 'a' AND tenant
        // = 'b'` is a caller bug, and answering it with zero rows is the kind of
        // quiet answer this crate declines to give.
        let mut scope = self.row_scope.clone();
        if let Some((_, held)) = scope.iter().find(|(c, _)| c == column) {
            let held = match held {
                datafusion::scalar::ScalarValue::Utf8(Some(v)) => v.as_str(),
                other => {
                    return Err(Error::config(format!(
                        "this session is already scoped on {column:?} to a non-string value \
                     ({other:?}), which cannot be re-scoped"
                    )));
                }
            };
            if held != value {
                return Err(Error::config(format!(
                    "this session is already scoped to {column} = {held:?} and cannot be \
                     re-scoped to {value:?}. A scope only ever narrows: re-pointing one \
                     would let a handle that had been confined to a tenant reach another, \
                     which is the boundary it exists to be. Scope the store it was derived \
                     from instead"
                )));
            }
            // Same value: idempotent, so there is nothing to add.
            return Ok(None);
        }
        scope.push((
            column.to_string(),
            datafusion::scalar::ScalarValue::Utf8(Some(value.to_string())),
        ));
        Ok(Some(scope))
    }

    /// A session confined to one value of a **merge-key column**.
    ///
    /// ```no_run
    /// # async fn f(store: &meterstore::MeterStore, sql: &str, tenant: &str)
    /// #     -> meterstore::Result<()> {
    /// let scoped = store.scoped("tenant", tenant).await?;
    /// let rows = scoped.query(sql).await?;   // caller-supplied SQL, one tenant
    /// # Ok(()) }
    /// ```
    ///
    /// [`query`](Self::query) runs **caller-supplied SQL**, so a service exposing
    /// one has no way to confine the scan; refusing relations by name is a
    /// boundary that holds until someone adds a table. The predicate is injected
    /// into the plan and **enforced** below the projection instead, exactly as a
    /// transaction-time ceiling is — the engine never sees it, so no statement
    /// can omit it, alias around it or `UNION` past it.
    ///
    /// # Only a merge-key column
    ///
    /// That is version resolution rather than taste. A merge-key column
    /// partitions *readings*: filtering before ranking or after gives the same
    /// winner. An attribute column does not — a correction that changed a
    /// Bilanzkreis would have its version history sliced apart by the filter, so
    /// the scoped read would resolve to a value the unscoped read does not
    /// return. Fewer rows is the intent; a different number is not.
    ///
    /// In practice that is the declared identity columns, plus `melo_id` on a
    /// table that [identifies a reading by its
    /// Messlokation](crate::config::TableConfig::identify_by_melo) — which is
    /// how one meter of a Mehrfamilienhaus is handed to code that must not see
    /// the others.
    ///
    /// # It composes, and it does not come off
    ///
    /// [`as_of`](Self::as_of) and [`as_known_at`](Self::as_known_at) on a scoped
    /// store stay scoped. Scoping a second merge-key column narrows further;
    /// re-scoping one already fixed is refused unless the value is identical,
    /// because a handle that could be re-pointed at another tenant is not a
    /// boundary.
    ///
    /// # Writes are confined too
    ///
    /// [`append`](Self::append), [`append_readings`](Self::append_readings) and
    /// [`hot_writer`](Self::hot_writer) refuse a delivery whose scope column
    /// names another value, before anything is written. A late correction is
    /// reconciled against what the session can see, so a write outside the scope
    /// would be checked against none of the rows it could duplicate.
    pub async fn scoped(&self, column: &str, value: impl Into<String>) -> Result<Self> {
        // The check and the widened scope come from `narrowed_scope`, which a
        // catalog runs over every table before confining any of them — so the
        // rule about which columns may be scoped is stated once for both.
        let Some(scope) = self.narrowed_scope(column, &value.into())? else {
            // Already scoped to this exact value: idempotent.
            return self.in_own_session().await;
        };
        let mut store = self.to_builder().row_scope(scope).build().await?;
        store.pinned_watermark = self.pinned_watermark;
        Ok(store)
    }

    /// The same store over a **fresh session** holding only its own relations.
    ///
    /// The mechanism behind
    /// [`MeterCatalog::isolated`](super::MeterCatalog::isolated), and useful on
    /// its own to detach a store from a session it was built into. Every other
    /// property — read mode, row scope, pinned watermark, registry — is carried
    /// over; only the shared catalog is not.
    pub async fn in_own_session(&self) -> Result<Self> {
        let mut store = self.to_builder().build().await?;
        store.pinned_watermark = self.pinned_watermark;
        Ok(store)
    }

    /// The identity equalities every query in this session is confined to.
    pub fn row_scope(&self) -> &[(String, datafusion::scalar::ScalarValue)] {
        &self.row_scope
    }

    /// This table's binding for `meter_completeness`.
    pub(crate) fn completeness_binding(&self) -> super::completeness::CompletenessBinding {
        self.completeness.clone()
    }

    /// The current tier boundary.
    pub async fn watermark(&self) -> Result<TieringWatermark> {
        self.cold.watermark(self.config.name()).await
    }

    /// The deployment's declared extra columns.
    pub fn extra_columns(&self) -> Vec<crate::arrow::datatypes::Field> {
        self.config.extra_columns()
    }

    /// Write a series, routing each interval to the tier that owns it.
    ///
    /// This is the only safe way to record a **late correction** — a restated
    /// value for an interval that has already been archived. Such a row cannot
    /// go to PostgreSQL: it would sit below the watermark, where no query looks
    /// for it, so the correction would be silently ignored while appearing to
    /// have been accepted.
    ///
    /// Routing is by `from` against the current watermark, the same rule the
    /// query path uses, so a value is written to the tier that will be read.
    ///
    /// # This appends; it never overwrites
    ///
    /// **A correction is a new row at a higher `version`, not an update** — MSCONS
    /// corrects a value by versioning it, which is why the resolved `readings`
    /// relation applies latest-version-wins over the raw `readings_versions` one.
    /// A caller expecting update semantics gets an append, and the prior value
    /// stays readable, which is what makes a past settlement reproducible.
    /// Nothing here deletes.
    ///
    /// Writing the same `(merge key, version)` twice is a no-op rather than an
    /// error, because every ingest transport delivers at least once — in **both**
    /// tiers. PostgreSQL gets that from its primary key; the cold tier from a
    /// pre-flight read, since Iceberg has no constraints and a duplicate there is
    /// one version resolution cannot collapse. Writing a *different value* under
    /// an existing version is reported rather than kept: a version identifies one
    /// assertion.
    ///
    /// [`AppendOutcome::displacements`] covers both tiers, so a late correction
    /// reports what it displaced exactly as a current one does.
    ///
    /// By default the hot portion of a mixed batch commits before its cold
    /// portion. A later error returns the confirmed work in [`Error::PartialAppend`].
    /// [`TableConfig::require_single_tier`](crate::TableConfig::require_single_tier)
    /// rejects mixed batches before either portion is written.
    ///
    /// # The boundary is read twice, and that is the point
    ///
    /// With the default routing policy, archival
    /// can advance the boundary while the write is in flight — leaving an
    /// interval in PostgreSQL below the watermark, where no query looks. So the
    /// boundary is read **again** afterwards, and an append that lost the race
    /// routes a second time against the fresh one. Both writes are idempotent,
    /// so the second pass restores what the first wrote rather than duplicating
    /// it, and the returned outcome carries both rounds.
    ///
    /// For steady-state ingest of current data, [`hot_writer`](Self::hot_writer)
    /// reads the boundary once per run instead of twice per call, and refuses
    /// anything near it rather than routing — see there for when that trade is
    /// the right one and when it is not.
    ///
    /// Safe to repeat after any retryable failure: see *Retrying* on
    /// [`append_with`](Self::append_with).
    pub async fn append(&self, series: &[crate::encode::StoredSeries]) -> Result<AppendOutcome> {
        let mut confirmed = AppendOutcome::default();
        let result = self.append_into(series, &mut confirmed).await;
        confirmed.finish(result)
    }

    async fn append_into(
        &self,
        series: &[crate::encode::StoredSeries],
        confirmed: &mut AppendOutcome,
    ) -> Result<()> {
        self.require_current_knowledge("append")?;
        self.require_time_model(crate::config::TimeModel::Interval, "append")?;
        self.check_subject_refs(series).await?;

        self.require_melo(
            series
                .iter()
                .map(|s| (&s.series.malo_id, s.series.melo_id.is_some())),
        )?;
        self.require_in_scope(series.iter().map(|s| (s.series.melo_id.as_ref(), &s.extra)))?;

        for attempt in 0..BOUNDARY_ATTEMPTS {
            let watermark = self.watermark().await?;
            match self.append_routed(series, watermark, confirmed).await {
                // Archival detached a window this delivery routed into; nothing
                // was written. Route again against the boundary it publishes.
                Err(Error::BoundaryMoved { .. }) => {
                    if attempt + 1 < BOUNDARY_ATTEMPTS {
                        tokio::time::sleep(boundary_backoff(attempt)).await;
                    }
                    continue;
                }
                other => other?,
            };
            if self.config.requires_single_tier() {
                return Ok(());
            }
            let earliest_hot = series
                .iter()
                .flat_map(|s| s.series.intervals.iter().map(|i| i.from()))
                .filter(|from| *from >= watermark.get())
                .min();

            if !self.boundary_moved_under(watermark, earliest_hot).await? {
                return Ok(());
            }
        }
        Err(self.boundary_conflict())
    }

    /// [`append`](Self::append) against a boundary the caller has already read.
    async fn append_routed(
        &self,
        series: &[crate::encode::StoredSeries],
        watermark: TieringWatermark,
        confirmed: &mut AppendOutcome,
    ) -> Result<()> {
        let table = self.config.name();

        let mut hot = Vec::new();
        let mut cold = Vec::new();
        for stored in series {
            let (below, at_or_above): (Vec<_>, Vec<_>) = stored
                .series
                .intervals
                .iter()
                .cloned()
                .partition(|i| i.from() < watermark.get());

            if !at_or_above.is_empty() {
                let mut s = stored.clone();
                s.series.intervals = at_or_above;
                hot.push(s);
            }
            if !below.is_empty() {
                let mut s = stored.clone();
                s.series.intervals = below;
                cold.push(s);
            }
        }

        self.check_tiers(watermark, !hot.is_empty(), !cold.is_empty())?;
        let hot_before = confirmed.hot_rows;
        let cold_before = confirmed.cold_rows;
        if !hot.is_empty() {
            let batch = crate::encode::to_record_batch_for(&hot, &self.config)?;
            let reported = self.append_hot(batch, hot_starts(&hot)).await?;
            confirmed.hot_rows += reported
                .iter()
                .filter(|d| d.effect != crate::session::Effect::Duplicate)
                .count() as u64;
            confirmed.displacements.extend(reported);
        }
        if !cold.is_empty() {
            let batch = crate::encode::to_record_batch_for(&cold, &self.config)?;
            self.append_cold(&batch, confirmed).await?;
        }

        crate::observe::metrics().late_corrections.add(
            confirmed.cold_rows - cold_before,
            &crate::observe::table(table),
        );

        info!(
            table,
            hot = confirmed.hot_rows - hot_before,
            cold = confirmed.cold_rows - cold_before,
            "append routed"
        );
        Ok(())
    }

    /// Append readings and commit the application's own `statements` with them.
    ///
    /// The row an application writes **because** of a delivery — a receipt, an
    /// audit record, a booking — has to be durable exactly when the readings are.
    /// Written in a second transaction it is not: a crash between the two
    /// leaves one without the other, and the caller cannot close that window,
    /// because the store owns the connection. So the store runs the statements
    /// in its own transaction, after the readings and before the commit; a
    /// statement that fails writes nothing. See
    /// [`ApplicationStatement`](crate::ApplicationStatement) for what a statement
    /// may be.
    ///
    /// **Every interval must be at or above the watermark.** One PostgreSQL
    /// transaction keeps archival off the windows it reaches and publishes the
    /// batch — the [single-tier](crate::TableConfig::require_single_tier)
    /// write — because a routed [`append`](Self::append) commits its tiers
    /// separately and may write its hot half twice, and neither can carry a
    /// statement atomically. A batch reaching the cold tier is refused before
    /// anything is written: [`Error::MixedTierBatch`] when part of it does, a
    /// configuration error when all of it does, and a retryable
    /// [`Error::BoundaryMoved`] when archival advances past it meanwhile.
    ///
    /// # Retrying
    ///
    /// A serialization failure or deadlock is retried here, the statements
    /// re-run in each fresh transaction, before [`Error::ConcurrentWrite`]
    /// reaches the caller. Every failure says by
    /// [`is_retryable`](Error::is_retryable) whether repeating can succeed:
    /// [`LockTimeout`](Error::LockTimeout), `ConcurrentWrite`, `BoundaryMoved`
    /// and [`Storage`](Error::Storage) can; a refusal of the input —
    /// [`StatementFailed`](Error::StatementFailed) for a statement — cannot.
    /// **Repeating is safe even when the outcome is unknown**, a `Storage`
    /// failure at `COMMIT`: a write whose rows are already stored inserts
    /// nothing and runs no statement. The same holds for every write method.
    ///
    /// ```no_run
    /// use meterstore::{ApplicationStatement, MeterStore, Result};
    /// use meterstore::prelude::StoredSeries;
    ///
    /// async fn ingest(store: &MeterStore, delivery: &[StoredSeries], message_ref: &str) -> Result<()> {
    ///     let receipt = ApplicationStatement::new(
    ///         "INSERT INTO mscons_receipts (message_ref, received_at) VALUES ($1, now())",
    ///     )?
    ///     .bind(message_ref);
    ///     store.append_with(delivery, &[receipt]).await?;
    ///     Ok(())
    /// }
    /// ```
    pub async fn append_with(
        &self,
        series: &[crate::encode::StoredSeries],
        statements: &[crate::ApplicationStatement],
    ) -> Result<AppendOutcome> {
        self.require_current_knowledge("append_with")?;
        self.require_time_model(crate::config::TimeModel::Interval, "append_with")?;
        crate::statement::check_all(statements)?;
        self.require_melo(
            series
                .iter()
                .map(|s| (&s.series.malo_id, s.series.melo_id.is_some())),
        )?;
        self.require_in_scope(series.iter().map(|s| (s.series.melo_id.as_ref(), &s.extra)))?;
        self.check_subject_refs(series).await?;

        let starts = series
            .iter()
            .flat_map(|s| s.series.intervals.iter().map(|i| i.from()))
            .collect();
        self.append_hot_with(starts, statements, || {
            crate::encode::to_record_batch_for(series, &self.config)
        })
        .await
    }

    /// [`append_readings`](Self::append_readings), committing the application's
    /// own `statements` in the same PostgreSQL transaction, as
    /// [`append_with`](Self::append_with) does for intervals: the provenance
    /// log of a register reading `metering` formed after the Zählerstand chain
    /// is evidence only if it commits with the reading. Retried as
    /// [`append_with`](Self::append_with) is.
    pub async fn append_readings_with(
        &self,
        readings: &[crate::encode::StoredReadings],
        statements: &[crate::ApplicationStatement],
    ) -> Result<AppendOutcome> {
        self.require_current_knowledge("append_readings_with")?;
        self.require_time_model(crate::config::TimeModel::Point, "append_readings_with")?;
        crate::statement::check_all(statements)?;
        self.require_melo(readings.iter().map(|d| (&d.malo_id, d.melo_id.is_some())))?;
        self.require_in_scope(readings.iter().map(|d| (d.melo_id.as_ref(), &d.extra)))?;
        self.check_reading_subject_refs(readings).await?;

        let starts = readings
            .iter()
            .flat_map(|d| d.readings.iter().map(|r| r.at))
            .collect();
        self.append_hot_with(starts, statements, || {
            crate::encode::readings_to_record_batch_for(readings, &self.config)
        })
        .await
    }

    /// The single-tier hot write both `_with` forms share: every instant at or
    /// above the watermark, or nothing is written.
    async fn append_hot_with(
        &self,
        starts: Vec<jiff::Timestamp>,
        statements: &[crate::ApplicationStatement],
        batch: impl FnOnce() -> Result<crate::arrow::array::RecordBatch>,
    ) -> Result<AppendOutcome> {
        if starts.is_empty() {
            return Err(Error::encode(
                "intervals",
                "a write with statements names at least one interval or reading",
            ));
        }
        let watermark = self.watermark().await?;
        let cold = starts
            .iter()
            .filter(|from| **from < watermark.get())
            .count();
        if cold == starts.len() {
            return Err(cold_has_no_transaction(self.table(), watermark));
        }
        if cold != 0 {
            return Err(Error::MixedTierBatch {
                table: self.table().to_owned(),
                watermark,
            });
        }

        let batch = batch()?;
        let displacements = self
            .hot
            .append_single_tier(
                &self.config,
                &batch,
                self.cold.as_ref(),
                None,
                crate::ApplicationRows {
                    statements,
                    namespace: self.subject_namespace(),
                    subjects: &self.subjects_of(&batch)?,
                },
            )
            .await?;
        Ok(AppendOutcome {
            hot_rows: displacements
                .iter()
                .filter(|d| d.effect != crate::session::Effect::Duplicate)
                .count() as u64,
            cold_rows: 0,
            displacements,
        })
    }

    /// Publish authored values — corrections, Ersatzwerte, manual entries — if
    /// every slot still holds what its author reviewed: all of them, or none.
    ///
    /// The write for every value an operator **authors** — an Ersatzwert, a
    /// manual entry, an approved correction. Each series' `version` is the
    /// observed predecessor of every interval it carries, and
    /// [`Version::ABSENT`](crate::Version::ABSENT) names a slot that held
    /// nothing. The writer stores each slot's successor and no other version —
    /// `1` over an empty slot, `V + 1` over `V`, in the predecessor's scope — so
    /// an authored value ranks directly above what it replaced and below
    /// anything the sender issues later: a measurement delivered afterwards
    /// supersedes it. A day's gaps and replacements are one call, and several
    /// deliveries' slots may be mixed by passing one series per observed
    /// version. The full reading identity (including any tenant or meter
    /// discriminator) and version identify each predecessor: take them from the
    /// slots' resolved deliveries
    /// ([`collect_deliveries`](super::SeriesQuery::collect_deliveries)) or from
    /// earlier displacements.
    ///
    /// Every predecessor is checked inside the tier's one atomic unit — the hot
    /// writer's transaction, or the conditional snapshot commit below the
    /// watermark — so a slot that moved since the approval refuses the whole
    /// correction with [`Error::PredecessorMismatch`] naming that slot, and no
    /// slot gains a successor. The returned displacements are in input order.
    ///
    /// A correction lies on one side of the watermark: PostgreSQL and Iceberg
    /// share no transaction, so slots on both sides are refused with
    /// [`Error::MixedTierBatch`] before anything is written. An empty
    /// correction, or one naming a slot twice, is an [`Error::Encode`].
    ///
    /// **A retry is safe.** A slot whose history holds this correction's
    /// successor with the same values — the first attempt committed and its
    /// acknowledgement was lost, or another caller published the identical
    /// change, whether or not a later correction has superseded it since — is
    /// answered [`Effect::Duplicate`](super::Effect::Duplicate) and written
    /// nothing; only [`Effect::Superseded`](super::Effect::Superseded) or
    /// [`Effect::Inserted`](super::Effect::Inserted) says this call made the
    /// transition. A successor with other values is someone else's correction,
    /// and refused as above. The rest of the retry contract is
    /// *Retrying* on [`append_with`](Self::append_with).
    ///
    /// ```no_run
    /// use meterstore::{Error, Result};
    /// use meterstore::prelude::{MeterStore, StoredSeries};
    ///
    /// /// `approved` carries the replacement values, each series stamped with the
    /// /// version its slots were reviewed at.
    /// async fn publish(store: &MeterStore, approved: &[StoredSeries]) -> Result<bool> {
    ///     match store.correct_if_current(approved).await {
    ///         Ok(_) => Ok(true),
    ///         // Someone changed a slot after the review: nothing was written.
    ///         Err(Error::PredecessorMismatch { .. }) => Ok(false),
    ///         Err(error) => Err(error),
    ///     }
    /// }
    /// ```
    pub async fn correct_if_current(
        &self,
        corrections: &[crate::encode::StoredSeries],
    ) -> Result<Vec<super::Displacement>> {
        self.correct_if_current_with(corrections, &[]).await
    }

    /// [`correct_if_current`](Self::correct_if_current), committing the
    /// application's own `statements` in the same transaction.
    ///
    /// The audit record of a correction — who approved which change to which
    /// value — is only evidence if it cannot exist without the change, nor the
    /// change without it. Above the watermark the statements run in the
    /// PostgreSQL transaction that checks the predecessors and publishes the
    /// successors, after the rows and before the commit: a stale slot, a
    /// refused row or a failing statement leaves neither. They read the write's
    /// outcome from `meterstore_written`. A retry that finds the correction
    /// already published publishes nothing and runs no statement: the first
    /// attempt committed its statements with it. See
    /// [`ApplicationStatement`](crate::ApplicationStatement) for what a
    /// statement may be.
    ///
    /// Below the watermark the correction is an Iceberg commit, which shares no
    /// transaction with PostgreSQL. The store records an intent, runs the
    /// statements in a transaction held open across the Iceberg commit and
    /// commits it afterwards, so a failing statement still refuses the
    /// correction before it is published; a process that dies between the two
    /// commits leaves the intent for [`resolve_intents`](Self::resolve_intents),
    /// which runs the statements once if the commit landed and drops them if it
    /// did not. Without statements this is `correct_if_current`.
    ///
    /// ```no_run
    /// use meterstore::{ApplicationStatement, MeterStore, Result};
    /// use meterstore::prelude::StoredSeries;
    ///
    /// async fn publish(store: &MeterStore, approved: &[StoredSeries], by: &str) -> Result<()> {
    ///     let audit = ApplicationStatement::new(
    ///         "INSERT INTO correction_audit (approved_by, slots) VALUES ($1, $2)",
    ///     )?
    ///     .bind(by)
    ///     .bind(approved.iter().map(|s| s.series.intervals.len() as i64).sum::<i64>());
    ///     store.correct_if_current_with(approved, &[audit]).await?;
    ///     Ok(())
    /// }
    /// ```
    pub async fn correct_if_current_with(
        &self,
        corrections: &[crate::encode::StoredSeries],
        statements: &[crate::ApplicationStatement],
    ) -> Result<Vec<super::Displacement>> {
        self.require_current_knowledge("correct_if_current")?;
        crate::statement::check_all(statements)?;
        self.require_time_model(crate::config::TimeModel::Interval, "correct_if_current")?;
        let slots: usize = corrections.iter().map(|c| c.series.intervals.len()).sum();
        if slots == 0 {
            return Err(Error::encode(
                "intervals",
                "a conditional correction names at least one interval",
            ));
        }
        self.require_melo(
            corrections
                .iter()
                .map(|c| (&c.series.malo_id, c.series.melo_id.is_some())),
        )?;
        self.require_in_scope(
            corrections
                .iter()
                .map(|c| (c.series.melo_id.as_ref(), &c.extra)),
        )?;
        self.check_subject_refs(corrections).await?;

        // One predecessor per encoded row: the batch is laid out series by
        // series, interval by interval.
        let mut expected = Vec::with_capacity(slots);
        let mut successors = Vec::with_capacity(corrections.len());
        for correction in corrections {
            expected.extend(std::iter::repeat_n(
                correction.version.clone(),
                correction.series.intervals.len(),
            ));
            let mut successor = correction.clone();
            successor.version = correction.version.next()?;
            successors.push(successor);
        }
        let batch = crate::encode::to_record_batch_for(&successors, &self.config)?;

        // Two successors for one slot would both claim the same version.
        let identity = self.config.discriminator_columns();
        let keys = decode_cold_rows(&batch, &identity, &[])?;
        let mut seen = std::collections::HashSet::with_capacity(keys.len());
        if let Some(twice) = keys.iter().find(|row| !seen.insert(&row.key)) {
            return Err(Error::encode(
                "intervals",
                format!(
                    "a conditional correction names reading {} {} at {} twice",
                    twice.key.malo_id, twice.key.obis_code, twice.key.from
                ),
            ));
        }

        let watermark = self.watermark().await?;
        let hot = keys
            .iter()
            .filter(|row| row.key.from >= watermark.get())
            .count();
        if hot != 0 && hot != keys.len() {
            return Err(Error::MixedTierBatch {
                table: self.table().to_owned(),
                watermark,
            });
        }
        if hot != 0 {
            return self
                .hot
                .append_single_tier(
                    &self.config,
                    &batch,
                    self.cold.as_ref(),
                    Some(&expected),
                    crate::ApplicationRows {
                        statements,
                        namespace: self.subject_namespace(),
                        subjects: &self.subjects_of(&batch)?,
                    },
                )
                .await;
        }
        let lease = self.hot.cold_append_lease(self.table()).await?;
        let result = if lease.enforced() {
            // What an earlier writer left is settled first, while the lease is
            // held anyway. One that cannot be settled is that correction's
            // problem: this one's predecessor check reads stored readings, and
            // the statements of an intent write none.
            if let Err(error) = self.resolve_intents_held().await {
                warn!(table = self.table(), %error, "an earlier cold correction is not settled");
            }
            self.correct_cold_if_current(batch, &expected, statements)
                .await
        } else {
            Err(Error::config(format!(
                "{} requires an enforced cold-append lease for conditional corrections",
                self.table()
            )))
        };
        if let Err(error) = lease.release().await {
            warn!(table = self.table(), %error, "could not release the cold-append claim");
        }
        result
    }

    async fn correct_cold_if_current(
        &self,
        batch: crate::arrow::array::RecordBatch,
        expected: &[crate::ScopedVersion],
        statements: &[crate::ApplicationStatement],
    ) -> Result<Vec<super::Displacement>> {
        let table = self.table();
        let identity = self.config.discriminator_columns();
        let assertions: Vec<_> = self.config.assertion_column_names().collect();
        let incoming = decode_cold_rows(&batch, &identity, &assertions)?;
        let Some(head) = self.cold.current_snapshot_id(table).await? else {
            // An empty table holds no row for any slot: an expected version is
            // stale, and a table with no snapshot has no head to make the
            // commit conditional on, so a gap below its watermark cannot be
            // filled safely either.
            for (row, expected) in incoming.iter().zip(expected) {
                expected
                    .require_current(None, (&row.key.malo_id, &row.key.obis_code, row.key.from))?;
            }
            return Err(Error::config(format!(
                "{table} has no snapshot yet, so nothing lies below its watermark to fill"
            )));
        };
        let pinned = self.as_of(crate::SnapshotSelector::Id(head), None).await?;
        let decisions = pinned
            .reconcile_cold(incoming, &identity, &assertions, Some(expected))
            .await?;
        // Only the slots not already published: a retry whose first commit
        // landed decides every slot `Duplicate` and has nothing to append, and
        // appending them anyway would store each successor twice.
        let keep = crate::arrow::array::BooleanArray::from(
            decisions.iter().map(|d| d.write).collect::<Vec<_>>(),
        );
        let displacements: Vec<super::Displacement> =
            decisions.iter().map(|d| d.displacement.clone()).collect();
        if keep.true_count() > 0 {
            let fresh = crate::arrow::compute::filter_record_batch(&batch, &keep)?;
            let commit_id = uuid::Uuid::now_v7().to_string();

            // The statements run before the commit, in a transaction held open
            // across it, so one that fails refuses the correction while it can
            // still be withheld; the intent recorded first is what recovery
            // decides by if the process dies between the two commits.
            let staged = match statements {
                [] => None,
                _ => {
                    let intent = crate::tiering::store::ColdIntent {
                        table: table.to_owned(),
                        commit_id: commit_id.clone(),
                        base_snapshot: head,
                        namespace: self.subject_namespace().to_owned(),
                        subjects: self.subjects_of(&batch)?,
                        statements: serde_json::Value::Array(
                            statements
                                .iter()
                                .map(crate::ApplicationStatement::to_json)
                                .collect(),
                        )
                        .to_string(),
                        outcome: crate::statement::outcome_json(&displacements).to_string(),
                    };
                    let staged = self.hot.stage_cold_statements(&intent).await?;
                    Some((intent, staged))
                }
            };
            #[cfg(feature = "testkit")]
            if crate::testkit::interrupted(
                self.interrupt_key(),
                crate::testkit::Interrupt::BeforeCommit,
            ) {
                return Err(Error::Storage("interrupted before the cold commit".into()));
            }

            // Conditional on `head`: a commit since the check fails this one, so
            // every predecessor checked above is still the current version.
            let committed = self
                .cold
                .append_if_snapshot(
                    table,
                    head,
                    &commit_id,
                    crate::tiering::store::stream_of(vec![fresh]),
                    crate::tiering::store::WriteHints {
                        distinct_malo_ids: Some(
                            decisions
                                .iter()
                                .filter(|d| d.write)
                                .map(|d| &d.displacement.malo_id)
                                .collect::<std::collections::HashSet<_>>()
                                .len() as u64,
                        ),
                    },
                )
                .await;
            if let Err(error) = committed {
                // Not published, or not knowably: the open statements roll
                // back, and the intent is decided now, while the lease is still
                // held.
                if let Some((intent, staged)) = staged {
                    drop(staged);
                    if let Err(resolve) = self.settle_intent(&intent).await {
                        warn!(table, %resolve, "could not settle the intent of a failed cold correction");
                    }
                }
                return Err(error);
            }
            #[cfg(feature = "testkit")]
            if crate::testkit::interrupted(
                self.interrupt_key(),
                crate::testkit::Interrupt::AfterCommit,
            ) {
                return Err(Error::Storage("interrupted after the cold commit".into()));
            }
            if let Some((intent, staged)) = staged
                && let Err(error) = staged.commit().await
            {
                // Published, with its statements not yet committed: complete the
                // intent now rather than leave it to the next maintenance cycle.
                self.settle_intent(&intent).await.map_err(|resolve| {
                    Error::Storage(format!(
                        "{table}: the correction is published but its application statements \
                         did not commit ({error}) and could not be completed now ({resolve}); \
                         they are recorded and run on the next maintenance cycle"
                    ))
                })?;
            }
        }
        crate::observe::metrics()
            .late_corrections
            .add(keep.true_count() as u64, &crate::observe::table(table));
        Ok(displacements)
    }

    /// Settle the cold writes of this table that died between their Iceberg
    /// commit and their application statements, returning how many there were.
    ///
    /// A correction below the watermark records an intent before its Iceberg
    /// commit and deletes it with its statements after. An intent still present
    /// belongs to a writer that did not finish: its statements run now if the
    /// commit id is in the table's history, and are dropped once it can no longer
    /// get there — so they run exactly once exactly when the correction was
    /// published. While the snapshot the commit is conditional on is still the
    /// head, a request the catalogue has yet to apply would still be admitted, so
    /// an empty commit moves the head past it first.
    /// [`Maintenance`](crate::Maintenance) calls this every cycle, and every
    /// cold correction calls it first.
    ///
    /// Takes the table's cold-append lease, waiting for a writer that holds it,
    /// so an intent is never decided while its writer may still commit.
    ///
    /// Every intent is attempted. One that cannot be settled stays recorded, and
    /// stops neither the others nor a later correction.
    ///
    /// # Errors
    ///
    /// The first failure, after the last attempt: the catalogue's own, retryable,
    /// when it did not answer;
    /// [`Error::InvariantViolated`] for an intent whose base snapshot has been
    /// expired, which history can no longer decide; a failing statement as the
    /// write would have reported it.
    pub async fn resolve_intents(&self) -> Result<u64> {
        if !self.cold.has_warehouse() {
            return Ok(0);
        }
        let lease = self.hot.cold_append_lease(self.table()).await?;
        let result = if lease.enforced() {
            self.resolve_intents_held().await
        } else {
            Ok(0)
        };
        if let Err(error) = lease.release().await {
            warn!(table = self.table(), %error, "could not release the cold-append claim");
        }
        result
    }

    /// [`resolve_intents`](Self::resolve_intents) with the lease already held.
    async fn resolve_intents_held(&self) -> Result<u64> {
        let table = self.table();
        let mut settled = 0;
        let mut failure = None;
        for intent in &self.hot.pending_intents(table).await? {
            match self.settle_intent(intent).await {
                Ok(()) => {
                    settled += 1;
                    info!(table, commit_id = %intent.commit_id, "settled a cold correction's intent");
                }
                Err(error) => {
                    warn!(
                        table,
                        commit_id = %intent.commit_id,
                        %error,
                        "a cold correction's intent stays unsettled"
                    );
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(settled), Err)
    }

    /// Run one intent's statements if its commit landed, or drop them once it
    /// cannot land any more. The cold-append lease is held.
    async fn settle_intent(&self, intent: &crate::tiering::store::ColdIntent) -> Result<()> {
        use crate::tiering::store::CommitLanding;
        let table = self.table();
        let landing = || {
            self.cold
                .commit_landed(table, intent.base_snapshot, &intent.commit_id)
        };
        let mut found = landing().await?;
        if found == CommitLanding::Pending {
            // Either this commit or the withheld one takes the base; both are
            // conditional on it. A conflict says the other has.
            match self
                .cold
                .append_if_snapshot(
                    table,
                    intent.base_snapshot,
                    &uuid::Uuid::now_v7().to_string(),
                    crate::tiering::store::stream_of(Vec::new()),
                    crate::tiering::store::WriteHints::default(),
                )
                .await
            {
                Ok(_) | Err(Error::ConcurrentWrite) => found = landing().await?,
                Err(error) => return Err(error),
            }
        }
        match found {
            CommitLanding::Landed => self.hot.complete_intent(intent).await,
            CommitLanding::Absent => self.hot.abandon_intent(table, &intent.commit_id).await,
            CommitLanding::Pending => Err(Error::Storage(format!(
                "{table}: whether cold correction {} was published is not decided yet",
                intent.commit_id
            ))),
            CommitLanding::Unknown => Err(Error::InvariantViolated {
                table: table.to_owned(),
                detail: format!(
                    "cold correction {} left application statements, and snapshot {} it was \
                     conditional on has been expired, so whether it was published cannot be \
                     read from the table's history. Check for a snapshot whose summary carries \
                     meterstore.commit_id = {}, then complete or delete the row in \
                     meterstore_intents",
                    intent.commit_id, intent.base_snapshot, intent.commit_id
                ),
            }),
        }
    }

    /// The registry namespace this table's subject references belong to.
    fn subject_namespace(&self) -> &str {
        self.registry.as_ref().map_or("", |r| r.namespace())
    }

    /// The distinct subject references `batch` carries, in order; none without a
    /// registry.
    fn subjects_of(&self, batch: &crate::arrow::array::RecordBatch) -> Result<Vec<String>> {
        use crate::arrow::array::AsArray;
        let (Some(name), Some(_)) = (self.config.subject_column(), &self.registry) else {
            return Ok(Vec::new());
        };
        let Some(column) = batch.column_by_name(name) else {
            return Ok(Vec::new());
        };
        let column = crate::arrow::compute::cast(column, &crate::arrow::datatypes::DataType::Utf8)?;
        let distinct: std::collections::BTreeSet<&str> =
            column.as_string::<i32>().iter().flatten().collect();
        Ok(distinct.into_iter().map(str::to_owned).collect())
    }

    /// Append a **Zählerstandsgang** — register readings at instants.
    ///
    /// The point-series counterpart of [`append`](Self::append), routing each
    /// reading to the tier its instant belongs to.
    ///
    /// Only a table configured
    /// [`TimeModel::Point`](crate::config::TimeModel::Point) accepts these, and
    /// such a table refuses `append` in return: `value` is a cumulative register
    /// reading here and interval energy there, so one table holding both would
    /// have a column no aggregate could interpret.
    pub async fn append_readings(
        &self,
        readings: &[crate::encode::StoredReadings],
    ) -> Result<AppendOutcome> {
        let mut confirmed = AppendOutcome::default();
        let result = self.append_readings_into(readings, &mut confirmed).await;
        confirmed.finish(result)
    }

    async fn append_readings_into(
        &self,
        readings: &[crate::encode::StoredReadings],
        confirmed: &mut AppendOutcome,
    ) -> Result<()> {
        self.require_current_knowledge("append_readings")?;
        self.require_time_model(crate::config::TimeModel::Point, "append_readings")?;
        self.check_reading_subject_refs(readings).await?;

        self.require_melo(readings.iter().map(|d| (&d.malo_id, d.melo_id.is_some())))?;
        self.require_in_scope(readings.iter().map(|d| (d.melo_id.as_ref(), &d.extra)))?;

        for attempt in 0..BOUNDARY_ATTEMPTS {
            let watermark = self.watermark().await?;
            match self
                .append_readings_routed(readings, watermark, confirmed)
                .await
            {
                Err(Error::BoundaryMoved { .. }) => {
                    if attempt + 1 < BOUNDARY_ATTEMPTS {
                        tokio::time::sleep(boundary_backoff(attempt)).await;
                    }
                    continue;
                }
                other => other?,
            };
            if self.config.requires_single_tier() {
                return Ok(());
            }
            let earliest_hot = readings
                .iter()
                .flat_map(|d| d.readings.iter().map(|r| r.at))
                .filter(|at| *at >= watermark.get())
                .min();

            if !self.boundary_moved_under(watermark, earliest_hot).await? {
                return Ok(());
            }
        }
        Err(self.boundary_conflict())
    }

    /// [`append_readings`](Self::append_readings) against a boundary the caller
    /// has already read.
    async fn append_readings_routed(
        &self,
        readings: &[crate::encode::StoredReadings],
        watermark: TieringWatermark,
        confirmed: &mut AppendOutcome,
    ) -> Result<()> {
        let table = self.config.name();

        let mut hot = Vec::new();
        let mut cold = Vec::new();
        for delivery in readings {
            let (below, at_or_above): (Vec<_>, Vec<_>) = delivery
                .readings
                .iter()
                .cloned()
                .partition(|r| r.at < watermark.get());

            if !at_or_above.is_empty() {
                let mut d = delivery.clone();
                d.readings = at_or_above;
                hot.push(d);
            }
            if !below.is_empty() {
                let mut d = delivery.clone();
                d.readings = below;
                cold.push(d);
            }
        }

        self.check_tiers(watermark, !hot.is_empty(), !cold.is_empty())?;
        let hot_before = confirmed.hot_rows;
        let cold_before = confirmed.cold_rows;
        if !hot.is_empty() {
            let starts = hot
                .iter()
                .flat_map(|d| d.readings.iter().map(|r| r.at))
                .collect();
            let batch = crate::encode::readings_to_record_batch_for(&hot, &self.config)?;
            let reported = self.append_hot(batch, starts).await?;
            confirmed.hot_rows += reported
                .iter()
                .filter(|d| d.effect != crate::session::Effect::Duplicate)
                .count() as u64;
            confirmed.displacements.extend(reported);
        }

        if !cold.is_empty() {
            let batch = crate::encode::readings_to_record_batch_for(&cold, &self.config)?;
            self.append_cold(&batch, confirmed).await?;
        }

        crate::observe::metrics().late_corrections.add(
            confirmed.cold_rows - cold_before,
            &crate::observe::table(table),
        );

        info!(
            table,
            hot = confirmed.hot_rows - hot_before,
            cold = confirmed.cold_rows - cold_before,
            "readings routed"
        );
        Ok(())
    }

    fn check_tiers(&self, watermark: TieringWatermark, hot: bool, cold: bool) -> Result<()> {
        if self.config.requires_single_tier() && hot && cold {
            return Err(Error::MixedTierBatch {
                table: self.config.name().to_string(),
                watermark,
            });
        }
        Ok(())
    }

    async fn append_hot(
        &self,
        batch: crate::arrow::array::RecordBatch,
        starts: Vec<Timestamp>,
    ) -> Result<Vec<super::Displacement>> {
        if self.config.requires_single_tier() {
            return self
                .hot
                .append_single_tier(
                    &self.config,
                    &batch,
                    self.cold.as_ref(),
                    None,
                    Default::default(),
                )
                .await;
        }
        let table = self.config.name();
        let step = self.config.archival_step();
        for window in crate::watermark::windows_of(starts, step)? {
            self.hot
                .ensure_partitions(table, window, window + step, step)
                .await?;
        }
        self.hot
            .append_reporting(table, &self.config.merge_key(), &[batch])
            .await
    }

    /// Whether archival moved the tier boundary past a row this append just
    /// wrote to PostgreSQL.
    ///
    /// Routing reads the boundary before the write; archival advances it by
    /// committing to Iceberg, a different system sharing no transaction with the
    /// insert. An insert into a window being detached finds no partition and
    /// is a retryable [`Error::BoundaryMoved`], and a window already reclaimed is
    /// never created again (`ensure_partitions` refuses below the reclaimed mark).
    /// What is left is a hot tier that keeps no reclaimed mark, where a dropped
    /// window can be recreated and the row land below the boundary, where no
    /// query looks.
    ///
    /// So the boundary is read again afterwards, at the cost of a second catalog
    /// load. `true` sends the caller round with the fresh one; both writes are
    /// idempotent, so the second pass restores rather than duplicates.
    /// [`hot_writer`](Self::hot_writer) pays once per run and refuses anything
    /// near the boundary instead.
    async fn boundary_moved_under(
        &self,
        routed_against: TieringWatermark,
        earliest_hot: Option<jiff::Timestamp>,
    ) -> Result<bool> {
        // Nothing went to the hot tier, so nothing can be below the boundary.
        let Some(earliest) = earliest_hot else {
            return Ok(false);
        };

        let fresh = self.watermark().await?;
        if earliest >= fresh.get() {
            return Ok(false);
        }

        warn!(
            table = self.config.name(),
            routed_against = %routed_against,
            now = %fresh,
            earliest = %earliest,
            "the tier boundary advanced while this append was writing; re-routing"
        );
        Ok(true)
    }

    /// The failure a write that keeps losing to archival ends in.
    fn boundary_conflict(&self) -> Error {
        Error::boundary_moved_exhausted(
            self.config.name(),
            format!(
                "archival was moving the tiering boundary through the window this \
                 append writes into on each of {BOUNDARY_ATTEMPTS} attempts — detaching \
                 it, or committing past it. The intervals sit exactly where archival is \
                 working: retry once the run has committed"
            ),
        )
    }

    /// Refuse a delivery that names no Messlokation on a table keyed by it.
    ///
    /// The hot table's `NOT NULL` would catch it, and the message would be about
    /// a column constraint rather than about a Marktlokation being measured by
    /// more than one meter. The check is per delivery, not per row: a
    /// Messlokation is a property of the delivery.
    fn require_melo<'a>(
        &self,
        deliveries: impl IntoIterator<Item = (&'a metering::ids::MaloId, bool)>,
    ) -> Result<()> {
        if !self.config.melo_in_merge_key() {
            return Ok(());
        }
        for (malo, named) in deliveries {
            if !named {
                return Err(Error::encode(
                    crate::encode::schema::col::MELO_ID,
                    format!(
                        "{malo}: {} identifies a reading by its Messlokation and this \
                         delivery names none. A Marktlokation may be measured by several, \
                         so without it two meters' registers are one reading. Set it with \
                         with_melo_id, or declare TableConfig::identify_by_melo(false) if \
                         this deployment holds exactly one Messlokation per Marktlokation",
                        self.config.name(),
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Refuse a delivery outside this session's [row scope](Self::scoped).
    ///
    /// A scope confines what the handle can reach, writes included. A handle
    /// confined to tenant `a` that could write tenant `b`'s readings would be
    /// no boundary — and its late corrections would be reconciled against only
    /// tenant `a`'s stored rows, so a redelivered tenant-`b` reading would find
    /// nothing stored and be written a second time.
    ///
    /// Scope columns are merge-key columns, so each is a property of the
    /// delivery: `melo_id` of the series, an identity column of its `extra`.
    fn require_in_scope<'a>(
        &self,
        deliveries: impl IntoIterator<
            Item = (
                Option<&'a metering::ids::MeloId>,
                &'a std::collections::BTreeMap<String, datafusion::scalar::ScalarValue>,
            ),
        >,
    ) -> Result<()> {
        if self.row_scope.is_empty() {
            return Ok(());
        }
        for (melo, extra) in deliveries {
            for (column, scoped) in &self.row_scope {
                let delivered = match column.as_str() {
                    crate::encode::schema::col::MELO_ID => {
                        melo.map(|m| datafusion::scalar::ScalarValue::Utf8(Some(m.to_string())))
                    }
                    _ => extra.get(column).cloned(),
                };
                if delivered.as_ref() != Some(scoped) {
                    return Err(Error::config(format!(
                        "this session is scoped to {column} = {scoped} and this delivery \
                         names {}. A scoped handle writes only inside its scope; write \
                         through the store it was derived from",
                        delivered.map_or_else(|| "none".to_string(), |v| v.to_string()),
                    )));
                }
            }
        }
        Ok(())
    }

    /// Refuse a write whose shape is not the one this table was declared for.
    ///
    /// `value` means interval energy on one and a cumulative register reading on
    /// the other, so a table holding both would carry a column no aggregate
    /// could interpret. The two write paths therefore check rather than adapt.
    fn require_time_model(&self, wanted: crate::config::TimeModel, operation: &str) -> Result<()> {
        let actual = self.config.time_model();
        if actual == wanted {
            return Ok(());
        }
        Err(Error::config(format!(
            "{} is declared {actual}, so {operation} is not the write path for it. \
             `value` is interval energy on an INTERVAL table and a cumulative register \
             reading on a POINT one, so one table cannot hold both: summing the two \
             together produces a number with no meaning that looks exactly like a \
             consumption total. Declare a second table with \
             TableConfig::time_model({wanted})",
            self.config.name(),
        )))
    }

    /// [`check_subject_refs`](Self::check_subject_refs) over a point delivery.
    async fn check_reading_subject_refs(
        &self,
        readings: &[crate::encode::StoredReadings],
    ) -> Result<()> {
        let (Some(column), Some(registry)) = (self.config.subject_column(), &self.registry) else {
            return Ok(());
        };
        let mut refs = std::collections::BTreeSet::new();
        for delivery in readings {
            let Some(datafusion::scalar::ScalarValue::Utf8(Some(value))) =
                delivery.extra.get(column)
            else {
                continue;
            };
            let subject = crate::erasure::SubjectRef::new(value.clone())?;
            for reading in &delivery.readings {
                check_subject_epoch(&subject, reading.at, delivery.sparte)?;
            }
            refs.insert(value.clone());
        }
        self.check_refs_resolve(registry, refs).await
    }

    /// Open a bulk writer for **current** interval data.
    ///
    /// [`append`](Self::append) is the correct entry point for a delivery that
    /// might contain a late correction, and it pays for that on every call: it
    /// reads the tier boundary, which means loading Iceberg table metadata. For
    /// a service landing MSCONS or iMSys batches continuously that round trip is
    /// per *batch*, not per row — one catalog load per 96 values if a batch is
    /// one meter-day.
    ///
    /// The default routing policy reads the boundary once per writer.
    /// A [single-tier table](crate::TableConfig::require_single_tier) reads it
    /// again for each batch, and keeps archival off the windows the batch reaches
    /// until it commits.
    ///
    /// # Why reusing a boundary is safe here, and where it stops being
    ///
    /// The writer **refuses** any interval below the boundary it was opened at
    /// rather than routing it, which is the whole safety argument: routing on a
    /// stale boundary could place a row below the true watermark, where no query
    /// looks; refusing cannot. The refusal names the interval and points at
    /// [`append`](Self::append).
    ///
    /// The watermark is monotonic, so the risk is a row accepted here that
    /// the true boundary has since passed. The margin is the **settlement lag** —
    /// archival never closes a window newer than `now - settlement_lag`, a week
    /// by default, while current data has `from` near now. Reopen per ingest run
    /// rather than caching a writer for the process lifetime;
    /// [`verify_invariant`](StoreAdmin::verify_invariant) is the backstop.
    ///
    /// That margin is thinnest in a **backfill**, whose `from` is old, and a
    /// **catch-up**, where archival advances several windows at once. Neither is
    /// what this writer is for: [`append`](Self::append) re-reads the boundary
    /// afterwards and re-routes, which is the cost this method exists to avoid.
    ///
    /// # This is also the write contract
    ///
    /// Writing with your own driver means reproducing the hot schema, its primary
    /// key, the canonical-OBIS `CHECK`, the Sparte/unit code lists and the
    /// intra-version overlap exclusion — a contract carried in prose, where drift
    /// shows up as readings that silently fail to supersede. Going through
    /// [`StoredSeries`] makes it compiler-checked instead.
    ///
    /// [`StoredSeries`]: crate::encode::StoredSeries
    pub async fn hot_writer(&self) -> Result<HotWriter<'_>> {
        self.require_current_knowledge("hot_writer")?;
        self.require_time_model(crate::config::TimeModel::Interval, "hot_writer")?;
        Ok(HotWriter {
            store: self,
            watermark: std::sync::Mutex::new(self.watermark().await?),
            ensured: Default::default(),
        })
    }

    /// This store's operational surface: setup, archival, maintenance, teardown.
    ///
    /// Everything a *deployment* does to a table rather than what an application
    /// does with its readings — `create_tables`, `archive`, `expire_snapshots`,
    /// `status`, `purge_table` and the rest. Kept behind one call so the surface
    /// a caller reads and writes through stays the size of that job, and so the
    /// operation that destroys a table is not adjacent to the one that queries
    /// it.
    ///
    /// Free to make and borrows this store, so it is written inline:
    /// `store.admin().archive(now, 8).await?`.
    #[must_use]
    pub const fn admin(&self) -> StoreAdmin<'_> {
        StoreAdmin { store: self }
    }

    /// The registry this table's subject column resolves against.
    ///
    /// Tables sharing a registry namespace can share a mapping. Unlinking
    /// that mapping through any one table would affect all of them.
    ///
    /// [`MeterCatalog`](crate::MeterCatalog) is the deployment handle and
    /// carries the operations. This is here for a deployment that builds one
    /// store and never a catalog, which cannot otherwise reach the registry it
    /// handed to the builder — or never held, having come from a configuration
    /// file.
    pub fn subject_registry(&self) -> Option<&crate::erasure::SubjectRegistry> {
        self.registry.as_ref()
    }

    /// Refuse an operation whose *decision* is a query against this session,
    /// when the session is not reading current best knowledge.
    ///
    /// [`as_of`](Self::as_of) and [`as_known_at`](Self::as_known_at) return a
    /// store pinned to a past state, and [`Historical`]/[`Operational`] restrict
    /// which tiers are read. Those are **reading** postures, and two kinds of
    /// operation must not run through one.
    ///
    /// **The write path.** Every check it makes — that a replay is a replay, that
    /// a reading carries one operator, what the write displaced — is a
    /// query against this session, so it would be answered from the pinned or
    /// half-visible view rather than from what is actually stored. The rows would
    /// land in the real table; only the reasoning about them would be wrong.
    ///
    /// The **retention sweep** is deliberately not one of them. The collection
    /// year lives on the mapping row, so what comes due is a calendar fact about
    /// a `(subject, year)` pair rather than a query — it consults no reading and
    /// gives the same answer through any handle. A sweep that took its due-date
    /// from `max(from)` over the session running it would be the one operation
    /// where a restricted view destroys data rather than misreporting it, which
    /// is why the epoch is stored rather than derived.
    ///
    /// The store the pinned one was derived from is unrestricted, so the fix is
    /// always to hold on to it rather than to reach through the derived handle.
    ///
    /// [`Historical`]: crate::planner::ReadMode::Historical
    /// [`Operational`]: crate::planner::ReadMode::Operational
    pub(crate) fn require_current_knowledge(&self, operation: &str) -> Result<()> {
        if self.mode == ReadMode::Unified {
            return Ok(());
        }
        Err(Error::config(format!(
            "{operation} is not available on a session in {:?} mode: this store reads a \
             pinned or restricted view, and the decision it makes is a query against what \
             the session can see — a replay, a second operator and a displacement \
             report would all be settled from the wrong state. Use the store this one was \
             derived from",
            self.mode,
        )))
    }

    /// Hold one claim across replay detection and publication.
    async fn append_cold(
        &self,
        batch: &crate::arrow::array::RecordBatch,
        outcome: &mut AppendOutcome,
    ) -> Result<()> {
        let table = self.config.name();
        let lease = self.hot.cold_append_lease(table).await?;
        let result = if self.config.requires_single_tier() && !lease.enforced() {
            Err(Error::config(format!(
                "{table} requires an enforced cold-append lease for single-tier writes"
            )))
        } else {
            self.write_cold(batch, outcome).await
        };
        if let Err(error) = lease.release().await {
            warn!(table, %error, "could not release the cold-append claim");
        }
        result
    }

    /// Reconcile the encoded delivery under the cold-append lease. Both time
    /// models compare the exact representation the writer would publish,
    /// including canonical identifiers and nullable assertion attributes.
    async fn write_cold(
        &self,
        batch: &crate::arrow::array::RecordBatch,
        outcome: &mut AppendOutcome,
    ) -> Result<()> {
        let table = self.config.name();
        let assertions: Vec<_> = self.config.assertion_column_names().collect();
        let identity = self.config.discriminator_columns();
        let incoming = decode_cold_rows(batch, &identity, &assertions)?;
        let reconciled = self
            .reconcile_cold(incoming, &identity, &assertions, None)
            .await?;
        let keep = crate::arrow::array::BooleanArray::from(
            reconciled
                .iter()
                .map(|decision| decision.write)
                .collect::<Vec<_>>(),
        );
        crate::observe::metrics()
            .rows_deduplicated
            .add(keep.false_count() as u64, &crate::observe::table(table));
        if keep.true_count() > 0 {
            let fresh = crate::arrow::compute::filter_record_batch(batch, &keep)?;
            let batch = crate::encode::sorted_for_storage(&fresh)?;
            // Appended without moving the watermark: the boundary is about which
            // range each tier owns, and a correction does not change that. The batch
            // is in memory, so the bloom-filter hint is exact.
            let hints = crate::tiering::store::WriteHints {
                distinct_malo_ids: Some(crate::encode::distinct_malo_ids(std::slice::from_ref(
                    &batch,
                ))),
            };
            outcome.cold_rows += self
                .cold
                .append_only(table, crate::tiering::store::stream_of(vec![batch]), hints)
                .await?
                .rows;
        }
        // A candidate row becomes a confirmed effect only once the catalog
        // acknowledges publication. A batch of duplicates needs only its read.
        outcome
            .displacements
            .extend(reconciled.into_iter().map(|row| row.displacement));
        Ok(())
    }

    /// Read what the cold tier already holds for the readings a delivery
    /// asserts, and decide what may be written.
    ///
    /// The hot tier gets this from the database: a primary key on
    /// `(merge key, version)` makes a redelivery a no-op, and an exclusion
    /// constraint refuses a second operator for one reading. **Iceberg
    /// has no constraints**, and [`append`](Self::append) routes a
    /// below-watermark interval straight to it — so a late correction, the
    /// delivery most likely to carry a stale operator *and* most likely to be
    /// replayed, would otherwise reach the one tier that cannot refuse either.
    ///
    /// Three outcomes, and the prior state that produced them:
    ///
    /// - **A second operator** for one reading. Versions from two scopes
    ///   are incomparable, so both survive resolution and every sum doubles.
    /// - **A redelivery** — already stored at this exact `(merge key, version)`.
    ///   Reported [`Duplicate`](crate::session::Effect::Duplicate) and dropped,
    ///   because resolution ranks one row per *version* and a duplicate makes
    ///   two winners.
    /// - **A different value or assertion attribute under an existing version**, which is a producer
    ///   error: a version identifies one assertion.
    ///
    /// # Keyed on the full merge key
    ///
    /// Identity columns included, as the hot tier's exclusion constraint is. The
    /// coarser `(malo_id, obis_code, from)` looks safer and is not: it would drop
    /// a second tenant's reading as a duplicate of the first.
    ///
    /// # Cost
    ///
    /// One query, scoped to the measuring points and archival windows being
    /// written, so it is proportional to the correction rather than to the
    /// history. The whole window rather than the exact range: a stored span that
    /// begins before the first row can still reach into it, and the window's
    /// files are the ones read either way.
    async fn reconcile_cold(
        &self,
        incoming: Vec<IncomingRow>,
        identity: &[String],
        assertions: &[&str],
        expected: Option<&[crate::ScopedVersion]>,
    ) -> Result<Vec<ColdOutcome>> {
        use crate::session::{Displacement, Effect, StoredValue};
        use datafusion::scalar::ScalarValue;

        let mut malo_ids: std::collections::BTreeSet<String> = Default::default();
        let (mut lo, mut hi) = (None::<Timestamp>, None::<Timestamp>);
        for row in &incoming {
            malo_ids.insert(row.key.malo_id.clone());
            lo = Some(lo.map_or(row.key.from, |v: Timestamp| v.min(row.key.from)));
            hi = Some(hi.map_or(row.key.from, |v: Timestamp| v.max(row.key.from)));
        }

        let (Some(lo), Some(hi)) = (lo, hi) else {
            return Ok(Vec::new());
        };
        let step = self.config.archival_step();
        let lo = crate::watermark::align_to_step(lo, step)?;
        let hi = crate::watermark::align_to_step(hi, step)? + step;

        // Every stored version for the affected readings, not just the winner:
        // the winner alone cannot say whether *this* version is already present,
        // which is what separates a replay from a backfill.
        //
        // Parameterised throughout — a `malo_id` reaching here came off a market
        // message.
        let mut params: Vec<ScalarValue> = vec![
            crate::encode::schema::timestamp_scalar(lo),
            crate::encode::schema::timestamp_scalar(hi),
        ];
        let mut placeholders = Vec::with_capacity(malo_ids.len());
        for (i, malo) in malo_ids.iter().enumerate() {
            params.push(ScalarValue::Utf8(Some(malo.clone())));
            placeholders.push(format!("${}", i + 3));
        }

        use crate::encode::schema::col;
        // `melo_id` is selected unconditionally above — it is compared on every
        // table, keyed by it or not — so listing it again here would put two
        // columns of one name in the result schema.
        let identity_select = identity
            .iter()
            .map(String::as_str)
            .chain(assertions.iter().copied())
            .filter(|c| *c != col::MELO_ID)
            .map(|c| format!(r#", "{c}""#))
            .collect::<String>();
        let sql = format!(
            r#"SELECT "{malo}", "{obis}", "{from}", "{value}", "{unit}", "{quality}",
                      "{version}", "{scope}", "{recorded}", "{melo}", "to"{identity_select}
               FROM {raw}
               WHERE "{from}" >= $1 AND "{from}" < $2
                 AND "{malo}" IN ({places})"#,
            malo = col::MALO_ID,
            melo = col::MELO_ID,
            obis = col::OBIS_CODE,
            from = col::FROM,
            value = col::VALUE,
            unit = col::UNIT,
            quality = col::QUALITY,
            version = col::VERSION,
            scope = col::VERSION_SCOPE,
            recorded = col::RECORDED_AT,
            raw = raw_name(self.config.name()),
            places = placeholders.join(", "),
        );

        let existing = self.query_with_params(&sql, params).await?;

        // The highest version stored per reading, and every version stored for
        // it: the first decides displacement, the second decides replay.
        let mut current: std::collections::HashMap<ColdKey, StoredValue> = Default::default();
        let mut stored_versions = std::collections::HashMap::new();
        let mut spans = Spans::default();

        for batch in existing.batches() {
            for row in decode_cold_rows(batch, identity, assertions)? {
                let IncomingRow {
                    key,
                    written: held,
                    melo,
                    ..
                } = row;
                match current.get(&key) {
                    // Two scopes already stored for one reading: the versions are
                    // not comparable, so both survive resolution and every sum
                    // over them doubles. The table is already in that state, so
                    // this is reported rather than attributed to the delivery.
                    Some(best) if best.version.scope() != held.version.scope() => {
                        return Err(Error::InvariantViolated {
                            table: self.config.name().to_string(),
                            detail: format!(
                                "reading {} {} at {} is stored under two version scopes, \
                                 {} and {} — versions are comparable only within one scope, \
                                 so both survive resolution and double every sum over them",
                                key.malo_id,
                                key.obis_code,
                                key.from,
                                best.version.scope(),
                                held.version.scope(),
                            ),
                        });
                    }
                    Some(best)
                        if best.version.try_cmp(&held.version)? != std::cmp::Ordering::Less => {}
                    _ => {
                        current.insert(key.clone(), held.clone());
                    }
                }
                spans.insert(&key, &held);
                stored_versions.insert((key, held.version.version().get()), (held, melo));
            }
        }

        if expected.is_some_and(|e| e.len() != incoming.len()) {
            return Err(Error::encode(
                "intervals",
                "a conditional correction names one predecessor per row",
            ));
        }
        let mut out = Vec::with_capacity(incoming.len());
        for (position, row) in incoming.into_iter().enumerate() {
            if let Some(expected) = expected.and_then(|e| e.get(position)) {
                // A retry whose first commit landed finds its own successor in
                // the reading's history — current or since superseded: answered
                // as the replay below, not refused as stale.
                let replay = stored_versions
                    .get(&(row.key.clone(), row.written.version.version().get()))
                    .map(|(held, _)| held);
                if !replay.is_some_and(|held| held.already_publishes(&row.written)) {
                    let held = current.get(&row.key);
                    expected.require_current(
                        held.map(|held| &held.version),
                        (&row.key.malo_id, &row.key.obis_code, row.key.from),
                    )?;
                }
            }
            let version = row.written.version.version().get();

            if let Some(held) = current.get(&row.key)
                && held.version.scope().operator() != row.written.version.scope().operator()
            {
                return Err(Error::IntegrityViolation {
                    table: self.config.name().to_string(),
                    constraint: Some("one_operator_per_reading".to_string()),
                    detail: format!(
                        "reading {} {} at {} is already stored under operator {} \
                     but this delivery asserts {}. A version is comparable only \
                     within its (operator, month) scope, so both would survive resolution \
                     and double every sum over them. Check that the scope carries the \
                     party that assigned the version (NAD+MS) rather than a forwarding party or a tenant",
                        row.key.malo_id,
                        row.key.obis_code,
                        row.key.from,
                        held.version.scope().operator(),
                        row.written.version.scope().operator(),
                    ),
                });
            }

            // Already stored at this exact version. A replay is ordinary; a
            // restated value is a producer error.
            if let Some((held, stored)) = stored_versions.get(&(row.key.clone(), version)) {
                if *stored != row.melo {
                    // A delivery the store refused, not a state the store is in:
                    // the cold-tier twin of the hot path's `melo_id` check.
                    return Err(Error::IntegrityViolation {
                        table: self.config.name().to_string(),
                        constraint: Some("melo_identifies_the_reading".to_string()),
                        detail: format!(
                            "reading {} {} at {} is already stored at version {version} for \
                             Messlokation {:?} but this delivery names {:?}. A Marktlokation \
                             may be measured by several Messlokationen, and this table does \
                             not identify a reading by its — so two meters' registers share \
                             a merge key and one of them is read as a replay of the other. \
                             Declare TableConfig::identify_by_melo(true)",
                            row.key.malo_id,
                            row.key.obis_code,
                            row.key.from,
                            stored.as_deref().unwrap_or("<none>"),
                            row.melo.as_deref().unwrap_or("<none>"),
                        ),
                    });
                }
                if let Some(field) =
                    held.differing_assertion_field(&row.written, self.config.replay_fields())
                {
                    return Err(Error::IntegrityViolation {
                        table: self.config.name().to_string(),
                        constraint: Some("version_identifies_one_assertion".to_string()),
                        detail: format!(
                            "reading {} {} at {} has a different {field:?} at version {version}. A corrected assertion needs a higher version",
                            row.key.malo_id, row.key.obis_code, row.key.from,
                        ),
                    });
                }
                out.push(ColdOutcome {
                    displacement: Displacement {
                        malo_id: row.key.malo_id.clone(),
                        obis_code: row.key.obis_code.clone(),
                        from: row.key.from,
                        to: held.to,
                        identity: row.key.identity.clone(),
                        effect: Effect::Duplicate,
                        superseded: current.get(&row.key).cloned(),
                        written: held.clone(),
                    },
                    write: false,
                });
                continue;
            }

            // What a hot partition's exclusion refuses, over the same rows: spans
            // of one channel at one version that overlap within a window, whether
            // the other one is stored or came in this batch.
            if let Some((from, to)) = spans.overlapping(&row.key, &row.written) {
                return Err(Error::IntegrityViolation {
                    table: self.config.name().to_string(),
                    constraint: Some("spans_do_not_overlap".to_string()),
                    detail: format!(
                        "reading {} {} at {} overlaps the span {from} to {to} at the same \
                         version {version}, so every sum over the two counts the shared time \
                         twice. A different grid is a new assertion and needs a higher version",
                        row.key.malo_id, row.key.obis_code, row.key.from,
                    ),
                });
            }
            spans.insert(&row.key, &row.written);

            let prior = current.get(&row.key).cloned();
            let effect = match &prior {
                None => Effect::Inserted,
                Some(p) => match p.version.try_cmp(&row.written.version)? {
                    std::cmp::Ordering::Less => Effect::Superseded,
                    _ => Effect::Shadowed,
                },
            };
            if effect.changed_current_value() {
                current.insert(row.key.clone(), row.written.clone());
            }
            // Recorded before the write, so a second interval in this same batch
            // asserting the same `(merge key, version)` meets the checks above as
            // a stored row would: a replay is written once, and a second meter's
            // register is refused rather than read as a replay of the first.
            stored_versions.insert((row.key.clone(), version), (row.written.clone(), row.melo));

            out.push(ColdOutcome {
                displacement: Displacement {
                    malo_id: row.key.malo_id.clone(),
                    obis_code: row.key.obis_code.clone(),
                    from: row.key.from,
                    to: row.written.to,
                    identity: row.key.identity,
                    effect,
                    superseded: prior,
                    written: row.written,
                },
                write: true,
            });
        }

        Ok(out)
    }

    async fn check_subject_refs(&self, series: &[crate::encode::StoredSeries]) -> Result<()> {
        let (Some(column), Some(registry)) = (self.config.subject_column(), &self.registry) else {
            return Ok(());
        };

        let mut refs = std::collections::BTreeSet::new();
        for stored in series {
            let Some(datafusion::scalar::ScalarValue::Utf8(Some(value))) = stored.extra.get(column)
            else {
                // Absent or null: the column is nullable, and a reading whose
                // subject is genuinely unknown is a real state. It is simply not
                // linked to anyone, so there is nothing to verify.
                continue;
            };
            let subject = crate::erasure::SubjectRef::new(value.clone())?;
            for interval in &stored.series.intervals {
                check_subject_epoch(&subject, interval.from(), stored.sparte)?;
            }
            refs.insert(value.clone());
        }

        self.check_refs_resolve(registry, refs).await
    }

    /// Every reference used must still resolve to a subject.
    ///
    /// One round trip for the whole batch rather than one per reference. A
    /// delivery carries a reference per measuring point, so a query each would
    /// put the registry on the write path proportionally to batch size — for a
    /// check that is a set membership test.
    async fn check_refs_resolve(
        &self,
        registry: &crate::erasure::SubjectRegistry,
        refs: std::collections::BTreeSet<String>,
    ) -> Result<()> {
        if refs.is_empty() {
            return Ok(());
        }
        let wanted: Vec<String> = refs.into_iter().collect();
        let live = registry.resolvable(&wanted).await?;

        // `wanted` is a `BTreeSet` drained in order, so the reference reported
        // is the same one on every run of the same batch.
        if let Some(missing) = wanted.iter().find(|r| !live.contains(*r)) {
            return Err(crate::erasure::no_live_mapping(missing));
        }
        Ok(())
    }

    /// SQL that resolves a raw scan to the current value of each interval.
    ///
    /// Published for engines reading the Iceberg tables directly, which see
    /// every version and would otherwise double-count corrected intervals.
    pub fn resolution_sql(&self) -> String {
        crate::planner::version::resolution_sql_with_key(
            &self.raw_table(),
            &self.config.merge_key(),
            &self.config.extra_columns(),
            // The published text is the general current-knowledge resolution; a
            // transaction-time ceiling is a per-read concern, not part of it.
            None,
        )
    }

    /// The column an external engine must group a daily aggregate by.
    ///
    /// The second rule that has to leave this crate for the open-format claim to
    /// hold, after [`resolution_sql`](Self::resolution_sql) — except that this
    /// one leaves as **data** rather than as an expression, which is the whole
    /// point. Gas is balanced on the 06:00–06:00 Gastag, and no SQL expresses
    /// that portably (see [`encode::schema`]), so the rule is applied once at
    /// write time and every reader groups on the answer:
    ///
    /// ```sql
    /// SELECT balancing_day, SUM(value) FROM readings GROUP BY 1;
    /// ```
    ///
    /// [`encode::schema`]: crate::encode::schema
    pub const fn balancing_day_column(&self) -> &'static str {
        crate::encode::schema::col::BALANCING_DAY
    }
}

/// What [`StoreAdmin::audit_attribute_column`] found.
///
/// A declared attribute column measured against the rows already stored, for the
/// one schema mistake that has no error: an identity column declared as an
/// attribute, which lets two identities share a merge key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributeAudit {
    /// The column asked about.
    pub column: String,
    /// Distinct merge keys the table holds.
    pub merge_keys: u64,
    /// Merge keys carrying more than one value of the column.
    pub merge_keys_with_several_values: u64,
    /// The most values any single merge key carries.
    pub widest: u64,
}

impl AttributeAudit {
    /// The share of merge keys carrying more than one value, in `0.0..=1.0`.
    ///
    /// Zero when the table is empty: nothing was found because there was nothing
    /// to look at, which must not read as a clean bill.
    #[must_use]
    pub fn repetition_ratio(&self) -> f64 {
        if self.merge_keys == 0 {
            return 0.0;
        }
        self.merge_keys_with_several_values as f64 / self.merge_keys as f64
    }

    /// Whether the table held anything to judge the column against.
    #[must_use]
    pub const fn is_measurable(&self) -> bool {
        self.merge_keys > 0
    }
}

/// Whether `plan` runs a query to report on its execution (`EXPLAIN ANALYZE`).
fn measures_execution(plan: &datafusion::logical_expr::LogicalPlan) -> bool {
    matches!(plan, datafusion::logical_expr::LogicalPlan::Analyze(_))
        || plan.inputs().into_iter().any(measures_execution)
}

/// Refuse a statement that is not a query.
///
/// Walks the whole plan rather than its root: `EXPLAIN` and `ANALYZE` wrap
/// another one, and planning a `COPY` is what performs it.
///
/// This closes the path from *caller-supplied* SQL — a Flight SQL client, an
/// ad-hoc endpoint — to the filesystem and to the session other tenants' tables
/// live in. A caller holding the store itself still has
/// [`MeterStore::context`](MeterStore::context).
fn require_read_only(plan: &datafusion::logical_expr::LogicalPlan) -> Result<()> {
    use datafusion::logical_expr::LogicalPlan;

    let refusal = |kind: &str, reaches: &str| {
        Err(Error::config(format!(
            "{kind} is not accepted here: this surface runs queries, and a statement that \
             {reaches} would step past the row scope and table isolation that make \
             caller-supplied SQL safe to run. Use MeterStore::context for a session with \
             no such boundary, and MeterStore::append to write readings"
        )))
    };

    match plan {
        LogicalPlan::Ddl(_) => {
            return refusal(
                "DDL",
                "registers a relation — an external table over the warehouse's own \
                 Parquet reads every tenant's rows, and never touches the provider that \
                 enforces a scope",
            );
        }
        LogicalPlan::Dml(_) => {
            return refusal(
                "DML",
                "writes rows outside the tier routing, so a correction for an archived \
                 interval would land where no query reads it",
            );
        }
        LogicalPlan::Copy(_) => {
            return refusal("COPY", "writes a file wherever the process can write");
        }
        LogicalPlan::Statement(statement) => {
            return refusal(
                &format!("the statement {}", statement.name()),
                "changes the session rather than reading from it",
            );
        }
        // Recursed into by name as well as through `inputs()`, which does expose
        // both today. `EXPLAIN COPY (…) TO '…'` is the shape that matters —
        // planning it is what performs it — and a check whose one job is to be
        // exhaustive should not rest on a pre-1.0 dependency continuing to list a
        // wrapper's inner plan.
        LogicalPlan::Explain(explain) => return require_read_only(&explain.plan),
        LogicalPlan::Analyze(analyze) => return require_read_only(&analyze.input),
        _ => {}
    }

    for input in plan.inputs() {
        require_read_only(input)?;
    }
    Ok(())
}

/// What names one reading in the cold tier: the full merge key.
///
/// The deployment's identity columns are part of it, exactly as they are part of
/// the hot table's primary key. Keyed on the coarser `(malo_id, obis_code, from)`
/// this would treat a second tenant's reading as a duplicate of the first, which
/// is data loss rather than deduplication.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct ColdKey {
    malo_id: String,
    obis_code: String,
    from: Timestamp,
    /// Identity column values, in configuration order.
    identity: Vec<(String, String)>,
}

/// One interval a late correction asserts, before it is reconciled.
struct IncomingRow {
    key: ColdKey,

    /// The Messlokation the delivery names, whether or not it is in the key.
    ///
    /// Carried even where it is not part of the identity, because that is
    /// exactly when it has to be compared: two Messlokationen under one
    /// Marktlokation then share a merge key, and reconciliation would read the
    /// second meter's register as a replay of the first.
    melo: Option<String>,
    written: crate::session::StoredValue,
}

/// The spans held at each channel and version. An instant has none.
#[derive(Default)]
struct Spans(
    std::collections::HashMap<(ColdKey, u128), std::collections::BTreeMap<Timestamp, Timestamp>>,
);

impl Spans {
    /// The merge key without `from`, at one version.
    fn channel(key: &ColdKey, held: &crate::session::StoredValue) -> (ColdKey, u128) {
        let key = ColdKey {
            from: Timestamp::UNIX_EPOCH,
            ..key.clone()
        };
        (key, held.version.version().get())
    }

    fn insert(&mut self, key: &ColdKey, held: &crate::session::StoredValue) {
        if let Some(to) = held.to {
            self.0
                .entry(Self::channel(key, held))
                .or_default()
                .insert(key.from, to);
        }
    }

    /// The span nearest `key` on either side that shares time with it.
    ///
    /// The nearest is enough: spans that were each checked on the way in are
    /// disjoint, so one further off reaches it only through a nearer one.
    fn overlapping(
        &self,
        key: &ColdKey,
        written: &crate::session::StoredValue,
    ) -> Option<(Timestamp, Timestamp)> {
        let to = written.to?;
        let held = self.0.get(&Self::channel(key, written))?;
        let before = held.range(..key.from).next_back();
        let after = held
            .range((
                std::ops::Bound::Excluded(key.from),
                std::ops::Bound::Excluded(to),
            ))
            .next();
        before
            .filter(|(_, end)| **end > key.from)
            .or(after)
            .map(|(from, to)| (*from, *to))
    }
}

/// What [`MeterStore::reconcile_cold`] decided about one asserted interval.
struct ColdOutcome {
    displacement: crate::session::Displacement,
    /// Whether the row still has to be appended, or is already stored.
    write: bool,
}

/// The merge key's discriminator values for one delivery, in key order.
///
/// `melo_id` is read from the delivery itself rather than from `extra`: it is a
/// core column, and a table that
/// [identifies by it](crate::config::TableConfig::identify_by_melo) puts it in
/// the key alongside the declared identity columns.
pub(crate) fn discriminator_values(
    melo: Option<&metering::ids::MeloId>,
    supplied: &std::collections::BTreeMap<String, datafusion::scalar::ScalarValue>,
    columns: &[String],
) -> Result<Vec<(String, String)>> {
    columns
        .iter()
        .map(|name| {
            let value = match name.as_str() {
                crate::encode::schema::col::MELO_ID => {
                    melo.map(metering::ids::MeloId::to_string).ok_or_else(|| {
                        Error::encode(
                            crate::encode::schema::col::MELO_ID,
                            "this table identifies a reading by its Messlokation, and this \
                             delivery names none — a Marktlokation may be measured by \
                             several, so without it two meters' registers are one reading",
                        )
                    })?
                }
                _ => identity_value(supplied, name)?,
            };
            Ok((name.clone(), value))
        })
        .collect()
}

/// The value of a declared identity column on a series.
///
/// Identity columns are validated non-nullable and `Utf8`, so anything else is a
/// caller error rather than a state to tolerate: a missing tenant would otherwise
/// key the reading as a different reading from the one it corrects.
fn identity_value(
    supplied: &std::collections::BTreeMap<String, datafusion::scalar::ScalarValue>,
    name: &str,
) -> Result<String> {
    match supplied.get(name) {
        Some(datafusion::scalar::ScalarValue::Utf8(Some(value))) => Ok(value.clone()),
        Some(other) => Err(Error::encode(
            name,
            format!("identity column must be a non-null string, got {other:?}"),
        )),
        None => Err(Error::encode(
            name,
            "identity column has no value on this series, and it is part of what \
             names the reading",
        )),
    }
}

/// Decode the projected rows of either an incoming or stored assertion.
fn decode_cold_rows(
    batch: &crate::arrow::array::RecordBatch,
    identity: &[String],
    assertions: &[&str],
) -> Result<Vec<IncomingRow>> {
    use crate::arrow::array::{Array, Decimal128Array, TimestampMicrosecondArray};
    use crate::encode::schema::col;

    let malo = column_str(batch, col::MALO_ID)?;
    let melo = column_str(batch, col::MELO_ID)?;
    let obis = column_str(batch, col::OBIS_CODE)?;
    let unit = column_str(batch, col::UNIT)?;
    let quality = column_str(batch, col::QUALITY)?;
    let scope = column_str(batch, col::VERSION_SCOPE)?;
    let identity_columns = identity
        .iter()
        .map(|name| column_str(batch, name))
        .collect::<Result<Vec<_>>>()?;

    let assertion_columns = assertions
        .iter()
        .map(|name| Ok((*name, column_str(batch, name)?)))
        .collect::<Result<Vec<_>>>()?;
    let timestamps = |name: &'static str| -> Result<&TimestampMicrosecondArray> {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>())
            .ok_or_else(|| Error::decode(name, "expected a timestamp column"))
    };
    let decimals = |name: &'static str| -> Result<&Decimal128Array> {
        batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<Decimal128Array>())
            .ok_or_else(|| Error::decode(name, "expected a decimal column"))
    };

    let from = timestamps(col::FROM)?;
    let to = timestamps(col::TO)?;
    let recorded_at = timestamps(col::RECORDED_AT)?;
    let value = decimals(col::VALUE)?;
    let version = decimals(col::VERSION)?;

    let instant = |micros: i64, what: &'static str| -> Result<Timestamp> {
        Timestamp::from_nanosecond(i128::from(micros) * 1_000)
            .map_err(|e| Error::decode(what, e.to_string()))
    };

    let mut out = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let mut ident = Vec::with_capacity(identity.len());
        for (name, column) in identity.iter().zip(&identity_columns) {
            if column.is_null(i) {
                return Err(Error::decode(
                    name.as_str(),
                    "identity column is null, but it is part of what names a reading",
                ));
            }
            ident.push((name.clone(), column.value(i).to_string()));
        }
        let key = ColdKey {
            malo_id: malo.value(i).to_string(),
            obis_code: obis.value(i).to_string(),
            from: instant(from.value(i), col::FROM)?,
            identity: ident,
        };
        let held = crate::session::StoredValue {
            to: (!to.is_null(i))
                .then(|| instant(to.value(i), col::TO))
                .transpose()?,
            assertion_attributes: assertion_columns
                .iter()
                .map(|(name, column)| {
                    (
                        (*name).to_string(),
                        (!column.is_null(i)).then(|| column.value(i).to_string()),
                    )
                })
                .collect(),
            value: crate::encode::decimal_at(value, i, col::VALUE)?,
            unit: unit
                .value(i)
                .parse::<metering::Unit>()
                .ok()
                .ok_or_else(|| {
                    Error::decode(
                        col::UNIT,
                        format!("{:?} is not a known unit", unit.value(i)),
                    )
                })?,
            quality: quality
                .value(i)
                .parse()
                .map_err(|e| Error::decode(col::QUALITY, format!("{:?}: {e}", quality.value(i))))?,
            version: crate::version::ScopedVersion::new(
                crate::version::VersionScope::parse(scope.value(i))?,
                crate::version::Version::from_i128(version.value(i))?,
            ),
            recorded_at: instant(recorded_at.value(i), col::RECORDED_AT)?,
        };
        out.push(IncomingRow {
            key,
            written: held,
            melo: (!melo.is_null(i)).then(|| melo.value(i).to_string()),
        });
    }
    Ok(out)
}

/// How many times [`MeterStore::append`] re-routes after archival moved the tier
/// boundary underneath it.
///
/// Each round costs one archival commit landing between this append's boundary
/// read and its write. Archival advances at most one window per commit and holds
/// an exclusive lease for the run, so losing twice in a row already means the
/// write is aimed at exactly the window being archived; a third loss is a
/// standing conflict rather than a race.
/// Refuse a subject reference minted for a different collection year.
///
/// The retention sweep comes due per `(subject, year)`, so a reference used on
/// the wrong year's readings would keep them attributable past their ceiling —
/// silently, since nothing downstream can tell the two apart. The year is in the
/// reference, so this costs a string parse and no round trip.
///
/// [`retention_epoch`] is the rule, and is the **same call**
/// [`MeterCatalog::register_subject`] mints with. Two rules for one year would
/// disagree over the six hours after midnight on 1 January for gas, where the
/// only reference the API could mint is one this check refuses.
///
/// [`retention_epoch`]: crate::erasure::retention_epoch
/// [`MeterCatalog::register_subject`]: super::MeterCatalog::register_subject
fn check_subject_epoch(
    subject: &crate::erasure::SubjectRef,
    at: jiff::Timestamp,
    sparte: metering::series::interval::Sparte,
) -> Result<()> {
    let epoch = subject.epoch()?;
    let year = crate::erasure::retention_epoch(at, sparte);
    if epoch != year {
        return Err(Error::IntegrityViolation {
            table: String::new(),
            constraint: Some("subject_retention_epoch".to_string()),
            detail: format!(
                "subject reference {subject} belongs to retention epoch {epoch} but this \
                 reading is balanced on {year}. A reference covers one collection year, \
                 because § 60 Abs. 6 comes due per value — register one per year with \
                 `register_subject(natural_id, interval.from(), sparte)` rather than \
                 reusing whichever the pipeline happened to fetch first. A delivery \
                 that genuinely spans a balancing-year boundary needs splitting at it, \
                 one reference each side"
            ),
        });
    }
    Ok(())
}

/// How many times a write goes round when the boundary moves under it.
const BOUNDARY_ATTEMPTS: u32 = 5;

/// The wait before the next round: 50 ms, doubling.
///
/// A window stays detached for as long as archival takes to scan and commit
/// it, which for a large day is longer than any fixed short wait; doubling
/// covers most of a run in a handful of rounds — four waits, 50 + 100 + 200 +
/// 400 ms, between five rounds, none after the last — and leaves the rest to
/// the caller, who is told the failure is retryable.
fn boundary_backoff(attempt: u32) -> std::time::Duration {
    std::time::Duration::from_millis(50 << attempt.min(6))
}

/// Every interval start of these deliveries.
fn hot_starts(hot: &[crate::encode::StoredSeries]) -> Vec<Timestamp> {
    hot.iter()
        .flat_map(|s| &s.series.intervals)
        .map(|i| i.from())
        .collect()
}

#[async_trait::async_trait]
impl crate::session::SqlSurface for MeterStore {
    fn label(&self) -> String {
        self.resolved_table()
    }

    async fn describe_sql(&self, sql: &str) -> Result<super::QueryDescription> {
        self.describe(sql).await
    }

    async fn stream_sql(
        &self,
        sql: &str,
        params: Vec<datafusion::scalar::ScalarValue>,
        memory: Option<std::sync::Arc<dyn datafusion::execution::memory_pool::MemoryPool>>,
    ) -> Result<(
        super::QueryDescription,
        datafusion::execution::SendableRecordBatchStream,
    )> {
        let watermark = match self.pinned_watermark {
            Some(pinned) => pinned,
            None => self.watermark().await?,
        };
        self.stream_at(
            sql,
            params,
            vec![(self.config.name().to_string(), watermark)],
            memory,
        )
        .await
    }
}

/// How many rows an [`append`] wrote to each tier.
///
/// [`append`]: MeterStore::append
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AppendOutcome {
    /// Rows written to PostgreSQL.
    pub hot_rows: u64,
    /// Rows written to Iceberg — late corrections for archived intervals.
    pub cold_rows: u64,
    /// What each written row did to the value that was current.
    ///
    /// A boundary retry can report a slot more than once. Partial receipts keep
    /// every confirmed effect in the order the tier operations completed.
    /// This is what a caller building a
    /// correction audit trail needs and cannot get from a count: whether a write
    /// was a new reading, a correction that took effect, a backfill an existing
    /// higher version still outranks, or a replay that wrote nothing.
    ///
    /// PostgreSQL reads the prior assertion and inserts in a serializable
    /// transaction. Cold appends reconcile against the Iceberg snapshot while
    /// holding the table's cold-append lease. A custom backend that leaves the
    /// lease unenforced can observe concurrent cold corrections out of order.
    ///
    /// See [`Displacement`](crate::session::Displacement).
    pub displacements: Vec<crate::session::Displacement>,
}

impl AppendOutcome {
    /// Attach backend acknowledgements to a failure, preserving a refusal's
    /// original type when the call has received none.
    fn finish(self, result: Result<()>) -> Result<Self> {
        match result {
            Ok(()) => Ok(self),
            Err(source) if self.displacements.is_empty() => Err(source),
            Err(source) => Err(Error::PartialAppend {
                confirmed: Box::new(self),
                source: Box::new(source),
            }),
        }
    }

    /// Total rows written.
    pub fn total(&self) -> u64 {
        self.hot_rows + self.cold_rows
    }

    /// Whether any row was a late correction.
    pub fn had_late_corrections(&self) -> bool {
        self.cold_rows > 0
    }
}

/// A bulk writer bound to one snapshot of the tier boundary.
///
/// Produced by [`MeterStore::hot_writer`]. By default it reuses the boundary it was opened
/// with, so a run of batches costs one Iceberg metadata load rather than one per
/// batch, and **refuses** anything below that boundary rather than routing it —
/// see [`MeterStore::hot_writer`] for why that refusal is the safety argument
/// rather than a limitation.
///
/// When archival moves the boundary past a window the writer still writes
/// into, the write fails with the retryable [`Error::BoundaryMoved`] and the
/// writer reads the boundary again and forgets the partitions it confirmed. A
/// retry through the same writer then either lands or refuses the rows now
/// below the boundary, by name — it does not fail the same way forever.
#[derive(Debug)]
pub struct HotWriter<'a> {
    store: &'a MeterStore,
    watermark: std::sync::Mutex<TieringWatermark>,
    /// Partition bounds this writer has already ensured exist.
    ///
    /// The boundary read was not the only per-batch round trip: ensuring
    /// partitions costs one catalogue lookup **per partition per batch**, and a
    /// service landing meter-days spends the whole run re-asking about the same
    /// one or two. A confirmed bound stays confirmed until archival moves the
    /// boundary past it — archival detaches the window just above the old
    /// boundary, which this writer may still be writing into — and the
    /// [`Error::BoundaryMoved`] that surfaces then clears the cache.
    ensured: std::sync::Mutex<std::collections::BTreeSet<Timestamp>>,
}

impl HotWriter<'_> {
    /// The boundary this writer was opened at.
    ///
    /// Exposed so a caller can gate its own batch — splitting current data from
    /// late corrections before it gets here — rather than discovering the split
    /// as an error.
    pub fn watermark(&self) -> TieringWatermark {
        *self.watermark.lock().expect("writer state")
    }

    /// Write current data, returning the number of rows PostgreSQL accepted.
    ///
    /// Rows already present under the same `(merge key, version)` are skipped
    /// rather than rewritten, so a redelivery is a no-op — every ingest transport
    /// worth using delivers at least once. The returned count is what was
    /// *inserted*, so `rows < intervals` means a replay, not a loss.
    ///
    /// # Errors
    ///
    /// Refuses the whole batch if any interval starts below the boundary. That
    /// interval belongs to the cold tier, and writing it here would put it where
    /// no query looks. Pass the batch to [`MeterStore::append`], which routes.
    pub async fn append(&self, series: &[crate::encode::StoredSeries]) -> Result<u64> {
        self.store.require_melo(
            series
                .iter()
                .map(|s| (&s.series.malo_id, s.series.melo_id.is_some())),
        )?;
        self.store
            .require_in_scope(series.iter().map(|s| (s.series.melo_id.as_ref(), &s.extra)))?;
        let store = self.store;
        store.check_subject_refs(series).await?;

        // Checked before anything is written, so a mixed batch fails whole
        // rather than landing its current half and leaving the caller to work
        // out which intervals made it.
        let watermark = self.watermark();
        let Some(first) = hot_starts(series).into_iter().min() else {
            return Ok(0);
        };
        if first < watermark.get() {
            let hot = hot_starts(series).iter().any(|at| *at >= watermark.get());
            store.check_tiers(watermark, hot, true)?;
            return Err(Error::config(format!(
                "interval starting {first} is below the tier boundary {watermark} and belongs \
                 to the cold tier. Use MeterStore::append for archived intervals"
            )));
        }

        match self.write(series).await {
            Err(e @ Error::BoundaryMoved { .. }) => {
                self.refresh().await?;
                Err(e)
            }
            other => other,
        }
    }

    /// Read the boundary again and forget every confirmed partition: archival
    /// moved the first, and may have detached or dropped any of the second.
    async fn refresh(&self) -> Result<()> {
        let fresh = self.store.watermark().await?;
        *self.watermark.lock().expect("writer state") = fresh;
        self.ensured.lock().expect("writer state").clear();
        Ok(())
    }

    /// The write itself, once the batch is known to lie above the boundary.
    async fn write(&self, series: &[crate::encode::StoredSeries]) -> Result<u64> {
        let store = self.store;
        let table = store.config.name();
        let step = store.config.archival_step();

        if store.config.requires_single_tier() {
            let batch = crate::encode::to_record_batch_for(series, &store.config)?;
            let written = store.append_hot(batch, hot_starts(series)).await?;
            return Ok(written
                .iter()
                .filter(|d| d.effect != super::Effect::Duplicate)
                .count() as u64);
        }

        // Only the bounds this writer has not already confirmed. A run of
        // meter-days touches the same one or two partitions over and over, and
        // the catalogue lookup per partition per batch is pure repetition.
        for window in crate::watermark::windows_of(hot_starts(series), step)? {
            if self.ensured.lock().expect("writer state").contains(&window) {
                continue;
            }
            store
                .hot
                .ensure_partitions(table, window, window + step, step)
                .await?;
            self.ensured.lock().expect("writer state").insert(window);
        }

        let batch = crate::encode::to_record_batch_for(series, &store.config)?;
        let rows = store
            .hot
            .append(table, &store.config.merge_key(), &[batch])
            .await?;

        debug!(table, rows, "hot writer append");
        Ok(rows)
    }
}

/// A named string column, or a decode error rather than a panic.
fn column_str<'a>(
    batch: &'a crate::arrow::array::RecordBatch,
    name: &str,
) -> Result<&'a crate::arrow::array::StringArray> {
    batch
        .column_by_name(name)
        .and_then(|c| {
            c.as_any()
                .downcast_ref::<crate::arrow::array::StringArray>()
        })
        .ok_or_else(|| Error::decode(name, "expected a string column"))
}

#[cfg(feature = "testkit")]
impl MeterStore {
    /// Identifies this store's cold tier, which every session derived from it
    /// shares, for [`crate::testkit::interrupt_cold_statements`].
    pub(crate) fn interrupt_key(&self) -> usize {
        Arc::as_ptr(&self.cold).cast::<()>() as usize
    }
}

/// Destroy both halves of a table, or whatever is left of them.
pub(crate) async fn purge_table(
    hot: &dyn HotStore,
    cold: Option<&dyn ColdStore>,
    table: &str,
    confirm: &str,
) -> Result<()> {
    if confirm != table {
        return Err(Error::config(format!(
            "refusing to purge: this names {table:?} but the confirmation named \
             {confirm:?}. The name is repeated because a purge destroys every \
             reading in the table with no recovery path"
        )));
    }

    // Cold first. If this succeeds and the hot drop then fails, what remains
    // is a PostgreSQL table holding only the unarchived window — visible,
    // countable, and re-purgeable. The other order would leave archived data
    // in object storage with nothing in PostgreSQL to name it, which is the
    // state that looks like success and is not.
    if let Some(cold) = cold {
        cold.purge_table(table).await?;
    }
    hot.drop_table(table).await?;

    warn!(table, "table purged: every reading destroyed in both tiers");
    Ok(())
}

/// Builder for [`MeterStore`].
#[derive(Default)]
pub struct MeterStoreBuilder {
    row_scope: Vec<(String, datafusion::scalar::ScalarValue)>,
    hot: Option<Arc<dyn HotStore>>,
    cold: Option<Arc<dyn ColdStore>>,
    cold_provider: Option<Arc<dyn datafusion::catalog::TableProvider>>,
    config: Option<ValidatedTableConfig>,
    mode: ReadMode,
    registry: Option<crate::erasure::SubjectRegistry>,
    session: Option<SessionContext>,
}

/// A store's operational surface: setup, archival, maintenance and teardown.
///
/// Reached through [`MeterStore::admin`], and separate from it on purpose. A
/// `MeterStore` is what an application holds to read and write readings, and
/// those are the methods that should be in reach when it does. Creating tables,
/// moving the tier boundary, expiring snapshots and destroying a table are a
/// deployment's operations, run from a scheduler or a shell, and mixing the two
/// on one type made the common surface twice the size of what a caller needed
/// and put `purge_table` a keystroke from `query`.
///
/// Borrowed rather than owned, so `store.admin().archive(now, 8)` reads as one
/// call and the handle costs nothing to make.
#[derive(Debug, Clone, Copy)]
pub struct StoreAdmin<'a> {
    store: &'a MeterStore,
}

impl<'a> StoreAdmin<'a> {
    /// The store this administers.
    #[must_use]
    pub const fn store(self) -> &'a MeterStore {
        self.store
    }

    /// Every committed state of the cold table, newest first.
    ///
    /// The list an auditor's question resolves against: "which snapshot did the
    /// settlement run against" is answered by an id from here, and
    /// [`as_of`](MeterStore::as_of) then reproduces it exactly.
    pub async fn snapshots(&self) -> Result<Vec<crate::tiering::store::SnapshotInfo>> {
        self.store.cold.snapshots(self.store.config.name()).await
    }

    /// An archiver for this store's table.
    pub fn archiver(&self) -> Archiver<Arc<dyn HotStore>, Arc<dyn ColdStore>> {
        Archiver::new(
            Arc::clone(&self.store.hot),
            Arc::clone(&self.store.cold),
            self.store.config.clone(),
        )
    }

    /// Scheduled upkeep for this store: archival, expiry, and the health check.
    ///
    /// Nothing runs until [`Maintenance::run_once`] or
    /// [`Maintenance::spawn`] is called. A store that started a background loop
    /// on construction would surprise a process that only wanted to read.
    ///
    /// [`Maintenance::run_once`]: crate::session::Maintenance::run_once
    /// [`Maintenance::spawn`]: crate::session::Maintenance::spawn
    pub fn maintenance(&self) -> super::Maintenance {
        super::Maintenance::new(self.store.clone())
    }

    /// Archive every window that is due, up to `max_windows`.
    pub async fn archive(
        &self,
        now: jiff::Timestamp,
        max_windows: usize,
    ) -> Result<Vec<ArchivalOutcome>> {
        self.archiver().catch_up(now, max_windows).await
    }

    /// Expire cold-tier snapshots past the configured retention window.
    ///
    /// Returns how many were removed. Not called automatically: the retention
    /// window is a compliance decision, and a store that quietly expired
    /// snapshots would be deciding how far back a settlement can be reproduced.
    pub async fn expire_snapshots(&self, now: jiff::Timestamp) -> Result<usize> {
        self.store
            .cold
            .expire_snapshots(
                self.store.config.name(),
                self.store.config.snapshot_retention(),
                self.store.config.min_snapshots_to_keep(),
                now,
            )
            .await
    }

    /// Put the tiering boundary back on the cold table's current snapshot.
    ///
    /// Run this at the head of any out-of-band maintenance, before a foreign
    /// tool expires anything, and after any foreign commit. A foreign commit
    /// carries no watermark, so the boundary is then only findable by walking
    /// back the parent chain, which snapshot expiry can punch a hole in.
    ///
    /// It republishes what the history already says, and the commit is
    /// conditional on the snapshot it read that from, so an archival commit
    /// landing in between makes it re-derive rather than restate an older
    /// boundary. It is a no-op when the current snapshot already carries one.
    /// [`expire_snapshots`](Self::expire_snapshots) calls it first for that
    /// reason, so a deployment on the maintenance schedule need not.
    pub async fn reassert_watermark(&self) -> Result<bool> {
        Ok(self
            .store
            .cold
            .reassert_watermark(self.store.config.name())
            .await?
            .is_some())
    }

    /// Assert that no row sits in the wrong tier.
    pub async fn verify_invariant(&self) -> Result<()> {
        self.archiver().verify_invariant().await
    }

    /// Compare the configured schema against the cold table's.
    ///
    /// Reports every difference, whether or not it is safe. Callers that want the
    /// table to *stop* on an unsafe one use
    /// [`Compatibility::require_safe`](crate::evolution::Compatibility::require_safe),
    /// which the archiver already does before every run.
    ///
    /// `None` when the cold store cannot report a schema. That is deliberately
    /// not "compatible": a check that cannot run has proved nothing, and saying so
    /// beats implying it passed.
    pub async fn check_schema(&self) -> Result<Option<crate::evolution::Compatibility>> {
        let Some(stored) = self
            .store
            .cold
            .stored_schema(self.store.config.name())
            .await?
        else {
            return Ok(None);
        };
        let configured = self.store.config.storage_schema();
        Ok(Some(crate::evolution::compare(&configured, &stored)))
    }

    /// Create both tiers' tables with this store's configuration.
    ///
    /// The single entry point on purpose. The hot table's primary key, the cold
    /// table's schema and the resolution view's `PARTITION BY` all have to agree
    /// on what identifies a reading; creating them separately means three places
    /// to keep in step, and a mismatch shows up as readings that fail to
    /// supersede rather than as an error.
    pub async fn create_tables(&self) -> Result<()> {
        self.store.hot.create_tables(&self.store.config).await?;
        self.store.cold.create_tables(&self.store.config).await?;
        // The registry's tables belong to the same creation step: a subject
        // column whose registry has no tables accepts writes and fails the first
        // erasure request, which is exactly when failing is least useful.
        if let Some(registry) = &self.store.registry {
            registry.create_tables().await?;
        }
        info!(table = self.store.config.name(), "tables ready");
        Ok(())
    }

    /// Refresh `system.tables` and `system.config` in this session.
    ///
    /// Explicit rather than automatic: gathering the status reads the watermark
    /// and counts stranded rows, and a query should never silently pay for that.
    pub async fn refresh_system_tables(&self, now: jiff::Timestamp) -> Result<()> {
        super::system::SystemTables::new(&self.store.hot, &self.store.cold, &self.store.config)
            .register(&self.store.ctx, now)
            .await
    }

    /// Current operational status, without going through SQL.
    pub async fn status(&self, now: jiff::Timestamp) -> Result<super::system::TableStatus> {
        super::system::SystemTables::new(&self.store.hot, &self.store.cold, &self.store.config)
            .status(now)
            .await
    }

    /// The cold tier, for callers that need it directly.
    ///
    /// Exposed because the tier traits are the extension point: a
    /// deployment may want to list snapshots, seed a watermark, or drive the
    /// store's own maintenance from outside the handle.
    pub fn cold_store(self) -> &'a Arc<dyn ColdStore> {
        &self.store.cold
    }

    /// The hot tier, for callers that need it directly.
    pub fn hot_store(self) -> &'a Arc<dyn HotStore> {
        &self.store.hot
    }

    /// Irreversibly destroy this table and every reading in it, in both tiers.
    ///
    /// **The only operation in this crate that deletes stored readings.**
    /// Everything else is append-only: a correction is a new version, a
    /// hot partition drop reclaims space for rows already durable in Iceberg, and
    /// erasure destroys a *mapping* rather than rows, because a settlement must
    /// stay reproducible.
    ///
    /// The two cases that need it:
    ///
    /// - **Decommissioning a tenant.** With a table per tenant, this is
    ///   how their data leaves. Within a shared table there is no equivalent, and
    ///   there cannot be: removing one tenant's rows from an Iceberg table means
    ///   rewriting files, which `iceberg-rust` cannot do.
    /// - **A statutory maximum retention.** Same constraint: expiry is
    ///   whole-table, so a period that differs per tenant needs a table per
    ///   tenant.
    ///
    /// # The name must be repeated
    ///
    /// `confirm` must equal this store's table name. A handle carries no visual
    /// indication of which table it points at, and this destroys data with no
    /// recovery path — so the caller states the name and the store checks it,
    /// rather than trusting that the right handle was reached for.
    ///
    /// # What is destroyed
    ///
    /// The PostgreSQL table with every partition, attached or detached, and its
    /// rows in the shared bookkeeping (`meterstore_creation`, `meterstore_reclaimed`,
    /// `meterstore_pins`); the Iceberg catalog entry; and the Parquet data files,
    /// manifests and metadata in object storage. What is already gone is
    /// skipped, so an interrupted purge is finished by running it again.
    /// Snapshots do not survive it, so `as_of` against this table stops working
    /// — that is the point.
    ///
    /// The subject registry is **not** touched: it is shared across tables, and
    /// destroying one table's readings says nothing about whether a subject's
    /// mapping should go. Use
    /// [`MeterCatalog::erase_subject`](crate::MeterCatalog::erase_subject) for that.
    pub async fn purge_table(&self, confirm: &str) -> Result<()> {
        purge_table(
            self.store.hot.as_ref(),
            Some(self.store.cold.as_ref()),
            self.store.config.name(),
            confirm,
        )
        .await
    }

    /// Check a declared **attribute** column against the rows already stored.
    ///
    /// The one schema mistake this crate cannot refuse at declaration time.
    /// Declaring a tenant discriminator as an attribute rather than an identity
    /// column means two tenants share a merge key: one silently supersedes the
    /// other under version resolution, and no error is raised anywhere. The
    /// declaration is legal, the writes succeed, and the symptom is a number.
    ///
    /// So it is asked of the data instead: for how many merge keys does this
    /// column take more than one value? A genuine attribute is a fact *about* a
    /// reading, so a handful is ordinary — a correction may legitimately restate
    /// a Bilanzkreis. A mis-declared identity column shows up as a large fraction
    /// of keys, because every key a second tenant also reports is one of them.
    ///
    /// A **report, not a verdict**: the two cases differ in degree, and only the
    /// deployment knows which its column is. Read against the raw versions
    /// relation, so a correction's own history is visible rather than resolved
    /// away, and across both tiers — and through this session, so a scoped or
    /// pinned one reports on the rows it can see.
    ///
    /// Nulls do not count as a value, so a key holding `NULL` and one other value
    /// is not flagged. That under-reports rather than over-reports, which is the
    /// right direction for a figure an operator acts on.
    ///
    /// A full group-by over the table: a deliberate run, not a scheduled one.
    ///
    /// # Errors
    ///
    /// The column must be a declared attribute column of this table. An identity
    /// column has nothing to answer — it is *in* the merge key, so the count is
    /// one by construction — and an unknown name is a typo that would otherwise
    /// report a clean bill for a column nobody checked.
    pub async fn audit_attribute_column(&self, column: &str) -> Result<AttributeAudit> {
        if !self
            .store
            .config
            .attribute_columns()
            .iter()
            .any(|f| f.name() == column)
        {
            return Err(Error::config(format!(
                "{column:?} is not a declared attribute column of {:?}. Identity columns \
                 are in the merge key and cannot repeat by construction; a name that is \
                 neither would report a clean bill for a column that was never checked",
                self.store.config.name()
            )));
        }

        let key = self.store.config.merge_key();
        let grouped = key
            .iter()
            .map(|c| format!("\"{c}\""))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!(
            r#"SELECT count(*) AS keys, count(*) FILTER (WHERE n > 1) AS repeated,
                      coalesce(max(n), 0) AS widest
                 FROM (SELECT {grouped}, count(DISTINCT "{column}") AS n
                         FROM "{raw}" GROUP BY {grouped}) k"#,
            raw = self.store.raw_table(),
        );

        let batches = self
            .store
            .sql(&sql)
            .await?
            .collect()
            .await
            .map_err(Error::from)?;
        let read = |name: &str| -> Result<i64> {
            let batch = batches
                .first()
                .ok_or_else(|| Error::decode(name, "the audit returned no row"))?;
            batch
                .column_by_name(name)
                .and_then(|c| {
                    c.as_any()
                        .downcast_ref::<crate::arrow::array::Int64Array>()
                        .map(|a| a.value(0))
                })
                .ok_or_else(|| Error::decode(name, "expected a count"))
        };

        Ok(AttributeAudit {
            column: column.to_string(),
            merge_keys: read("keys")? as u64,
            merge_keys_with_several_values: read("repeated")? as u64,
            widest: read("widest")?.max(0) as u64,
        })
    }

    /// [`audit_attribute_column`] for every attribute column this table declares.
    ///
    /// In declaration order, and empty when the table declares none.
    ///
    /// [`audit_attribute_column`]: Self::audit_attribute_column
    pub async fn audit_attribute_columns(&self) -> Result<Vec<AttributeAudit>> {
        let names: Vec<String> = self
            .store
            .config
            .attribute_columns()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            out.push(self.audit_attribute_column(&name).await?);
        }
        Ok(out)
    }
}

impl MeterStoreBuilder {
    /// The hot tier.
    pub fn hot(mut self, hot: Arc<dyn HotStore>) -> Self {
        self.hot = Some(hot);
        self
    }

    /// The cold tier, and its DataFusion provider.
    ///
    /// Both are needed and they are not interchangeable: the store reads the
    /// watermark through `ColdStore`, and scans through the provider.
    pub fn cold(
        mut self,
        cold: Arc<dyn ColdStore>,
        provider: Arc<dyn datafusion::catalog::TableProvider>,
    ) -> Self {
        self.cold = Some(cold);
        self.cold_provider = Some(provider);
        self
    }

    /// No cold tier: the store runs on PostgreSQL alone.
    ///
    /// Every interval is hot, and reads, writes, SQL, completeness and status
    /// work as anywhere else; archival refuses with a configuration error
    /// naming the missing warehouse. See [`NoWarehouse`](crate::cold::NoWarehouse).
    /// Replaces any [`cold`](Self::cold) given before.
    #[must_use]
    pub fn without_warehouse(mut self) -> Self {
        self.cold = Some(Arc::new(crate::cold::NoWarehouse));
        self.cold_provider = None;
        self
    }

    /// The table configuration.
    pub fn table(mut self, config: ValidatedTableConfig) -> Self {
        self.config = Some(config);
        self
    }

    /// The configured table name, before the store is built.
    ///
    /// Lets a [`MeterCatalog`](crate::MeterCatalog) detect a duplicate *before*
    /// registering anything, so the error names the mistake rather than
    /// surfacing as DataFusion's "table already exists" from inside a builder
    /// the caller did not know was being run.
    pub fn table_name(&self) -> Option<&str> {
        self.config.as_ref().map(|c| c.name())
    }

    /// The SQL names this builder will register: the raw relation, then the
    /// resolved one.
    ///
    /// **Not the same thing as the configured name**, and the difference is what
    /// makes a naive uniqueness check wrong. Both are derived from the
    /// physical name by adding or stripping `_versions`, so `readings` and
    /// `readings_versions` are two configurations that register exactly the same
    /// pair.
    pub fn registered_names(&self) -> Option<(String, String)> {
        let config = self.config.as_ref()?;
        Some((
            raw_name(config.name()),
            resolved_name(config.name()).to_string(),
        ))
    }

    /// Confine every query in this session to rows matching an identity
    /// equality.
    ///
    /// See [`MeterStore::scoped`], which validates the column and is the
    /// supported way to reach this.
    pub fn row_scope(mut self, scope: Vec<(String, datafusion::scalar::ScalarValue)>) -> Self {
        self.row_scope = scope;
        self
    }

    /// Restrict which tiers queries read.
    pub fn read_mode(mut self, mode: ReadMode) -> Self {
        self.mode = mode;
        self
    }

    /// Build into an existing DataFusion session instead of a fresh one.
    ///
    /// This is what lets several tables share a catalog, and therefore what
    /// makes a join across them expressible — see [`MeterCatalog`], which is the
    /// supported way to reach it. Each table keeps its own watermark, archiver
    /// and lease; only the query surface is shared.
    ///
    /// [`MeterCatalog`]: crate::session::MeterCatalog
    pub fn session(mut self, ctx: SessionContext) -> Self {
        self.session = Some(ctx);
        self
    }

    /// The registry backing this table's subject column.
    ///
    /// Required whenever the configuration declares a
    /// [`subject_column`](crate::config::TableConfig::subject_column):
    /// without it, writes carry references that nothing can resolve and erasure
    /// has no mapping to destroy — the column would be decoration.
    pub fn subject_registry(mut self, registry: crate::erasure::SubjectRegistry) -> Self {
        self.registry = Some(registry);
        self
    }

    /// Assemble the store.
    ///
    /// Async because the resolved table is planned from its SQL at build time.
    pub async fn build(self) -> Result<MeterStore> {
        let hot = self
            .hot
            .ok_or_else(|| Error::config("hot tier is required"))?;
        let cold = self.cold.ok_or_else(|| {
            Error::config("cold tier is required: give one, or build without_warehouse()")
        })?;
        let config = self
            .config
            .ok_or_else(|| Error::config("table configuration is required"))?;
        // Without a warehouse the cold half is an empty relation of the table's
        // own schema, so the tiered provider, resolution and every SQL surface
        // are the ones a store with a warehouse runs.
        let provider = match self.cold_provider {
            Some(provider) => provider,
            None if !cold.has_warehouse() => Arc::new(
                datafusion::datasource::empty::EmptyTable::new(config.storage_schema()),
            ) as Arc<dyn TableProvider>,
            None => return Err(Error::config("cold table provider is required")),
        };

        // A subject column without a registry is a column of strings nobody can
        // resolve and erasure cannot act on. Caught here rather than at the
        // first erasure request, which is the worst moment to discover it.
        if config.subject_column().is_some() && self.registry.is_none() {
            return Err(Error::config(
                "a subject column is declared but no subject registry was \
                 provided: the references would resolve to nothing and erasure \
                 would have no mapping to destroy",
            ));
        }

        // The cold table decides the union schema, so a configuration it cannot
        // hold has to be caught here. Left to the resolution planner it surfaces
        // as "No field named tenant" against a list of fourteen columns, which
        // says nothing about the actual mistake — declaring an identity column on
        // a table that already holds rows changes what "the same reading" means,
        // and the operator needs to be told that, not shown a schema dump.
        if let Some(stored) = cold.stored_schema(config.name()).await? {
            let configured = config.storage_schema();
            let compatibility = crate::evolution::compare(&configured, &stored);
            compatibility.require_safe(config.name())?;
            // A declared column the cold table does not have yet: the query
            // surface names it and the provider cannot supply it, so the
            // session would fail as "column not found". Creating the tables
            // first — `meterstore create`, `Deployment::store`, or the cold
            // tier's `create_tables` before this builder — adds it.
            let pending = compatibility.pending();
            if !pending.is_empty() {
                return Err(Error::config(format!(
                    "table {}: the configuration declares {} that the cold table does not \
                     have yet. Create the tables before building a store over them \
                     (`meterstore create`, `Deployment::store`, or \
                     `ColdStore::create_tables`), which adds the column to both tiers",
                    config.name(),
                    pending
                        .iter()
                        .map(|f| format!("{:?}", f.name()))
                        .collect::<Vec<_>>()
                        .join(", "),
                )));
            }
        }

        // `information_schema` is off by default in DataFusion, and without it a
        // client cannot discover what tables exist — it can only query names it
        // was told out of band. That matters most for the surfaces where there
        // is nobody to tell: a BI tool over Flight SQL lists the
        // catalog before it queries anything, and an operator at a SQL prompt
        // does the same. It also makes the distinction between `readings` and
        // `readings_versions` discoverable rather than folklore.
        let ctx = match self.session {
            Some(existing) => existing,
            None => SessionContext::new_with_config(
                datafusion::prelude::SessionConfig::new().with_information_schema(true),
            ),
        };
        // Idempotent: DataFusion replaces a UDF registered twice under one name,
        // so a shared session picks these up from whichever table registers
        // first and the rest are no-ops.
        for udf in super::udf::all() {
            ctx.register_udf(udf);
        }

        let tiered = Arc::new(
            TieredTableProvider::new(
                config.name(),
                Arc::clone(&hot),
                Arc::clone(&cold),
                Arc::clone(&provider),
            )
            .with_scan_spec(config.scan_spec())
            .with_row_scope(self.row_scope.clone())
            .with_mode(self.mode)
            .with_max_pin_age(config.max_pin_age()),
        );

        // The raw table holds every version. Registering it under a name that
        // says so keeps the audit trail reachable without making it the thing a
        // careless `SELECT SUM(...)` hits.
        let raw = raw_name(config.name());
        ctx.register_table(&raw, Arc::clone(&tiered) as Arc<dyn TableProvider>)
            .map_err(Error::from)?;

        let resolved = resolved_name(config.name()).to_string();

        // Resolution must partition by the same key the storage layer treats as
        // identity. A deployment that extends it — a tenant discriminator, say —
        // would otherwise have two tenants' readings competing to supersede one
        // another.
        //
        // Planned from the same SQL published for external engines, so the text
        // an operator runs in Spark and the plan this session executes cannot
        // drift apart.
        // A transaction-time (`AsKnownAt`) read bakes a `recorded_at` ceiling into
        // the resolution plan's inner scan, so only versions known by that instant
        // are ranked. It is a session constant, fixed for the life of this store.
        let resolution_plan = ctx
            .state()
            .create_logical_plan(&crate::planner::version::resolution_sql_with_key(
                &raw,
                &config.merge_key(),
                &config.extra_columns(),
                self.mode.recorded_at_ceiling(),
            ))
            .await
            .map_err(Error::from)?;

        // A provider rather than a view: eliding resolution needs per-file
        // version statistics for the range being scanned, which a view cannot
        // see and a provider is handed on every call.
        let resolved_provider: Arc<dyn TableProvider> =
            Arc::new(crate::planner::ResolvedTableProvider::new(
                tiered,
                Arc::clone(&cold),
                config.name(),
                resolution_plan,
            ));
        ctx.register_table(&resolved, Arc::clone(&resolved_provider))
            .map_err(Error::from)?;

        // Completeness reads the *resolved* table: a corrected interval is one
        // interval, and counting both its versions would report a complete day
        // as having more intervals than the calendar allows.
        let completeness = super::completeness::CompletenessBinding::new(
            resolved_provider,
            resolved.clone(),
            config.discriminator_columns(),
        );
        ctx.register_udtf(
            super::CompletenessFunction::NAME,
            Arc::new(super::CompletenessFunction::new(vec![completeness.clone()])),
        );

        info!(
            table = config.name(),
            raw = %raw,
            resolved = %resolved,
            mode = ?self.mode,
            "meterstore ready"
        );

        Ok(MeterStore {
            ctx,
            hot,
            cold,
            config,
            cold_provider: provider,
            registry: self.registry,
            mode: self.mode,
            row_scope: self.row_scope,
            completeness,
            // Set by `as_of`, which is the only thing that pins a snapshot.
            pinned_watermark: None,
        })
    }
}

/// The refusal for application statements on an append below the watermark.
fn cold_has_no_transaction(table: &str, watermark: TieringWatermark) -> Error {
    Error::config(format!(
        "{table}: these intervals are below the watermark {watermark}, in the Iceberg tier, \
         where an append with application statements is not offered. A conditional write \
         (correct_if_current_with) carries statements on either tier"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TableConfig;

    #[test]
    fn the_resolved_name_drops_the_versions_suffix() {
        assert_eq!(resolved_name("readings_versions"), "readings");
        assert_eq!(resolved_name("readings"), "readings");
        assert_eq!(resolved_name("gas_versions"), "gas");
    }

    #[test]
    fn the_raw_name_always_carries_the_suffix() {
        // Whichever name the table was configured with, the unresolved relation
        // must announce that it holds every version.
        assert_eq!(raw_name("readings_versions"), "readings_versions");
        assert_eq!(raw_name("readings"), "readings_versions");
    }

    #[test]
    fn the_two_names_never_collide() {
        for physical in ["readings", "readings_versions", "gas"] {
            assert_ne!(resolved_name(physical), raw_name(physical));
        }
    }

    #[test]
    fn a_suffix_only_at_the_end_is_stripped() {
        assert_eq!(resolved_name("versions_readings"), "versions_readings");
    }

    #[tokio::test]
    async fn building_without_a_tier_is_an_error() {
        let err = MeterStore::builder()
            .table(TableConfig::new("readings").build().unwrap())
            .build()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("hot tier"));
    }

    #[tokio::test]
    async fn building_without_a_table_config_is_an_error() {
        let err = MeterStore::builder().build().await.unwrap_err();
        assert!(err.to_string().contains("hot tier") || err.to_string().contains("table"));
    }
}
