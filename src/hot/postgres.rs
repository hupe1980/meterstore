//! PostgreSQL hot tier.
//!
//! The table is declaratively partitioned by `from` so that purging an archived
//! window is `DROP TABLE` — an `O(1)` catalog operation — rather than a row-wise
//! `DELETE`. At 15-minute metering volume the difference is not a micro-
//! optimisation: deleting a day of readings for 100 k measuring points would
//! create ~9.6 M dead tuples, all of which autovacuum must then clean up while
//! competing with the operational workload the tiering exists to protect.

use async_trait::async_trait;
use jiff::SignedDuration;
use jiff::Timestamp;
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};

use crate::pgtime::{PgDate, PgTimestamp};
use tracing::{debug, info, warn};

use crate::arrow::array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use crate::encode::schema::{self, VALUE_PRECISION, VERSION_PRECISION, VERSION_SCALE, col};
use crate::error::{Error, Result};
use crate::planner::TimeRange;
use crate::tiering::store::{
    BatchStream, ColdStore, HotStore, PartitionId, ReaderPin, Reclamation, ScanSpec,
};
use crate::watermark::TieringWatermark;

/// A PostgreSQL-backed hot tier.
#[derive(Debug, Clone)]
pub struct PostgresHot {
    pool: PgPool,
    scan_chunk_rows: usize,
    integrity_constraints: bool,
    ddl_lock_timeout: SignedDuration,
}

impl PostgresHot {
    /// Rows fetched per round trip when streaming a range, when a `ScanSpec`
    /// does not say.
    ///
    /// Taken from [`config::defaults`] rather than written again here: two
    /// literals are two things to change, and the pair disagreeing would make the
    /// archival path and the query path hold different amounts of memory for one
    /// configured table.
    ///
    /// [`config::defaults`]: crate::config::defaults
    const DEFAULT_SCAN_CHUNK_ROWS: usize = crate::config::defaults::SCAN_CHUNK_ROWS;

    /// How long a DDL statement waits for a lock before giving up.
    ///
    /// Three seconds. The statements themselves are catalogue updates that take
    /// microseconds once they hold the lock, so this is entirely a bound on
    /// *waiting* — and the thing being waited for is an `ACCESS EXCLUSIVE` lock
    /// on a table that ingest is writing to continuously. Long enough that an
    /// ordinary transaction commits and the DDL proceeds; short enough that a
    /// forgotten `BEGIN` does not take the write path down with it.
    const DEFAULT_DDL_LOCK_TIMEOUT: SignedDuration = SignedDuration::from_secs(3);

    /// The hot tier over a [`Database`](crate::Database).
    ///
    /// The pool is the store's own: every connection in it is TLS by the
    /// crate's rule and is cleared of advisory locks when it is checked in,
    /// which is what keeps a cancelled archive lease from wedging archival.
    pub fn new(database: crate::Database) -> Self {
        Self {
            pool: database.pool().clone(),
            scan_chunk_rows: Self::DEFAULT_SCAN_CHUNK_ROWS,
            integrity_constraints: true,
            ddl_lock_timeout: Self::DEFAULT_DDL_LOCK_TIMEOUT,
        }
    }

    /// How long a DDL statement waits for a lock before giving up. Three seconds.
    ///
    /// PostgreSQL grants locks **in arrival order**, so a statement waiting for
    /// `ACCESS EXCLUSIVE` blocks every reader and writer behind it — and archival
    /// takes that lock on its own schedule. Timed out, the statement gives up
    /// having changed nothing: the cycle reports
    /// [`deferred`](field@crate::ArchivalOutcome::deferred) and a write gets a
    /// retryable [`LockTimeout`](crate::Error::LockTimeout). Untimed, the same
    /// condition is an ingest outage.
    ///
    /// Raise it where the hot table carries long transactions by design; every
    /// second added is a second the whole table can stall for. Below a second,
    /// a detach loses to any transaction in flight and archival stops
    /// progressing. `0` restores PostgreSQL's own queue-behind-me behaviour.
    ///
    /// The full argument is under [Operations][ops].
    ///
    /// [ops]: https://hupe1980.github.io/meterstore/docs/operations/#locks-and-why-ddl-gives-up
    pub fn ddl_lock_timeout(mut self, timeout: SignedDuration) -> Self {
        self.ddl_lock_timeout = timeout.max(SignedDuration::ZERO);
        self
    }

    /// Whether each partition refuses writes that would silently corrupt a sum.
    ///
    /// **On by default.** Two GiST exclusion constraints per partition, both
    /// guarding failures that produce a wrong number rather than an error:
    ///
    /// 1. **Overlapping intervals within one version.** The primary key is the
    ///    merge key plus `version`, so two rows for one channel at one version
    ///    must differ in `from` — and two ranges that differ in `from` can still
    ///    overlap. A delivery carrying one hour *and* the quarter-hours inside it
    ///    leaves five rows where four belong, and every aggregate over them is
    ///    inflated. Scoped to a single version, because a correction *is* a
    ///    higher version covering the same span and has to stay legal.
    ///
    /// 2. **A second operator for one interval.** A version is
    ///    comparable only within its `(operator, month)` scope, so two operators
    ///    for one `(malo_id, obis_code, from)` give two incomparable scopes and
    ///    **both** winners survive into the resolved view. The realistic cause
    ///    is a caller passing a forwarding party's MP-ID, or a tenant id, where
    ///    the version's sender belongs.
    ///
    /// A store deliberately keeping **two parties' assertions about one
    /// reading** is refused by constraint 2; declare an `identity_column` for
    /// the reporting party instead, which makes them two readings no aggregate
    /// can conflate.
    ///
    /// Turning this off trades both guarantees for insert throughput — two GiST
    /// indexes per partition on the busiest table in the schema — and wants a
    /// measurement in hand. What is left is *detection* rather than refusal:
    ///
    /// * An **overlap** shows up in completeness as `surplus`.
    /// * A **duplicated scope** reaches the typed reads, which refuse to fold two
    ///   values at one instant and raise [`Error::InvariantViolated`].
    /// * Neither covers a `SUM` written in SQL, which will simply be twice the
    ///   truth.
    ///
    /// Requires `btree_gist` (PostgreSQL contrib), created on demand.
    pub fn integrity_constraints(mut self, enabled: bool) -> Self {
        self.integrity_constraints = enabled;
        self
    }

    /// Set how many rows a streaming scan fetches per round trip.
    pub fn scan_chunk_rows(mut self, rows: usize) -> Self {
        self.scan_chunk_rows = rows.max(1);
        self
    }

    /// Create the partitioned parent table if it does not exist.
    ///
    /// Uses the default interval shape, merge key, and measurement scale.
    pub async fn create_table(&self, table: &str) -> Result<()> {
        self.create_table_for(&crate::TableConfig::new(table).build()?)
            .await
    }

    /// Create or verify the partitioned hot table for this configuration.
    pub async fn create_table_for(&self, config: &crate::ValidatedTableConfig) -> Result<()> {
        let table = config.name();
        let merge_key = &config.merge_key();
        let extra = &config.extra_columns();
        let time_model = config.time_model();
        let value_scale = config.value_scale();
        let mut extra_ddl = String::new();
        for f in extra {
            extra_ddl.push_str(&column_ddl(f)?);
            extra_ddl.push_str(",\n                ");
        }

        // A table that identifies a reading by its Messlokation puts `melo_id` in
        // the primary key, and a primary-key column cannot be null — nor should
        // it be: a null does not compare equal to itself, so two such rows would
        // never resolve against each other. Everywhere else the column stays
        // optional, because a Lastgang is a Marktlokation's channel and the
        // meter behind it need not be named.
        let melo_ddl = match merge_key.iter().any(|c| c == col::MELO_ID) {
            true => " NOT NULL",
            false => "",
        };

        // An instant has no end, so on a point table the column stays null.
        let to_ddl = match time_model.has_interval_end() {
            true => "      NOT NULL",
            false => "",
        };
        let checks = declared_checks(config);

        let ddl = format!(
            r#"
            CREATE TABLE IF NOT EXISTS "{table}" (
                malo_id       TEXT             NOT NULL,
                melo_id       TEXT{melo_ddl},
                obis_code     TEXT             NOT NULL,
                sparte        TEXT             NOT NULL,
                "from"        TIMESTAMPTZ      NOT NULL,
                -- On an interval table: the span's exclusive end, present and
                -- after the start. On a point table there is no end — a
                -- Zählerstand is a register value at an instant — so the column
                -- is null and `to IS NULL` is what tells a reader that `value`
                -- is a cumulative reading rather than energy over a span.
                "to"          TIMESTAMPTZ{to_ddl},
                value         NUMERIC({VALUE_PRECISION},{value_scale}) NOT NULL,
                -- Water is m³ and gas may be either side of the Brennwert
                -- conversion, so the number's dimension is stored, never implied
                -- by the column name.
                unit          TEXT             NOT NULL,
                quality       TEXT             NOT NULL,
                resolution    TEXT,
                source_kind   TEXT             NOT NULL,
                source_detail TEXT,
                provenance    TEXT,
                version       NUMERIC({VERSION_PRECISION},{VERSION_SCALE}) NOT NULL,
                version_scope TEXT             NOT NULL,
                recorded_at   TIMESTAMPTZ      NOT NULL,
                -- The day this reading is balanced on: the Berlin calendar day,
                -- or the 06:00-06:00 Gastag for gas. Derived by the encoder from
                -- `from` and `sparte` and stored because no portable SQL
                -- expresses the rule — see `encode::schema`. Not checked here:
                -- PostgreSQL would need the Gastag rule to check it, which is
                -- the very thing being avoided.
                balancing_day DATE             NOT NULL,
                {extra_ddl}
                {checks},
                PRIMARY KEY ({pk})
            ) PARTITION BY RANGE ("from")
            "#,
            extra_ddl = extra_ddl,
            checks = checks
                .iter()
                .map(DeclaredCheck::ddl)
                .collect::<Vec<_>>()
                .join(",\n                "),
            pk = merge_key
                .iter()
                .map(|c| format!("{c:?}"))
                .chain(std::iter::once("version".to_string()))
                .collect::<Vec<_>>()
                .join(", "),
        );
        let identifiers = std::iter::once(table)
            .chain(merge_key.iter().map(String::as_str))
            .chain(extra.iter().map(|f| f.name().as_str()));
        // One transaction, one creator at a time across the database. Replicas
        // start together, and `IF NOT EXISTS` does not serialise them: two
        // creators of one relation collide on PostgreSQL's own catalogue.
        //
        // Waiting for a peer queues no reader and no writer, so it has its own
        // limit: under the store's timeout, the last of several replicas would
        // refuse to start on a slow database. Every table lock below is taken
        // under the store's, so a start behind a long query is a retryable
        // refusal rather than a queue every writer joins.
        let mut tx = self.pool.begin().await.map_err(pg)?;
        let wait = format!(
            "SET LOCAL lock_timeout = {}",
            PEER_CREATION_WAIT.as_millis()
        );
        sqlx::query(checked(wait, [""; 0])?)
            .execute(&mut *tx)
            .await
            .map_err(pg)?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(lock_key("create", "tables"))
            .execute(&mut *tx)
            .await
            .map_err(|e| pg_ddl(table, "wait for another creator", PEER_CREATION_WAIT, e))?;
        sqlx::query("SET LOCAL lock_timeout TO DEFAULT")
            .execute(&mut *tx)
            .await
            .map_err(pg)?;
        self.set_lock_timeout(&mut tx).await?;
        let refused = |e| pg_ddl(table, "create tables", self.ddl_lock_timeout, e);
        sqlx::query(checked(ddl, identifiers)?)
            .execute(&mut *tx)
            .await
            .map_err(refused)?;

        // `CREATE TABLE IF NOT EXISTS` is a no-op on an existing table, which is
        // what makes `create_tables` safe to call on every start — and what
        // makes a *changed* declaration silent. Everything this DDL encodes is
        // therefore read back and compared: what cannot change is refused, and
        // columns and checks are brought to the declaration.
        Self::verify_declaration(&mut tx, table, merge_key, time_model, value_scale).await?;
        self.add_declared_columns(&mut tx, table, extra).await?;
        self.reconcile_checks(&mut tx, table, extra, checks).await?;

        // The dominant read is one meter over a time range. Looked up first:
        // `CREATE INDEX IF NOT EXISTS` locks the table against writes before it
        // finds the index there, and this runs on every start.
        let index = format!("{table}_malo_from_idx");
        if !relation_exists_in(&mut tx, &index).await? {
            let idx = format!(r#"CREATE INDEX "{index}" ON "{table}" (malo_id, "from")"#);
            sqlx::query(checked(idx, [table])?)
                .execute(&mut *tx)
                .await
                .map_err(refused)?;
        }

        // One row per table, written by `drop_partition` and read by every hot
        // scan. `IF NOT EXISTS` so the second table created in a deployment
        // finds it already there.
        sqlx::query(
            r#"CREATE TABLE IF NOT EXISTS meterstore_reclaimed (
                   "table"         TEXT        PRIMARY KEY,
                   -- Exclusive: everything strictly below this instant has had
                   -- its hot partition dropped. A scan reaching below it is
                   -- asking for rows this tier deliberately gave up, which is
                   -- the one absence an enumeration cannot tell from a window
                   -- nothing was ever written to.
                   reclaimed_below TIMESTAMPTZ NOT NULL
               )"#,
        )
        .execute(&mut *tx)
        .await
        .map_err(refused)?;

        // Writer admission only. A reservation can precede the cold commit,
        // so neither readers nor reclamation may use it as their boundary.
        sqlx::query(
            r#"CREATE TABLE IF NOT EXISTS meterstore_creation (
            "table" TEXT PRIMARY KEY, closed_below TIMESTAMPTZ
        )"#,
        )
        .execute(&mut *tx)
        .await
        .map_err(refused)?;
        sqlx::query(
            r#"INSERT INTO meterstore_creation ("table") VALUES ($1)
            ON CONFLICT DO NOTHING"#,
        )
        .bind(table)
        .execute(&mut *tx)
        .await
        .map_err(refused)?;

        // The reclamation floor live queries hold, one row per plan that spans
        // both tiers. `pin` is a sequence rather than a uuid because nothing
        // outside this database ever mints one.
        //
        // `expires_at` is the cap, not a hint: a query killed with its process
        // never reaches `release_pin`, and without an expiry one such death
        // holds a partition forever — a worse failure than the shortfall the
        // registry exists to stop.
        sqlx::query(
            r#"CREATE TABLE IF NOT EXISTS meterstore_pins (
                   pin        BIGSERIAL   PRIMARY KEY,
                   "table"    TEXT        NOT NULL,
                   -- The boundary the plan was cut at. Everything at or above it
                   -- is the hot half this reader is still entitled to.
                   watermark  TIMESTAMPTZ NOT NULL,
                   expires_at TIMESTAMPTZ NOT NULL
               )"#,
        )
        .execute(&mut *tx)
        .await
        .map_err(refused)?;

        // The reclaimer's question is `min(watermark) for one table`, asked once
        // per candidate partition inside a DDL transaction. Answer it from an
        // index so a deployment with many concurrent readers does not pay a seq
        // scan while holding `ACCESS EXCLUSIVE`.
        sqlx::query(
            r#"CREATE INDEX IF NOT EXISTS meterstore_pins_table_watermark
                   ON meterstore_pins ("table", watermark)"#,
        )
        .execute(&mut *tx)
        .await
        .map_err(refused)?;

        // A cold correction's application statements, recorded before its
        // Iceberg commit and deleted in the transaction that runs them. A row
        // here outlives only a writer that died between the two commits.
        sqlx::query(
            r#"CREATE TABLE IF NOT EXISTS meterstore_intents (
                   commit_id     TEXT        PRIMARY KEY,
                   "table"       TEXT        NOT NULL,
                   base_snapshot BIGINT      NOT NULL,
                   -- Whose rows the statements write: an erasure looks here.
                   namespace     TEXT        NOT NULL,
                   subjects      TEXT[]      NOT NULL,
                   statements    JSONB       NOT NULL,
                   outcome       JSONB       NOT NULL,
                   created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
               )"#,
        )
        .execute(&mut *tx)
        .await
        .map_err(refused)?;

        tx.commit().await.map_err(refused)?;
        info!(table, "hot table ready");
        Ok(())
    }

    /// Refuse a configuration the existing table cannot be reconciled with.
    ///
    /// The declaration is baked into the DDL; creating an existing table is a no-op:
    ///
    /// * **The primary key**, which *is* the merge key. Resolution would
    ///   partition by the new one while the table enforced the old, so the
    ///   second reading a wider key exists to admit conflicts on the narrower
    ///   primary key and is skipped — invisible to the divergence check too,
    ///   which joins on the new key.
    /// * **The measurement scale.** PostgreSQL rounds inputs to the stored scale.
    ///   A mismatched writer could lose a fractional digit on a successful insert.
    /// * **Whether `to` carries a span end.** `value` is interval energy on one
    ///   model and a cumulative register reading on the other, and one table
    ///   holding both carries a column no aggregate can interpret.
    ///
    /// The cold tier gets the equivalent from `evolution::compare`. This is the
    /// hot half of the same rule, and it fires at `create_tables` — on start,
    /// before a row is written.
    async fn verify_declaration(
        conn: &mut sqlx::PgConnection,
        table: &str,
        merge_key: &[String],
        time_model: crate::config::TimeModel,
        value_scale: i8,
    ) -> Result<()> {
        let expected: Vec<String> = merge_key
            .iter()
            .cloned()
            .chain(std::iter::once(col::VERSION.to_string()))
            .collect();
        let stored = primary_key_columns(&mut *conn, table).await?;
        if stored != expected {
            return Err(Error::config(format!(
                "{table} already exists with the primary key ({}), but this configuration \
                 declares the merge key ({}). The primary key is the merge key, and \
                 `CREATE TABLE IF NOT EXISTS` cannot change it — so resolution would \
                 partition by one key while the table enforced the other, and a reading \
                 the wider key exists to keep apart would be dropped with nothing \
                 reporting it. Restore the declaration, or create a new table",
                stored.join(", "),
                expected.join(", "),
            )));
        }

        let stored_type: String = sqlx::query_scalar(
            "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = $1::regclass AND attname = 'value' AND NOT attisdropped"
        )
        .bind(format!("\"{table}\""))
        .fetch_one(&mut *conn)
        .await
        .map_err(pg)?;
        let expected_type = format!("numeric({VALUE_PRECISION},{value_scale})");
        if stored_type != expected_type {
            return Err(Error::config(format!(
                "hot table {table}.value has type {stored_type}, configured {expected_type}; create a new table to change value_scale"
            )));
        }

        let stored_model = has_interval_end(&mut *conn, table).await?;
        if stored_model != time_model.has_interval_end() {
            return Err(Error::config(format!(
                "{table} already exists as a {} table, but this configuration declares {}. \
                 `value` is interval energy on one and a cumulative register reading on the \
                 other, so one table cannot hold both. Declare a second table",
                match stored_model {
                    true => crate::config::TimeModel::Interval,
                    false => crate::config::TimeModel::Point,
                },
                time_model,
            )));
        }

        Ok(())
    }
}

/// Refuse intervals that overlap another at the same version, and a reading that
/// carries two operators.
///
/// Attached per partition, not to the parent: PostgreSQL rejects `EXCLUDE` on a
/// partitioned table unless the constraint compares the partition key with `=`,
/// and the partition key is `from` — which appears here inside a range, not as an
/// equality. So it sees one window: a span reaching past the end of its own
/// window can overlap a row of the next, and that is found on read rather than
/// refused, by completeness and the typed reads.
///
/// The equality columns are read from the parent's **primary key**, minus `from`,
/// so a deployment that extends the merge key with identity columns gets an
/// exclusion over the same notion of "the same reading" that resolution uses.
/// Deriving them rather than passing them in keeps the two from disagreeing — the
/// failure mode would be an exclusion that spans tenants, rejecting one
/// operator's reading because another reported the same meter.
///
/// Takes a connection rather than the pool so it runs inside the transaction that
/// created the partition — outside it, the `ALTER TABLE` would target a relation
/// no other session can see yet.
async fn add_integrity_constraints(
    conn: &mut sqlx::PgConnection,
    table: &str,
    partition: &str,
    lock_timeout: SignedDuration,
) -> Result<()> {
    install_btree_gist(conn, table, lock_timeout).await?;

    let key = primary_key_columns(&mut *conn, table).await?;
    let equality: Vec<String> = key
        .iter()
        .filter(|c| c.as_str() != col::FROM)
        .map(|c| format!("{c:?} WITH ="))
        .collect();
    if equality.is_empty() {
        return Err(Error::config(format!(
            "{table} has no primary key columns besides {:?}, so an overlap \
                 exclusion would compare every row against every other",
            col::FROM
        )));
    }

    // Only an interval table has spans to overlap. A point table's rows are
    // instants: `tstzrange` needs an end, and two instants cannot overlap at
    // all — the primary key already refuses two rows at one `(merge key,
    // version)`, which is the whole of what uniqueness means there.
    // The primary key already resolves equal starts at one identity/version.
    // Limiting the range exclusion to distinct starts keeps a concurrent
    // exact replay on the unique index's ON CONFLICT path.
    if has_interval_end(&mut *conn, table).await? {
        let ddl = format!(
            r#"ALTER TABLE "{partition}" ADD CONSTRAINT "{partition}_no_overlap"
                   EXCLUDE USING gist ({}, "from" WITH <>, tstzrange("from", "to", '[)') WITH &&)"#,
            equality.join(", "),
        );
        let identifiers = std::iter::once(partition).chain(key.iter().map(String::as_str));
        sqlx::query(checked(ddl, identifiers)?)
            .execute(&mut *conn)
            .await
            .map_err(|e| pg_ddl(partition, "add overlap exclusion", lock_timeout, e))?;
    }

    // One operator per reading.
    //
    // A version is comparable only within its `(operator, month)` scope, and
    // resolution partitions by that scope — so two operators for one reading
    // produce two winners, both of which survive into the resolved view and
    // double every sum over them. The month half of the scope is guarded at
    // encode time; this is the operator half, which can only be checked
    // against what is already stored.
    //
    // Equality on the **whole** merge key, because the conflict is two rows
    // for the same reading; `<>` on the operator, because the conflict is
    // that they disagree about it. `version` is deliberately absent: a
    // correction is a different version and must stay legal, but it must
    // still come from the same operator.
    //
    // The operator is the part of `version_scope` before the separator,
    // which is unambiguous because `VersionScope` refuses an operator
    // containing one.
    let key = primary_key_columns(&mut *conn, table).await?;
    let merge_key: Vec<String> = key
        .iter()
        .filter(|c| c.as_str() != col::VERSION)
        .map(|c| format!("{c:?} WITH ="))
        .collect();

    let ddl = format!(
        r#"ALTER TABLE "{partition}" ADD CONSTRAINT "{partition}_one_operator"
               EXCLUDE USING gist ({}, split_part(version_scope, ':', 1) WITH <>)"#,
        merge_key.join(", "),
    );
    let identifiers = std::iter::once(partition).chain(key.iter().map(String::as_str));
    sqlx::query(checked(ddl, identifiers)?)
        .execute(&mut *conn)
        .await
        .map_err(|e| pg_ddl(partition, "add operator exclusion", lock_timeout, e))?;

    Ok(())
}

/// Install `btree_gist`, which supplies the GiST equality operators for text
/// and numeric that the exclusions combine with `&&`. It ships in contrib.
///
/// `IF NOT EXISTS` does not serialise two creators: the loser fails on
/// PostgreSQL's extension catalogue. So the first partitions of a database, which
/// every writer creates at once, take a lock here and look again under it.
/// Contention stays retryable; only a refusal is the operator's to resolve.
async fn install_btree_gist(
    conn: &mut sqlx::PgConnection,
    table: &str,
    lock_timeout: SignedDuration,
) -> Result<()> {
    const INSTALLED: &str =
        "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'btree_gist')";
    let installed: bool = sqlx::query_scalar(INSTALLED)
        .fetch_one(&mut *conn)
        .await
        .map_err(pg)?;
    if installed {
        return Ok(());
    }
    let failed = |e| match pg_ddl(table, "install btree_gist", lock_timeout, e) {
        e if e.is_retryable() => e,
        e => Error::config(format!(
            "overlap exclusion needs the btree_gist extension, and creating it \
             failed ({e}). Install it as a superuser, or disable the check with \
             PostgresHot::integrity_constraints(false) and accept that an \
             overlapping delivery is then detected by completeness rather than \
             refused"
        )),
    };
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_key("extension", "btree_gist"))
        .execute(&mut *conn)
        .await
        .map_err(failed)?;
    sqlx::query("CREATE EXTENSION IF NOT EXISTS btree_gist")
        .execute(&mut *conn)
        .await
        .map_err(failed)?;
    Ok(())
}

/// Whether the parent table's rows carry a span end.
///
/// Read from the table rather than passed in, and that is the point: the table
/// **is** the record of its own time model, so `ensure_partitions` — called on
/// every write path — does not have to carry a second copy of a fact that could
/// then disagree with the DDL it is about to extend.
///
/// `to NOT NULL` is exactly the declaration
/// [`TimeModel::has_interval_end`](crate::config::TimeModel::has_interval_end)
/// produces, so the round trip is closed.
async fn has_interval_end(conn: &mut sqlx::PgConnection, table: &str) -> Result<bool> {
    sqlx::query_scalar::<_, bool>(
        r#"SELECT a.attnotnull
               FROM   pg_attribute a
               WHERE  a.attrelid = $1::regclass
                AND   a.attname = 'to'
                AND   NOT a.attisdropped"#,
    )
    .bind(format!("\"{table}\""))
    .fetch_optional(&mut *conn)
    .await
    .map_err(pg)?
    .ok_or_else(|| {
        Error::config(format!(
            "{table} has no {:?} column, so its time model cannot be read",
            col::TO
        ))
    })
}

/// The parent table's primary key columns, in key order.
async fn primary_key_columns(conn: &mut sqlx::PgConnection, table: &str) -> Result<Vec<String>> {
    let rows: Vec<String> = sqlx::query_scalar(
        r#"SELECT a.attname::text
               FROM   pg_index i
               JOIN   pg_attribute a
                 ON   a.attrelid = i.indrelid
                AND   a.attnum = ANY(i.indkey)
               WHERE  i.indrelid = $1::regclass
                AND   i.indisprimary
               ORDER  BY array_position(i.indkey, a.attnum)"#,
    )
    .bind(format!("\"{table}\""))
    .fetch_all(&mut *conn)
    .await
    .map_err(pg)?;

    if rows.is_empty() {
        return Err(Error::config(format!(
            "{table} has no primary key; the overlap exclusion derives its \
             equality columns from it"
        )));
    }
    Ok(rows)
}

impl PostgresHot {
    /// Insert one batch and report what each row did to the current value.
    ///
    /// The prior state and the insert run in **one transaction**. Reading the
    /// prior state separately would race the write — and be wrong precisely when
    /// two corrections arrive together, which is when an audit trail matters.
    ///
    /// What the rows *do* on their way in — deduplication, and the refusal to
    /// restate a value under an existing version — is [`insert_rows`]'s, which
    /// this shares with the plain append path.
    ///
    /// [`insert_rows`]: Self::insert_rows
    async fn insert_reporting(
        &self,
        table: &str,
        merge_key: &[String],
        batch: &RecordBatch,
        guard: Option<(SignedDuration, &dyn ColdStore)>,
        expected: Option<&[crate::ScopedVersion]>,
        beside: crate::ApplicationRows<'_>,
    ) -> Result<Vec<crate::session::Displacement>> {
        // The reporting snapshot is valid only for a committed transaction.
        // Both a serialization failure and a deadlock confirm a complete abort,
        // so the application's statements run again in the next attempt: the
        // aborted one committed none of them.
        let mut attempt = 0;
        loop {
            match self
                .insert_reporting_once(table, merge_key, batch, guard, expected, beside)
                .await
            {
                Err(Error::ConcurrentWrite) if attempt + 1 < WRITE_ATTEMPTS => {
                    tokio::time::sleep(crate::backoff::full_jitter(WRITE_BACKOFF_MS << attempt))
                        .await;
                    attempt += 1;
                }
                // A lock declined inside the write names the write: PostgreSQL
                // reports no relation for a lock timeout, and the timeout in
                // force on the guarded write is this store's.
                Err(Error::LockTimeout {
                    relation,
                    operation,
                    waited_ms: None,
                }) => {
                    return Err(Error::LockTimeout {
                        relation: if relation == "<unknown>" {
                            table.to_string()
                        } else {
                            relation
                        },
                        operation: if operation == "statement" {
                            "write".to_string()
                        } else {
                            operation
                        },
                        waited_ms: guard.and(self.lock_timeout_ms()),
                    });
                }
                outcome => return outcome,
            }
        }
    }

    async fn insert_reporting_once(
        &self,
        table: &str,
        merge_key: &[String],
        batch: &RecordBatch,
        guard: Option<(SignedDuration, &dyn ColdStore)>,
        expected: Option<&[crate::ScopedVersion]>,
        beside: crate::ApplicationRows<'_>,
    ) -> Result<Vec<crate::session::Displacement>> {
        use crate::session::{Displacement, Effect, StoredValue};

        let n = batch.num_rows();
        if expected.is_some_and(|e| e.len() != n) {
            return Err(Error::encode(
                "intervals",
                "a conditional correction names one predecessor per row",
            ));
        }
        if n == 0 {
            return Ok(Vec::new());
        }

        // Identity columns are part of what names a reading: with a `tenant`
        // column, `(malo_id, obis_code, from)` alone names two different
        // readings, and a report keyed on it would attribute one tenant's
        // correction to another's value.
        let identity: Vec<String> = merge_key
            .iter()
            .filter(|c| !crate::encode::schema::MERGE_KEY.contains(&c.as_str()))
            .cloned()
            .collect();

        let schema = batch.schema();
        let assertions: Vec<_> = schema
            .fields()
            .iter()
            .filter(|field| {
                crate::config::is_assertion_column(field)
                    && !matches!(field.name().as_str(), col::TO | col::QUALITY | col::UNIT)
            })
            .map(|field| field.name())
            .collect();
        let value_of = |row: usize| -> Result<StoredValue> {
            let r = RowView::new(batch, row)?;
            Ok(StoredValue {
                to: r.to,
                value: r.value,
                assertion_attributes: assertions
                    .iter()
                    .map(|name| {
                        let column = batch
                            .column_by_name(name)
                            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                            .ok_or_else(|| {
                                Error::encode(name.as_str(), "expected a text assertion attribute")
                            })?;
                        Ok((
                            (*name).clone(),
                            (!column.is_null(row)).then(|| column.value(row).to_string()),
                        ))
                    })
                    .collect::<Result<_>>()?,
                unit: r
                    .unit
                    .parse()
                    .map_err(|e| Error::decode(col::UNIT, format!("{:?}: {e}", r.unit)))?,
                quality: r
                    .quality
                    .parse()
                    .map_err(|e| Error::decode(col::QUALITY, format!("{:?}: {e}", r.quality)))?,
                version: crate::version::ScopedVersion::new(
                    crate::version::VersionScope::parse(r.version_scope)?,
                    decimal_to_version(r.version)?,
                ),
                recorded_at: r.recorded_at,
            })
        };

        let mut rows = Vec::with_capacity(n);
        for row in 0..n {
            let r = RowView::new(batch, row)?;
            let mut ident = Vec::with_capacity(identity.len());
            for name in &identity {
                ident.push((name.clone(), key_column(batch, name, row)?.to_string()));
            }
            rows.push((
                (r.malo.to_string(), r.obis.to_string(), r.from, ident),
                value_of(row)?,
            ));
        }

        // **Every** stored version for the affected readings, not just the
        // winner. The winner alone cannot say whether this exact version is
        // already present, which is what separates a replay from a backfill.
        let malo: Vec<String> = rows.iter().map(|(k, ..)| k.0.clone()).collect();
        let obis: Vec<String> = rows.iter().map(|(k, ..)| k.1.clone()).collect();
        let from: Vec<Timestamp> = rows.iter().map(|(k, ..)| k.2).collect();
        let mut conn = None;
        let mut tx = match guard {
            Some((step, cold)) => {
                let conn = conn.insert(self.pool.acquire().await.map_err(pg)?);
                self.begin_single_tier(conn, table, step, cold, &from)
                    .await?
            }
            None => self
                .pool
                .begin_with("BEGIN ISOLATION LEVEL SERIALIZABLE")
                .await
                .map_err(pg)?,
        };

        let ident_select = identity
            .iter()
            .chain(assertions.iter().copied())
            .map(|c| format!(", s.{c:?}"))
            .collect::<String>();
        let sql = format!(
            r#"SELECT s.malo_id, s.obis_code, s."from", s.value, s.unit, s.quality,
                      s.version, s.version_scope, s.recorded_at, s."to"{ident_select}
               FROM "{table}" s
               JOIN unnest($1::text[], $2::text[], $3::timestamptz[])
                      AS k(malo_id, obis_code, "from")
                 ON s.malo_id = k.malo_id
                AND s.obis_code = k.obis_code
                AND s."from" = k."from""#
        );
        let identifiers = std::iter::once(table).chain(
            identity
                .iter()
                .chain(assertions.iter().copied())
                .map(String::as_str),
        );
        let stored = sqlx::query(checked(sql, identifiers)?)
            .bind(&malo)
            .bind(&obis)
            .bind(from.iter().copied().map(PgTimestamp).collect::<Vec<_>>())
            .fetch_all(&mut *tx)
            .await
            .map_err(pg)?;

        type Key = (String, String, Timestamp, Vec<(String, String)>);
        let mut current: std::collections::HashMap<Key, StoredValue> = Default::default();
        let mut exact: std::collections::HashMap<(Key, u128), StoredValue> = Default::default();

        for row in &stored {
            let mut ident = Vec::with_capacity(identity.len());
            for (i, name) in identity.iter().enumerate() {
                ident.push((name.clone(), row.try_get::<String, _>(10 + i).map_err(pg)?));
            }
            let key: Key = (
                row.try_get(0).map_err(pg)?,
                row.try_get(1).map_err(pg)?,
                row.try_get::<PgTimestamp, _>(2).map_err(pg)?.0,
                ident,
            );

            let unit: String = row.try_get(4).map_err(pg)?;
            let quality: String = row.try_get(5).map_err(pg)?;
            let scope: String = row.try_get(7).map_err(pg)?;
            let held = StoredValue {
                to: row
                    .try_get::<Option<PgTimestamp>, _>(col::TO)
                    .map_err(pg)?
                    .map(|t| t.0),
                value: row.try_get(3).map_err(pg)?,
                assertion_attributes: assertions
                    .iter()
                    .map(|name| Ok(((*name).clone(), row.try_get(name.as_str()).map_err(pg)?)))
                    .collect::<Result<_>>()?,
                unit: unit
                    .parse()
                    .map_err(|e| Error::decode(col::UNIT, format!("{unit:?}: {e}")))?,
                quality: quality
                    .parse()
                    .map_err(|e| Error::decode(col::QUALITY, format!("{quality:?}: {e}")))?,
                version: crate::version::ScopedVersion::new(
                    crate::version::VersionScope::parse(&scope)?,
                    decimal_to_version(row.try_get(6).map_err(pg)?)?,
                ),
                recorded_at: row.try_get::<PgTimestamp, _>(8).map_err(pg)?.0,
            };

            exact.insert((key.clone(), held.version.version().get()), held.clone());
            match current.get(&key) {
                // Ordered through `ScopedVersion`, which refuses a comparison
                // across scopes rather than guessing — and the one-operator
                // constraint means that refusal cannot fire for one reading.
                Some(best) if best.version.try_cmp(&held.version)? != std::cmp::Ordering::Less => {}
                _ => {
                    current.insert(key, held);
                }
            }
        }

        // Every row's predecessor before any row is published, in this
        // transaction: one stale slot refuses the whole correction.
        if let Some(expected) = expected {
            for ((key, written), expected) in rows.iter().zip(expected) {
                // A retry whose first attempt committed finds its own successor
                // in the reading's history — current or since superseded by a
                // later correction: that slot is answered, not stale, and the
                // insert below reports it `Duplicate`.
                let replay = exact.get(&(key.clone(), written.version.version().get()));
                if !replay.is_some_and(|held| held.already_publishes(written)) {
                    let held = current.get(key);
                    expected
                        .require_current(held.map(|held| &held.version), (&key.0, &key.1, key.2))?;
                }
                if written.version != expected.next()? {
                    return Err(Error::encode(
                        col::VERSION,
                        "a conditional correction must write the predecessor's successor",
                    ));
                }
            }
        }
        let inserted = self.insert_rows(&mut tx, table, merge_key, batch).await?;

        // Folded in ascending version order, so a batch carrying two versions of
        // one reading reports the second as superseding the first rather than
        // both as superseding whatever was there before.
        let mut order: Vec<usize> = (0..rows.len()).collect();
        order.sort_by_key(|&i| rows[i].1.version.version().get());

        let mut out = vec![None; rows.len()];
        for i in order {
            let (key, written) = &rows[i];
            let prior = current.get(key).cloned();
            // An exact replay returns the original stored terms and transaction
            // time even when another version now wins the reading.
            let (written, replayed) =
                match exact.entry((key.clone(), written.version.version().get())) {
                    std::collections::hash_map::Entry::Occupied(entry) => (entry.into_mut(), true),
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        (entry.insert(written.clone()), false)
                    }
                };

            let effect = match &prior {
                None => Effect::Inserted,
                Some(_) if replayed => Effect::Duplicate,
                Some(p) => match p.version.try_cmp(&written.version)? {
                    std::cmp::Ordering::Less => Effect::Superseded,
                    _ => Effect::Shadowed,
                },
            };
            if effect.changed_current_value() {
                current.insert(key.clone(), written.clone());
            }
            out[i] = Some(Displacement {
                malo_id: key.0.clone(),
                obis_code: key.1.clone(),
                from: key.2,
                to: written.to,
                identity: key.3.clone(),
                effect,
                superseded: prior,
                written: written.clone(),
            });
        }

        let displacements: Vec<Displacement> = out.into_iter().flatten().collect();

        // The application's rows, on this connection and before the commit, so
        // they and the readings are durable together or not at all — and only
        // when this write published something. A batch that inserted nothing is
        // a replay or a retry whose first attempt committed, and that attempt
        // committed its statements with it: running them again would record
        // one write twice. They see what the write did as `meterstore_written`.
        if inserted > 0 && !beside.statements.is_empty() {
            crate::erasure::hold_subjects(&mut tx, beside.namespace, beside.subjects).await?;
            let outcome = crate::statement::outcome_json(&displacements);
            crate::statement::run_with_outcome(&mut tx, beside.statements, &outcome).await?;
        }

        tx.commit().await.map_err(pg)?;
        record_committed_rows(table, inserted, n);
        Ok(displacements)
    }

    async fn append_batch(
        &self,
        table: &str,
        merge_key: &[String],
        batch: &RecordBatch,
    ) -> Result<u64> {
        let mut tx = self.pool.begin().await.map_err(pg)?;
        let inserted = self.insert_rows(&mut tx, table, merge_key, batch).await?;
        tx.commit().await.map_err(pg)?;
        record_committed_rows(table, inserted, batch.num_rows());
        Ok(inserted)
    }

    /// The one insert implementation, so the plain and reporting paths cannot
    /// diverge in what they accept or how they deduplicate.
    ///
    /// **Idempotent by design.** Every ingest transport worth using delivers at
    /// least once — Kafka redelivers after a failed commit, webhooks retry on a
    /// timeout — so a replayed batch is ordinary traffic. `ON CONFLICT DO
    /// NOTHING` makes replay a no-op, and unlike `DO UPDATE` it writes no row
    /// version, so redelivery creates no dead tuples for autovacuum.
    ///
    /// Rows are sent as arrays and expanded with `unnest`, one statement per
    /// batch rather than one per reading. At 96 values per meter per day that
    /// difference is the whole write path.
    ///
    /// A conflict means the same `(merge key, version)` already exists. That is
    /// only legitimate when the row is *identical*: a version identifies one
    /// assertion, so a different value under the same version is a producer
    /// error, and the skipped rows are checked for exactly that rather than
    /// being trusted as a replay.
    ///
    /// Takes a connection rather than the pool so the reporting path can run it
    /// inside the same transaction as the prior-state read — and so **every**
    /// statement it issues, the divergence check included, stays on that one
    /// connection.
    async fn insert_rows(
        &self,
        conn: &mut sqlx::PgConnection,
        table: &str,
        merge_key: &[String],
        batch: &RecordBatch,
    ) -> Result<u64> {
        // Extra columns are part of the row but not of the fixed column list.
        let core = crate::encode::schema::storage_schema(&[]);
        let extra: Vec<String> = batch
            .schema()
            .fields()
            .iter()
            .filter(|f| core.field_with_name(f.name()).is_err())
            .map(|f| f.name().clone())
            .collect();
        let conflict = merge_key
            .iter()
            .map(|c| format!("{c:?}"))
            .chain(std::iter::once("version".to_string()))
            .collect::<Vec<_>>()
            .join(", ");

        let n = batch.num_rows();
        let mut malo = Vec::with_capacity(n);
        let mut melo: Vec<Option<String>> = Vec::with_capacity(n);
        let mut obis = Vec::with_capacity(n);
        let mut sparte = Vec::with_capacity(n);
        let mut from = Vec::with_capacity(n);
        let mut to: Vec<Option<PgTimestamp>> = Vec::with_capacity(n);
        let mut value = Vec::with_capacity(n);
        let mut unit = Vec::with_capacity(n);
        let mut quality = Vec::with_capacity(n);
        let mut resolution: Vec<Option<String>> = Vec::with_capacity(n);
        let mut source_kind = Vec::with_capacity(n);
        let mut source_detail: Vec<Option<String>> = Vec::with_capacity(n);
        let mut provenance: Vec<Option<String>> = Vec::with_capacity(n);
        let mut version = Vec::with_capacity(n);
        let mut version_scope = Vec::with_capacity(n);
        let mut recorded_at = Vec::with_capacity(n);
        let mut balancing_day = Vec::with_capacity(n);

        for row in 0..n {
            let r = RowView::new(batch, row)?;
            malo.push(r.malo.to_string());
            melo.push(r.melo.map(str::to_string));
            obis.push(r.obis.to_string());
            sparte.push(r.sparte.to_string());
            from.push(PgTimestamp(r.from));
            to.push(r.to.map(PgTimestamp));
            value.push(r.value);
            unit.push(r.unit.to_string());
            quality.push(r.quality.to_string());
            resolution.push(r.resolution.map(str::to_string));
            source_kind.push(r.source_kind.to_string());
            source_detail.push(r.source_detail.map(str::to_string));
            provenance.push(r.provenance.map(str::to_string));
            version.push(r.version);
            version_scope.push(r.version_scope.to_string());
            recorded_at.push(PgTimestamp(r.recorded_at));
            balancing_day.push(PgDate(r.balancing_day));
        }

        // Extra column values, as text arrays. Config validation restricts
        // declared extra columns to text for exactly this reason: binding
        // arbitrary Arrow types as Postgres arrays needs a bind arm per type,
        // and every attribute a deployment has actually wanted — tenant,
        // Bilanzkreis, grid area — is a string.
        let mut extra_values: Vec<Vec<Option<String>>> = Vec::with_capacity(extra.len());
        for name in &extra {
            let column = batch
                .column_by_name(name)
                .ok_or_else(|| Error::encode(name, "declared column missing from batch"))?;
            let strings = column
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| Error::encode(name, "extra columns must be text"))?;
            extra_values.push(
                (0..strings.len())
                    .map(|i| (!strings.is_null(i)).then(|| strings.value(i).to_string()))
                    .collect(),
            );
        }

        let extra_cols = extra.iter().map(|c| format!(", {c:?}")).collect::<String>();
        let extra_params = (0..extra.len())
            .map(|i| format!(", ${}::text[]", core_column_count() + 1 + i))
            .collect::<String>();

        // PostgreSQL rounds numeric input to the destination scale. Check the
        // actual destination type in the INSERT, including when the caller
        // supplies a raw Arrow batch or another process recreates the table.
        let batch_schema = batch.schema();
        let crate::arrow::datatypes::DataType::Decimal128(VALUE_PRECISION, scale) =
            batch_schema.field_with_name(col::VALUE)?.data_type()
        else {
            return Err(Error::encode(
                col::VALUE,
                format!("expected Decimal128 with precision {VALUE_PRECISION}"),
            ));
        };
        let expected_type = format!("numeric({VALUE_PRECISION},{scale})");
        let sql = format!(
            r#"WITH shape AS MATERIALIZED (
                   SELECT format_type(atttypid, atttypmod) AS value_type
                   FROM pg_attribute
                   WHERE attrelid = '"{table}"'::regclass AND attname = 'value' AND NOT attisdropped
               ), inserted AS (
               INSERT INTO "{table}" ({core_cols}{extra_cols})
               SELECT * FROM unnest(
                   $1::text[], $2::text[], $3::text[], $4::text[],
                   $5::timestamptz[], $6::timestamptz[], $7::numeric[], $8::text[],
                   $9::text[], $10::text[], $11::text[], $12::text[], $13::text[],
                   $14::numeric[], $15::text[], $16::timestamptz[], $17::date[]{extra_params}
               )
               WHERE (SELECT value_type FROM shape) = '{expected_type}'
               ON CONFLICT ({conflict}) DO NOTHING
               RETURNING 1
               )
               SELECT value_type, (SELECT count(*) FROM inserted) FROM shape"#,
            core_cols = scan_columns(),
        );

        let identifiers = std::iter::once(table)
            .chain(merge_key.iter().map(String::as_str))
            .chain(extra.iter().map(String::as_str));
        let mut query = sqlx::query_as::<_, (String, i64)>(checked(sql, identifiers)?)
            .bind(&malo)
            .bind(&melo)
            .bind(&obis)
            .bind(&sparte)
            .bind(&from)
            .bind(&to)
            .bind(&value)
            .bind(&unit)
            .bind(&quality)
            .bind(&resolution)
            .bind(&source_kind)
            .bind(&source_detail)
            .bind(&provenance)
            .bind(&version)
            .bind(&version_scope)
            .bind(&recorded_at)
            .bind(&balancing_day);

        for values in &extra_values {
            query = query.bind(values);
        }

        let (stored_type, inserted) = query.fetch_one(&mut *conn).await.map_err(pg)?;
        if stored_type != expected_type {
            return Err(Error::encode(
                col::VALUE,
                format!("hot table {table} expects {stored_type}; batch supplies {expected_type}"),
            ));
        }
        let inserted = inserted as u64;

        // `saturating_sub`: `rows_affected` cannot exceed the rows sent, but the
        // difference is a subtraction on the write path and an underflow there
        // panics in a debug build and wraps to ~2^64 in a release one — two
        // different wrong answers to a question that only exists for a metric.
        let skipped = (n as u64).saturating_sub(inserted);

        if skipped > 0 {
            // Replay is fine; a changed value under the same version is not.
            // Compare on the identity the table actually uses. Joining on a
            // narrower key would report divergence between rows that are simply
            // different readings — and a *wider* one would not compile, which is
            // why the identity columns have to reach the `unnest` alias too. A
            // deployment declaring `identity_column("tenant")` otherwise turns
            // every redelivery into a SQL error about a column that does not
            // exist.
            // `melo_id` is excluded even where it *is* part of the merge key:
            // the query below already carries it as its own `incoming` column,
            // and naming it twice in one alias list makes the join's reference
            // to it ambiguous. The join itself is built from the whole merge
            // key, so it still compares on it.
            let identity: Vec<&String> = merge_key
                .iter()
                .filter(|c| {
                    !crate::encode::schema::MERGE_KEY.contains(&c.as_str())
                        && c.as_str() != col::MELO_ID
                })
                .collect();

            let join = merge_key
                .iter()
                .map(|c| format!(r#"stored.{c:?} = incoming.{c:?}"#))
                .chain(std::iter::once(
                    "stored.version = incoming.version".to_string(),
                ))
                .collect::<Vec<_>>()
                .join(" AND ");

            let schema = batch.schema();
            let assertions = schema
                .fields()
                .iter()
                .filter(|field| crate::config::is_assertion_column(field))
                .map(|field| field.name());
            let compared: Vec<_> = identity.iter().copied().chain(assertions.clone()).collect();
            let compared_params = compared
                .iter()
                .enumerate()
                .map(|(i, name)| {
                    let ty = if name.as_str() == col::TO {
                        "timestamptz"
                    } else {
                        "text"
                    };
                    format!(", ${}::{ty}[]", 8 + i)
                })
                .collect::<String>();
            let compared_cols = compared
                .iter()
                .map(|c| format!(", {c:?}"))
                .collect::<String>();
            let attribute_changes = assertions
                .map(|c| format!(" WHEN stored.{c:?} IS DISTINCT FROM incoming.{c:?} THEN '{c}'"))
                .collect::<String>();

            // Two questions of the same join, because a skipped row has exactly
            // two innocent-looking causes and one of them is silent.
            //
            // `value` is the one a producer error reaches: a version identifies
            // one assertion, so a different number under an existing version has
            // to fail rather than be taken for a replay.
            //
            // `melo_id` is the one a *model* error reaches, and it is why this
            // query asks about a column the join may not contain. A
            // Marktlokation may be measured by several Messlokationen, so on a
            // table not keyed by them two meters' registers share a merge key —
            // and where the two readings agree on the number, which two freshly
            // installed meters do, `ON CONFLICT DO NOTHING` drops one with
            // nothing to notice. Naming the cause is the difference between a
            // configuration fix and a hunt.
            let sql = format!(
                r#"SELECT
                       min(CASE WHEN stored.value IS DISTINCT FROM incoming.value THEN 'value'
                           {attribute_changes} END) AS restated_field,
                       count(*) FILTER (
                           WHERE stored.melo_id IS DISTINCT FROM incoming.melo_id) AS relocated,
                       count(*) FILTER (WHERE stored.version_scope <> incoming.version_scope) AS rescoped
                   FROM unnest(
                       $1::text[], $2::text[], $3::timestamptz[],
                       $4::numeric[], $5::numeric[], $6::text[], $7::text[]{compared_params}
                   ) AS incoming(malo_id, obis_code, "from", version, value, melo_id, version_scope{compared_cols})
                   JOIN "{table}" stored ON {join}"#
            );
            let identifiers = std::iter::once(table).chain(
                merge_key
                    .iter()
                    .chain(compared.iter().copied())
                    .map(String::as_str),
            );
            let mut query =
                sqlx::query_as::<_, (Option<String>, i64, i64)>(checked(sql, identifiers)?)
                    .bind(&malo)
                    .bind(&obis)
                    .bind(&from)
                    .bind(&version)
                    .bind(&value)
                    .bind(&melo)
                    .bind(&version_scope);
            for name in compared {
                query = match name.as_str() {
                    col::QUALITY => query.bind(&quality),
                    col::TO => query.bind(&to),
                    col::UNIT => query.bind(&unit),
                    _ => {
                        let index = extra.iter().position(|e| e == name).ok_or_else(|| {
                            Error::encode(name.as_str(), "comparison column missing")
                        })?;
                        query.bind(&extra_values[index])
                    }
                };
            }

            // On **this** connection, never `self.pool`.
            //
            // `insert_rows` is handed a connection that is already checked out —
            // and on the reporting path it is a connection inside an open
            // transaction. Reaching back to the pool for a second one from here
            // is a pool-exhaustion deadlock rather than a slow path: with a pool
            // of `n`, `n` concurrent writers each hold one connection and each
            // wait for an `n+1`th that can only free up when one of them
            // finishes. Nothing times out, and the symptom is a write path that
            // stops entirely under exactly the concurrency it was built for.
            //
            // It is also the only spelling that is *correct*. The check has to
            // see the same snapshot as the insert it is checking, and a separate
            // connection sees neither the transaction's own rows nor a
            // consistent view of a concurrent writer's.
            let (restated_field, relocated, rescoped) =
                query.fetch_one(&mut *conn).await.map_err(pg)?;
            if rescoped > 0 {
                return Err(Error::IntegrityViolation {
                    table: table.to_string(),
                    constraint: Some("one_operator_per_reading".to_string()),
                    detail: format!(
                        "{rescoped} row(s) assert another version scope for a stored reading"
                    ),
                });
            }

            // `IntegrityViolation`, not `InvariantViolated`: both of these are a
            // *delivery* the store refused, exactly like the CHECK and exclusion
            // constraints the database itself enforces. `InvariantViolated` means
            // the tiers no longer partition the data and query results may be
            // wrong — it is the one condition on the alerting list, and a
            // malformed delivery must not raise it.
            if let Some(field) = restated_field {
                return Err(Error::IntegrityViolation {
                    table: table.to_string(),
                    constraint: Some("version_identifies_one_assertion".to_string()),
                    detail: format!(
                        "a delivery restates {field:?} at an existing version. A corrected assertion needs a higher version"
                    ),
                });
            }
            if relocated > 0 {
                return Err(Error::IntegrityViolation {
                    table: table.to_string(),
                    constraint: Some("melo_identifies_the_reading".to_string()),
                    detail: format!(
                        "{relocated} row(s) name a different Messlokation than the row \
                         already stored for the same reading. A Marktlokation may be \
                         measured by several Messlokationen — a Mehrfamilienhaus, a house \
                         with an Einliegerwohnung — and this table does not identify a \
                         reading by its, so two meters' registers share a merge key and \
                         one of them is dropped. Declare \
                         TableConfig::identify_by_melo(true)"
                    ),
                });
            }
            debug!(table, skipped, "replayed rows already present");
        }

        Ok(inserted)
    }

    /// Stream a relation in chunks, resuming by keyset.
    ///
    /// Keyset pagination rather than one long-lived cursor. A cursor would hold
    /// a connection — and a transaction snapshot — open for the whole scan,
    /// which at metering volume means minutes of blocked vacuum on the hot
    /// table. Paging by the sort key keeps each round trip short and memory
    /// bounded by `scan_chunk_rows` rather than by the range.
    ///
    /// The cursor tuple comes from [`ScanSpec::cursor_columns`], which is unique
    /// per row. That is not a detail: a cursor resumes at *strictly greater
    /// than* the last row of a chunk, so a non-unique cursor drops every
    /// remaining row that ties with it — silently, and only once a table is
    /// large enough for a chunk boundary to land inside a tie.
    ///
    /// # What paging costs, and where it does not
    ///
    /// Each chunk is its own statement on its own connection, so a scan of the
    /// hot window is **not a single snapshot**: a row inserted while it runs is
    /// returned if it sorts after the cursor and missed if it sorts before.
    ///
    /// That is the deliberate trade against a held cursor, and it is bounded by
    /// what the hot tier is for. Writes are appends at the *frontier* — the
    /// current interval, sorting last — while the reads that must reconcile are
    /// over closed periods, where nothing is arriving. The rows that can move
    /// under a scan are the ones a settlement is not summing.
    ///
    /// Where a scan must see one instant, the answer is not a longer
    /// transaction: it is [`ReadMode::AsKnownAt`], which pins `recorded_at` on
    /// every row in both tiers, or a pinned snapshot for the cold half. Those
    /// reproduce; a repeatable-read transaction over PostgreSQL would only make
    /// the hot half self-consistent for the length of one query, at the cost of
    /// minutes of blocked vacuum on the busiest table in the schema.
    ///
    /// [`ReadMode::AsKnownAt`]: crate::planner::ReadMode::AsKnownAt
    fn chunked_scan(&self, relation: &str, range: TimeRange, spec: &ScanSpec) -> BatchStream {
        let pool = self.pool.clone();
        let relation = relation.to_string();
        let value_scale = spec.value_scale();
        let chunk = spec.chunk_rows().unwrap_or(self.scan_chunk_rows);
        let extra: Vec<String> = spec.extra().to_vec();
        let extra_select = extra.iter().map(|c| format!(", {c:?}")).collect::<String>();

        let cursor_columns = spec.cursor_columns();
        let order_by = cursor_columns
            .iter()
            .map(|c| format!("{c:?}"))
            .collect::<Vec<_>>()
            .join(", ");
        // Positions in the projected row that each cursor column is read from,
        // so resuming does not depend on the cursor columns also being selected
        // in cursor order.
        let cursor_positions: Vec<usize> = cursor_columns
            .iter()
            .map(|c| projection_index(c, &extra))
            .collect::<Result<Vec<_>>>()
            .unwrap_or_default();

        Box::pin(async_stream::try_stream! {
            // Guarded here rather than at the call sites: an empty position list
            // means a cursor column was not projected, and paging on a cursor we
            // cannot read would loop forever on the first chunk.
            if cursor_positions.len() != cursor_columns.len() {
                Err(Error::config(format!(
                    "cursor columns {cursor_columns:?} are not all projected by the scan"
                )))?;
            }

            let mut cursor: Option<Vec<CursorValue>> = None;

            loop {
                let mut sql =
                    format!(
                        r#"SELECT {}{extra_select} FROM "{relation}" WHERE true"#,
                        scan_columns()
                    );
                let mut n = 0;
                if range.start().is_some() {
                    n += 1;
                    sql.push_str(&format!(r#" AND "from" >= ${n}"#));
                }
                if range.end().is_some() {
                    n += 1;
                    sql.push_str(&format!(r#" AND "from" < ${n}"#));
                }
                if cursor.is_some() {
                    let placeholders = (0..cursor_columns.len())
                        .map(|i| format!("${}", n + 1 + i))
                        .collect::<Vec<_>>()
                        .join(", ");
                    sql.push_str(&format!(r#" AND ({order_by}) > ({placeholders})"#));
                }
                sql.push_str(&format!(r#" ORDER BY {order_by} LIMIT {chunk}"#));

                let identifiers = std::iter::once(relation.as_str())
                    .chain(cursor_columns.iter().map(String::as_str))
                    .chain(extra.iter().map(String::as_str));
                let mut query = sqlx::query(checked(sql, identifiers)?);
                if let Some(start) = range.start() {
                    query = query.bind(PgTimestamp(start));
                }
                if let Some(end) = range.end() {
                    query = query.bind(PgTimestamp(end));
                }
                if let Some(values) = &cursor {
                    for value in values {
                        query = match value {
                            CursorValue::Text(v) => query.bind(v.clone()),
                            CursorValue::Timestamp(v) => query.bind(PgTimestamp(*v)),
                            CursorValue::Numeric(v) => query.bind(*v),
                        };
                    }
                }

                let rows = query
                    .fetch_all(&pool)
                    .await
                    .map_err(|e| scan_err(&relation, e))?;
                if rows.is_empty() {
                    break;
                }

                // Remember where to resume before the rows are consumed.
                let last = rows.last().expect("non-empty");
                cursor = Some(
                    cursor_positions
                        .iter()
                        .map(|i| CursorValue::read(last, *i))
                        .collect::<Result<Vec<_>>>()?,
                );
                let exhausted = rows.len() < chunk;

                for batch in rows_to_batches(rows, &extra, value_scale)? {
                    yield batch;
                }
                if exhausted {
                    break;
                }
            }
        })
    }

    /// Create one partition if it is missing, returning whether it was created.
    ///
    /// Built standalone and **attached**, never `CREATE TABLE … PARTITION OF`:
    /// that takes `ACCESS EXCLUSIVE` on the parent, and this runs on the write
    /// path, so it would let ordinary ingest stall ordinary ingest. `ATTACH`
    /// takes `SHARE UPDATE EXCLUSIVE`, which conflicts with no read and no
    /// write. The bound `CHECK` is what lets it skip the validation scan, and is
    /// dropped once attached so no row is checked against it twice. Integrity
    /// constraints go on before the attach, while the relation is still invisible
    /// to every other session.
    ///
    /// # Why this is serialised
    ///
    /// Every writer ensures the partitions for the range it is about to write, so
    /// the **first batch of a new day has every ingest worker creating the same
    /// partition at the same moment** — the ordinary topology, not an
    /// unusual one. Check-then-create loses that race: the losers get `relation
    /// "readings_2026_08_20_0000" already exists`, and even suppressed they would
    /// go on to `ADD CONSTRAINT` a constraint that now exists.
    ///
    /// A transaction-scoped advisory lock keyed to the partition makes creation
    /// atomic against other processes, and the **re-check inside it** makes the
    /// loser a no-op rather than a duplicate. Transaction-scoped, so a creator
    /// that dies cannot wedge the write frontier for everyone else. An existing
    /// partition costs one catalogue lookup and never reaches the lock.
    async fn create_partition(
        &self,
        table: &str,
        id: &PartitionId,
        step: SignedDuration,
    ) -> Result<bool> {
        let name = id.relation_name();
        if self.relation_exists(&name).await? {
            return Ok(false);
        }

        let mut tx = self.begin_ddl().await?;
        let created = self.create_partition_in(&mut tx, table, id, step).await?;
        tx.commit().await.map_err(pg)?;
        Ok(created)
    }

    /// Create an absent partition using the caller's transaction.
    async fn create_partition_in(
        &self,
        conn: &mut sqlx::PgConnection,
        table: &str,
        id: &PartitionId,
        step: SignedDuration,
    ) -> Result<bool> {
        let name = id.relation_name();
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(lock_key("partition", &name))
            .execute(&mut *conn)
            .await
            .map_err(|e| pg_ddl(&name, "lock partition creation", self.ddl_lock_timeout, e))?;

        // Whoever held the lock before us may have created it. Without this the
        // lock would only reorder the collision, not remove it.
        if relation_exists_in(conn, &name).await? {
            return Ok(false);
        }

        // Hold the shared row lock through ATTACH. A reservation either sees
        // this partition on its fresh catalogue read or excludes this creator.
        let closed = sqlx::query_scalar::<_, Option<PgTimestamp>>(
            r#"SELECT closed_below FROM meterstore_creation WHERE "table"=$1 FOR SHARE"#,
        )
        .bind(table)
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| pg_ddl(table, "check partition admission", self.ddl_lock_timeout, e))?;
        if let Some(PgTimestamp(bound)) = closed
            && id.start() < bound
        {
            return Err(Error::boundary_moved(
                table,
                "write",
                format!("partition creation is closed below {bound}: archival has passed it"),
            ));
        }

        let end = id.start() + step;
        let (lower, upper) = (pg_timestamp(id.start())?, pg_timestamp(end)?);
        let timeout = self.ddl_lock_timeout;
        let ddl = |op: &'static str, sql: String| (op, sql);

        // `INCLUDING CONSTRAINTS`, so the child carries the parent's `CHECK`
        // constraints already and the attach merges them instead of adding and
        // validating them. Deliberately **not** `INCLUDING INDEXES`: the parent's
        // primary key and its `(malo_id, from)` index are partitioned indexes,
        // and the attach creates the child's half of each — a copy made here
        // would be a second, unattached index doing the same work.
        for (operation, sql) in [
            ddl(
                "create partition",
                format!(
                    r#"CREATE TABLE "{name}" (
                           LIKE "{table}" INCLUDING DEFAULTS INCLUDING CONSTRAINTS
                                          INCLUDING STORAGE INCLUDING COMMENTS
                       )"#
                ),
            ),
            ddl(
                "constrain partition",
                format!(
                    r#"ALTER TABLE "{name}" ADD CONSTRAINT "{name}_bound"
                           CHECK ("from" >= '{lower}' AND "from" < '{upper}')"#
                ),
            ),
        ] {
            sqlx::query(checked(sql, [name.as_str(), table])?)
                .execute(&mut *conn)
                .await
                .map_err(|e| pg_ddl(&name, operation, timeout, e))?;
        }

        if self.integrity_constraints {
            // Before the attach, while the relation is still invisible to every
            // other session — and in the same transaction either way, or the
            // constraint would be added to a partition nobody else can see.
            add_integrity_constraints(conn, table, &name, timeout).await?;
        }

        sqlx::query(checked(
            format!(
                r#"ALTER TABLE "{table}" ATTACH PARTITION "{name}"
                   FOR VALUES FROM ('{lower}') TO ('{upper}')"#
            ),
            [table, name.as_str()],
        )?)
        .execute(&mut *conn)
        .await
        .map_err(|e| pg_ddl(table, "attach partition", timeout, e))?;

        // Now redundant with the partition constraint the attach installed, and
        // no longer free: left in place it is a second predicate evaluated on
        // every one of the ~9.6 M rows a day at metering volume puts here.
        sqlx::query(checked(
            format!(r#"ALTER TABLE "{name}" DROP CONSTRAINT "{name}_bound""#),
            [name.as_str()],
        )?)
        .execute(&mut *conn)
        .await
        .map_err(|e| pg_ddl(&name, "drop bound constraint", timeout, e))?;

        debug!(table, partition = %name, "created hot partition");
        Ok(true)
    }

    /// Add every **nullable** deployment column the table lacks, to the parent
    /// and to every detached partition.
    ///
    /// `CREATE TABLE IF NOT EXISTS` leaves an existing table as it was, so a
    /// column declared later reaches PostgreSQL only here. Attached partitions
    /// inherit it from the parent; a detached one is a table of its own, and the
    /// archival scan that reads it names the column. A required column is left
    /// alone — no existing row could satisfy it, and the gate quarantines it.
    async fn add_declared_columns(
        &self,
        conn: &mut sqlx::PgConnection,
        table: &str,
        extra: &[crate::arrow::datatypes::Field],
    ) -> Result<()> {
        let nullable: Vec<_> = extra.iter().filter(|f| f.is_nullable()).collect();
        if nullable.is_empty() {
            return Ok(());
        }
        let mut relations = vec![table.to_string()];
        for partition in partitions_of(&mut *conn, table, Attachment::Detached).await? {
            relations.push(partition.relation_name());
        }
        for relation in &relations {
            for f in &nullable {
                // Looked up first: `ADD COLUMN IF NOT EXISTS` locks out every
                // reader before it finds the column there, on every start.
                if has_column(&mut *conn, relation, f.name()).await? {
                    continue;
                }
                sqlx::query(checked(
                    format!(r#"ALTER TABLE "{relation}" ADD COLUMN {}"#, column_ddl(f)?),
                    [relation.as_str(), f.name().as_str()],
                )?)
                .execute(&mut *conn)
                .await
                .map_err(|e| pg_ddl(relation, "add column", self.ddl_lock_timeout, e))?;
            }
        }
        Ok(())
    }

    /// Make the value checks of an existing table those the store declares, on
    /// the parent and on every detached partition.
    ///
    /// The write path validates a value against the declaration, so a table
    /// still holding an earlier vocabulary refuses deliveries the store accepts.
    ///
    /// **`NOT VALID`**: PostgreSQL enforces the rule on every row written from
    /// here on and reads none already stored. Validating would scan the hot
    /// window under `ACCESS EXCLUSIVE`, and a code withdrawn from a vocabulary
    /// would fail on rows that were right when they were written. A partition
    /// created later carries the check validated.
    ///
    /// **Compared as PostgreSQL renders them.** It rewrites `IN` lists and casts
    /// literals, so declared and stored text never match as written. The
    /// declared checks are installed on an empty table and read back the same
    /// way. That table lives and dies inside this transaction; a temporary one
    /// would make `TEMP` a privilege every start needs. A relation that already
    /// matches is not locked, because this runs on every start.
    ///
    /// Detached partitions take the change too: one that differs from the parent
    /// could not be attached again.
    async fn reconcile_checks(
        &self,
        conn: &mut sqlx::PgConnection,
        table: &str,
        extra: &[crate::arrow::datatypes::Field],
        mut checks: Vec<DeclaredCheck>,
    ) -> Result<()> {
        // A required column declared later is not in the table, and the
        // quarantine is what reports it.
        for f in extra {
            if !has_column(&mut *conn, table, f.name()).await? {
                checks.retain(|c| c.column != *f.name());
            }
        }

        const DECLARED: &str = "meterstore_declared_checks";
        let ddl = format!(
            r#"CREATE TABLE {DECLARED} (LIKE "{table}", {})"#,
            checks
                .iter()
                .map(DeclaredCheck::ddl)
                .collect::<Vec<_>>()
                .join(", ")
        );
        let identifiers = std::iter::once(table).chain(checks.iter().map(|c| c.name.as_str()));
        sqlx::query(checked(ddl, identifiers)?)
            .execute(&mut *conn)
            .await
            .map_err(|e| pg_ddl(table, "compare checks", self.ddl_lock_timeout, e))?;
        let declared = stored_checks(&mut *conn, DECLARED).await?;
        sqlx::query(checked(format!("DROP TABLE {DECLARED}"), [DECLARED])?)
            .execute(&mut *conn)
            .await
            .map_err(pg)?;
        // The names a declared column's check would have, had it one.
        let withdrawn: Vec<String> = extra
            .iter()
            .flat_map(|f| [known_check(f.name()), shape_check(f.name())])
            .filter(|name| !declared.contains_key(name))
            .collect();

        let mut relations = vec![table.to_string()];
        for partition in partitions_of(&mut *conn, table, Attachment::Detached).await? {
            relations.push(partition.relation_name());
        }
        for relation in &relations {
            let stored = stored_checks(&mut *conn, relation).await?;
            let outdated: Vec<&DeclaredCheck> = checks
                .iter()
                .filter(|c| stored.get(&c.name) != declared.get(&c.name))
                .collect();
            let changed: Vec<&str> = outdated
                .iter()
                .map(|c| c.name.as_str())
                .chain(
                    withdrawn
                        .iter()
                        .map(String::as_str)
                        .filter(|name| stored.contains_key(*name)),
                )
                .collect();
            if changed.is_empty() {
                continue;
            }
            // Dropped and added in one statement, so no writer meets the table
            // without the check.
            let edits: Vec<String> = changed
                .iter()
                .filter(|name| stored.contains_key(**name))
                .map(|name| format!(r#"DROP CONSTRAINT "{name}""#))
                .chain(
                    outdated
                        .iter()
                        .map(|c| format!("ADD {} NOT VALID", c.ddl())),
                )
                .collect();
            let ddl = format!(r#"ALTER TABLE "{relation}" {}"#, edits.join(", "));
            let identifiers = std::iter::once(relation.as_str()).chain(changed.iter().copied());
            sqlx::query(checked(ddl, identifiers)?)
                .execute(&mut *conn)
                .await
                .map_err(|e| pg_ddl(relation, "replace checks", self.ddl_lock_timeout, e))?;
            info!(relation, checks = ?changed, "value checks brought to the declaration");
        }
        Ok(())
    }

    /// Begin a transaction with this store's `lock_timeout` applied.
    ///
    /// `SET LOCAL`, so the setting dies with the transaction. A bare `SET` would
    /// ride the pooled connection into whatever borrows it next, and a query
    /// path silently inheriting a three-second lock timeout is a different bug
    /// from the one this fixes.
    async fn begin_ddl(&self) -> Result<sqlx::Transaction<'_, sqlx::Postgres>> {
        let mut tx = self.pool.begin().await.map_err(pg)?;
        self.set_lock_timeout(&mut tx).await?;
        Ok(tx)
    }

    /// `SET LOCAL lock_timeout` to this store's, in the open transaction.
    async fn set_lock_timeout(&self, conn: &mut sqlx::PgConnection) -> Result<()> {
        if let Some(ms) = self.lock_timeout_ms() {
            // Interpolated rather than bound: `SET` takes no parameters, and the
            // value is an integer this crate computed from its own configuration.
            sqlx::query(checked(format!("SET LOCAL lock_timeout = {ms}"), [""; 0])?)
                .execute(&mut *conn)
                .await
                .map_err(pg)?;
        }
        Ok(())
    }

    /// The lock timeout this store sets, or `None` when it leaves the
    /// deployment's own in force.
    fn lock_timeout_ms(&self) -> Option<u64> {
        (self.ddl_lock_timeout > SignedDuration::ZERO)
            .then(|| self.ddl_lock_timeout.as_millis().max(1) as u64)
    }

    /// Open the guarded single-tier write on the writer's own connection.
    ///
    /// **The guard is the parent's own table lock.** Detaching a partition needs
    /// `ACCESS EXCLUSIVE` on it, and archival detaches a window before it
    /// publishes one. So under the `ROW EXCLUSIVE` lock any insert takes, held to
    /// the commit, a window seen attached is still the hot tier's when the write
    /// commits. PostgreSQL queues the two fairly: steady writers cannot starve
    /// the detach, and the detach holds up only writes that arrive while it waits.
    ///
    /// Taken before the first query, because a serializable snapshot is fixed by
    /// that query: one fixed before the lock would show a window that a detach
    /// has since taken.
    ///
    /// A window without a partition gets one first, each in a transaction of its
    /// own that commits before the write opens. Inside the write it would hold
    /// the creation lock until the write commits, its application statements
    /// included, and every other writer into that window would queue behind it.
    /// Two windows in one transaction could deadlock: attaching the first holds
    /// a lock on the parent that whoever is creating the second needs. The same
    /// connection throughout, because a writer holding one checkout while waiting
    /// for a second strands the pool.
    ///
    /// The watermark is read before anything is created, so a row archival has
    /// published past is refused rather than given a partition.
    async fn begin_single_tier<'c>(
        &self,
        conn: &'c mut sqlx::PgConnection,
        table: &str,
        step: SignedDuration,
        cold: &dyn ColdStore,
        starts: &[Timestamp],
    ) -> Result<sqlx::Transaction<'c, sqlx::Postgres>> {
        use sqlx::Connection as _;

        let first = *starts.iter().min().expect("nonempty batch");
        let watermark = cold.watermark(table).await?;
        if first < watermark.get() {
            return Err(Error::boundary_moved(
                table,
                "write",
                format!("single-tier append starts at {first}, below {watermark}"),
            ));
        }

        let windows: Vec<PartitionId> = crate::watermark::windows_of(starts.iter().copied(), step)?
            .into_iter()
            .map(|start| PartitionId::new(table, start))
            .collect();
        for id in &windows {
            if relation_exists_in(conn, &id.relation_name()).await? {
                continue;
            }
            let mut ddl = conn.begin().await.map_err(pg)?;
            self.set_lock_timeout(&mut ddl).await?;
            self.create_partition_in(&mut ddl, table, id, step).await?;
            ddl.commit().await.map_err(pg)?;
        }

        let mut tx = conn.begin().await.map_err(pg)?;
        self.set_lock_timeout(&mut tx).await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
            .execute(&mut *tx)
            .await
            .map_err(pg)?;
        sqlx::query(checked(
            format!(r#"LOCK TABLE ONLY "{table}" IN ROW EXCLUSIVE MODE"#),
            [table],
        )?)
        .execute(&mut *tx)
        .await
        .map_err(|e| pg_ddl(table, "write", self.ddl_lock_timeout, e))?;

        let names: Vec<String> = windows.iter().map(PartitionId::relation_name).collect();
        let attached: i64 = sqlx::query_scalar(
            r#"SELECT count(*) FROM pg_inherits i
                 JOIN pg_class c ON c.oid = i.inhrelid
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = current_schema() AND c.relname = ANY($1)"#,
        )
        .bind(&names)
        .fetch_one(&mut *tx)
        .await
        .map_err(pg)?;
        if attached != names.len() as i64 {
            return Err(Error::boundary_moved(
                table,
                "write",
                "archival has taken a window this write reaches",
            ));
        }
        Ok(tx)
    }

    /// Whether a relation exists.
    async fn relation_exists(&self, name: &str) -> Result<bool> {
        let row = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_class c
               JOIN pg_namespace n ON n.oid = c.relnamespace
              WHERE c.relname = $1 AND n.nspname = current_schema())",
        )
        .bind(name)
        .fetch_one(&self.pool)
        .await
        .map_err(pg)?;
        Ok(row)
    }
}

/// How often a hot write runs before a serialization failure or deadlock
/// reaches the caller as [`ConcurrentWrite`](Error::ConcurrentWrite).
///
/// Writers into one table abort each other in bursts, so the retry is jittered
/// ([`full_jitter`](crate::backoff::full_jitter)) to separate them, and bounded,
/// because past a few attempts the contention is not transient.
const WRITE_ATTEMPTS: u32 = 5;

/// How long a start waits for another process that is creating the tables.
const PEER_CREATION_WAIT: SignedDuration = SignedDuration::from_secs(60);

/// The first [`WRITE_ATTEMPTS`] backoff ceiling, doubled per attempt.
const WRITE_BACKOFF_MS: u64 = 10;

/// How long a late correction waits for another one to finish.
///
/// Doubling from 25 ms and capping the step at 800 ms, so the total is
/// [`COLD_APPEND_LEASE_BUDGET_MS`] — about fourteen seconds.
///
/// The budget is sized for the operation rather than for the common case. The
/// Iceberg commit is a compare-and-swap that *retries* under contention, and the
/// Parquet write before it is sized by the delivery: a redelivered month for one
/// measuring point is not small. A bulk correction run is both the largest write
/// and the one time late corrections are not rare, so it is the case that has to
/// fit. Past the budget the holder is stuck rather than busy, and the caller gets
/// a retryable [`LockTimeout`](crate::Error::LockTimeout) having changed nothing.
const COLD_APPEND_LEASE_ATTEMPTS: u32 = 22;

/// The total [`COLD_APPEND_LEASE_ATTEMPTS`] wait, in milliseconds.
///
/// Computed from the schedule rather than written beside it, so the two cannot
/// drift — the number reaches an operator in the error message.
const COLD_APPEND_LEASE_BUDGET_MS: u64 = {
    let mut total = 0;
    let mut attempt = 0;
    while attempt < COLD_APPEND_LEASE_ATTEMPTS {
        let step = if attempt < 5 { attempt } else { 5 };
        total += 25u64 << step;
        attempt += 1;
    }
    total
};

/// An advisory-lock key in MeterStore's own namespace.
///
/// PostgreSQL advisory locks are keyed by a 64-bit integer in a namespace shared
/// by everything connected to the database, so the key has to be derived from
/// something specific: a bare hash of a name would collide with any other
/// application that also hashes a string. `purpose` separates MeterStore's own
/// uses from each other — an archiver's lease must not block a partition
/// creation that happens to hash the same.
///
/// FNV-1a, written out rather than taken from `DefaultHasher`: the standard
/// hasher's output is explicitly not stable across releases, and a lock key that
/// changed with the toolchain would let two processes on different builds both
/// believe they hold the same lock.
fn lock_key(purpose: &str, name: &str) -> i64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in b"meterstore."
        .iter()
        .chain(purpose.as_bytes())
        .chain(b":")
        .chain(name.as_bytes())
    {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash as i64
}

/// Whether a relation exists, on a caller-supplied connection.
///
/// Separate from [`PostgresHot::relation_exists`] because the check that matters
/// for partition creation has to run **inside** the locking transaction.
async fn relation_exists_in(conn: &mut sqlx::PgConnection, name: &str) -> Result<bool> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_class c
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE c.relname = $1 AND n.nspname = current_schema())",
    )
    .bind(name)
    .fetch_one(&mut *conn)
    .await
    .map_err(pg)
}

/// Whether a relation has a column of this name.
async fn has_column(conn: &mut sqlx::PgConnection, relation: &str, column: &str) -> Result<bool> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute a
           JOIN pg_class c ON c.oid = a.attrelid
           JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE c.relname = $1 AND n.nspname = current_schema()
            AND a.attname = $2 AND a.attnum > 0 AND NOT a.attisdropped)",
    )
    .bind(relation)
    .bind(column)
    .fetch_one(&mut *conn)
    .await
    .map_err(pg)
}

/// A cold correction's statements, run and held open across its Iceberg
/// commit. Dropped uncommitted, `sqlx` rolls the transaction back.
struct PgStagedStatements {
    tx: sqlx::Transaction<'static, sqlx::Postgres>,
}

#[async_trait]
impl crate::tiering::store::StagedStatements for PgStagedStatements {
    async fn commit(self: Box<Self>) -> Result<()> {
        self.tx.commit().await.map_err(pg)
    }
}

/// An intent's statements, as the write recorded them.
fn intent_statements(
    intent: &crate::tiering::store::ColdIntent,
) -> Result<Vec<crate::ApplicationStatement>> {
    let json: serde_json::Value = serde_json::from_str(&intent.statements)
        .map_err(|e| Error::decode("statements", e.to_string()))?;
    json.as_array()
        .ok_or_else(|| Error::decode("statements", "an intent's statements are not a list"))?
        .iter()
        .map(crate::ApplicationStatement::from_json)
        .collect()
}

/// A held PostgreSQL advisory lock over one table's archiver.
///
/// Owns its own connection for the whole lease, because an advisory lock is
/// *session*-scoped: taken on a pooled connection and then returned to the pool,
/// it would be released the moment another caller checked the connection out, or
/// held indefinitely by whoever got it next.
struct PgTableLease {
    connection: sqlx::pool::PoolConnection<sqlx::Postgres>,
    key: i64,
    table: String,
    /// Which claim this is — `archive` or `cold-append`. Only for the log line;
    /// the key already separates them.
    purpose: &'static str,
}

impl std::fmt::Debug for PgTableLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgTableLease")
            .field("table", &self.table)
            .field("purpose", &self.purpose)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl crate::tiering::store::TableLease for PgTableLease {
    fn enforced(&self) -> bool {
        true
    }

    async fn release(mut self: Box<Self>) -> Result<()> {
        // The boolean matters. `pg_advisory_unlock` returns `false` when this
        // session does not in fact hold the lock, which means either a double
        // release or — the case worth knowing about — a lock that was taken
        // re-entrantly on a pooled connection that had leaked an earlier one.
        // Discarding it made a release that did nothing indistinguishable from
        // one that worked.
        let released: bool = sqlx::query_scalar("SELECT pg_advisory_unlock($1)")
            .bind(self.key)
            .fetch_one(&mut *self.connection)
            .await
            .map_err(pg)?;
        if released {
            debug!(table = %self.table, purpose = self.purpose, "lease released");
        } else {
            warn!(
                table = %self.table,
                purpose = self.purpose,
                "advisory unlock reported the lock was not held by this session; \
                 a lease was leaked earlier and this connection may still hold one"
            );
        }
        Ok(())
    }
}

/// A `version` column value as the domain type.
fn decimal_to_version(value: Decimal) -> Result<crate::version::Version> {
    // Via the decimal's own text form rather than `to_u128`: the column is
    // `NUMERIC(20,0)`, past `u64::MAX`, so a hop through a narrower integer
    // would be lossy.
    let digits = value.trunc().to_string();
    crate::version::Version::new(
        digits
            .parse::<u128>()
            .map_err(|e| Error::decode(col::VERSION, format!("{digits}: {e}")))?,
    )
}

/// One text cell of a merge-key column, refusing a null.
///
/// `StringArray::value` returns an empty slice for a null rather than failing,
/// so a merge-key column read without this check would silently name every row
/// with no value the *same* reading. That matters for `melo_id`, the one
/// nullable column a table may put in its key.
fn key_column<'a>(batch: &'a RecordBatch, name: &str, row: usize) -> Result<&'a str> {
    let column = batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| Error::encode(name, "expected a string column"))?;
    if column.is_null(row) {
        return Err(Error::encode(
            name,
            "is part of this table's merge key and must not be null: a null cannot \
             identify a reading, and in SQL it does not compare equal to itself",
        ));
    }
    Ok(column.value(row))
}

/// Record only accepted deliveries. A divergence check may roll back an insert.
fn record_committed_rows(table: &str, inserted: u64, delivered: usize) {
    let metrics = crate::observe::metrics();
    let attrs = crate::observe::table(table);
    metrics.rows_written.add(inserted, &attrs);
    metrics
        .rows_deduplicated
        .add((delivered as u64).saturating_sub(inserted), &attrs);
}

/// The POSIX regular expression for a declared value check's *shape*.
///
/// The patterns are [`ValueCheck::shape_pattern`](crate::config::ValueCheck::shape_pattern)'s,
/// so the DDL and the scheme cannot drift apart.
///
/// An unknown code renders a pattern nothing matches. A column declared as
/// checked must not become an unconstrained one because this build did not
/// recognise the declaration; the write path refuses it too, so the two agree.
fn value_check_pattern(kind: &str) -> &'static str {
    crate::config::ValueCheck::from_code(kind)
        .map_or("$^", crate::config::ValueCheck::shape_pattern)
}

/// Hand a built statement to `sqlx`, having checked every identifier in it.
///
/// An identifier cannot be bound, so a table, partition or column name reaches
/// the statement as text, and a name carrying a `"` would close its quotes and
/// continue as SQL. The names are checked here, where they meet the statement,
/// rather than only where a table is declared: [`HotStore`] and
/// [`PartitionId`] are public and take any string. Each caller names the
/// identifiers its statement interpolates; everything else in the text is
/// `$n` placeholders, crate constants, numbers this crate computed, and
/// timestamps from [`pg_timestamp`].
///
/// Library code reaches `AssertSqlSafe` here and in
/// [`ErasureCascade`](crate::ErasureCascade), whose statement is the
/// deployment's own, and nowhere else (`only_checked_statements_reach_sqlx`),
/// so a built statement that skipped the check does not compile.
pub(crate) fn checked<I, S>(sql: String, identifiers: I) -> Result<sqlx::AssertSqlSafe<String>>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    for id in identifiers {
        let id = id.as_ref();
        if !crate::config::is_plain_identifier(id) {
            return Err(Error::config(format!(
                "{id:?} is not a plain identifier — a letter or underscore followed \
                 by letters, digits or underscores — and is written into SQL, where \
                 an identifier cannot be bound"
            )));
        }
    }
    Ok(sqlx::AssertSqlSafe(sql))
}

/// Render a vocabulary as a SQL `IN` list, each code quoted as a literal: a
/// deployment's own codes may hold any character but a comma.
fn sql_code_list(codes: &[&str]) -> String {
    codes
        .iter()
        .map(|c| format!("'{}'", c.replace('\'', "''")))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The PostgreSQL type for a deployment-declared column.
///
/// Deliberately narrow: a type with no Iceberg equivalent must fail at table
/// creation, not once rows are already flowing.
fn pg_type(ty: &crate::arrow::datatypes::DataType) -> Result<&'static str> {
    use crate::arrow::datatypes::DataType;
    Ok(match ty {
        DataType::Utf8 | DataType::LargeUtf8 => "TEXT",
        DataType::Boolean => "BOOLEAN",
        DataType::Int16 => "SMALLINT",
        DataType::Int32 => "INTEGER",
        DataType::Int64 => "BIGINT",
        DataType::Float64 => "DOUBLE PRECISION",
        DataType::Date32 => "DATE",
        DataType::Timestamp(_, _) => "TIMESTAMPTZ",
        other => {
            return Err(Error::config(format!(
                "no PostgreSQL mapping for extra column type {other:?}"
            )));
        }
    })
}

/// One component of a keyset cursor, in the type PostgreSQL binds it as.
///
/// The cursor spans three types — text for identifiers, `timestamptz` for the
/// interval start, `numeric` for the version — and a row comparison needs each
/// bound as itself. Binding everything as text would compare `10` below `9`.
#[derive(Debug, Clone)]
enum CursorValue {
    Text(String),
    Timestamp(Timestamp),
    Numeric(Decimal),
}

impl CursorValue {
    /// Read the value at a projected position, choosing the type by column.
    ///
    /// Positions are fixed by [`scan_columns`] for the core columns; anything
    /// beyond them is a deployment column, which configuration restricts to text.
    ///
    /// The type is taken from the storage schema rather than from a literal
    /// position: a hardcoded index goes silently wrong the moment a column is
    /// inserted ahead of `from`, and surfaces as a `sqlx` decode error naming a
    /// column number rather than a column.
    fn read(row: &sqlx::postgres::PgRow, index: usize) -> Result<Self> {
        use crate::arrow::datatypes::DataType;

        let core = schema::storage_schema(&[]);
        let kind = core.fields().get(index).map(|f| f.data_type().clone());

        Ok(match kind {
            Some(DataType::Timestamp(_, _)) => {
                Self::Timestamp(row.try_get::<PgTimestamp, _>(index).map_err(pg)?.0)
            }
            Some(DataType::Decimal128(_, _)) => {
                Self::Numeric(row.try_get::<Decimal, _>(index).map_err(pg)?)
            }
            // Core text columns, and every deployment column: configuration
            // restricts those to `Utf8`, so past the core they are text.
            _ => Self::Text(row.try_get::<String, _>(index).map_err(pg)?),
        })
    }
}

/// Where a column sits in the projection `scan_columns()` plus `extra` produces.
fn projection_index(column: &str, extra: &[String]) -> Result<usize> {
    if let Ok(index) = crate::encode::schema::storage_schema(&[]).index_of(column) {
        return Ok(index);
    }
    extra
        .iter()
        .position(|c| c == column)
        .map(|i| core_column_count() + i)
        .ok_or_else(|| Error::config(format!("column {column:?} is not projected by the scan")))
}

/// Core columns in the storage schema, and therefore in every projection.
///
/// Derived rather than written down: as a literal it is a second copy of the
/// schema's length, and adding a core column leaves it silently one short —
/// which surfaces as a `sqlx` decode error naming a column *number*, several
/// layers from the edit that caused it.
fn core_column_count() -> usize {
    schema::storage_schema(&[]).fields().len()
}

/// The column list every scan selects, in storage-schema order.
///
/// Generated from the schema for the same reason as [`core_column_count`]: a
/// hand-maintained list and a schema that disagree produce an `unnest` with the
/// wrong arity, and the message names neither the column nor the file.
///
/// Every name is quoted — `from` and `to` are reserved words, and quoting the
/// rest costs nothing.
fn scan_columns() -> String {
    schema::storage_schema(&[])
        .fields()
        .iter()
        .map(|f| format!("{:?}", f.name()))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Convert Postgres rows into a single batch in the storage schema.
fn rows_to_batches(
    rows: Vec<sqlx::postgres::PgRow>,
    extra: &[String],
    value_scale: i8,
) -> Result<Vec<RecordBatch>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }

    let n = rows.len();
    let mut malo = Vec::with_capacity(n);
    let mut melo: Vec<Option<String>> = Vec::with_capacity(n);
    let mut obis = Vec::with_capacity(n);
    let mut sparte = Vec::with_capacity(n);
    let mut from = Vec::with_capacity(n);
    let mut to: Vec<Option<i64>> = Vec::with_capacity(n);
    let mut value = Vec::with_capacity(n);
    let mut unit = Vec::with_capacity(n);
    let mut quality = Vec::with_capacity(n);
    let mut resolution: Vec<Option<String>> = Vec::with_capacity(n);
    let mut source_kind = Vec::with_capacity(n);
    let mut source_detail: Vec<Option<String>> = Vec::with_capacity(n);
    let mut provenance: Vec<Option<String>> = Vec::with_capacity(n);
    let mut version = Vec::with_capacity(n);
    let mut version_scope = Vec::with_capacity(n);
    let mut recorded_at = Vec::with_capacity(n);
    let mut balancing_day = Vec::with_capacity(n);

    for row in &rows {
        malo.push(row.try_get::<String, _>(0).map_err(pg)?);
        melo.push(row.try_get::<Option<String>, _>(1).map_err(pg)?);
        obis.push(row.try_get::<String, _>(2).map_err(pg)?);
        sparte.push(row.try_get::<String, _>(3).map_err(pg)?);
        from.push(schema::micros(
            row.try_get::<PgTimestamp, _>(4).map_err(pg)?.0,
        ));
        to.push(
            row.try_get::<Option<PgTimestamp>, _>(5)
                .map_err(pg)?
                .map(|t| t.0)
                .map(schema::micros),
        );
        value.push(decimal_to_i128(
            row.try_get::<Decimal, _>(6).map_err(pg)?,
            value_scale,
            col::VALUE,
        )?);
        unit.push(row.try_get::<String, _>(7).map_err(pg)?);
        quality.push(row.try_get::<String, _>(8).map_err(pg)?);
        resolution.push(row.try_get::<Option<String>, _>(9).map_err(pg)?);
        source_kind.push(row.try_get::<String, _>(10).map_err(pg)?);
        source_detail.push(row.try_get::<Option<String>, _>(11).map_err(pg)?);
        provenance.push(row.try_get::<Option<String>, _>(12).map_err(pg)?);
        version.push(decimal_to_i128(
            row.try_get::<Decimal, _>(13).map_err(pg)?,
            VERSION_SCALE,
            col::VERSION,
        )?);
        version_scope.push(row.try_get::<String, _>(14).map_err(pg)?);
        recorded_at.push(schema::micros(
            row.try_get::<PgTimestamp, _>(15).map_err(pg)?.0,
        ));
        balancing_day.push(schema::date32(row.try_get::<PgDate, _>(16).map_err(pg)?.0));
    }

    let tz: std::sync::Arc<str> = "UTC".into();
    let columns: Vec<ArrayRef> = vec![
        std::sync::Arc::new(StringArray::from(malo)),
        std::sync::Arc::new(StringArray::from(melo)),
        std::sync::Arc::new(StringArray::from(obis)),
        std::sync::Arc::new(StringArray::from(sparte)),
        std::sync::Arc::new(TimestampMicrosecondArray::from(from).with_timezone(tz.clone())),
        std::sync::Arc::new(TimestampMicrosecondArray::from(to).with_timezone(tz.clone())),
        std::sync::Arc::new(
            Decimal128Array::from(value).with_precision_and_scale(VALUE_PRECISION, value_scale)?,
        ),
        std::sync::Arc::new(StringArray::from(unit)),
        std::sync::Arc::new(StringArray::from(quality)),
        std::sync::Arc::new(StringArray::from(resolution)),
        std::sync::Arc::new(StringArray::from(source_kind)),
        std::sync::Arc::new(StringArray::from(source_detail)),
        std::sync::Arc::new(StringArray::from(provenance)),
        std::sync::Arc::new(
            Decimal128Array::from(version)
                .with_precision_and_scale(VERSION_PRECISION, VERSION_SCALE)?,
        ),
        std::sync::Arc::new(StringArray::from(version_scope)),
        std::sync::Arc::new(TimestampMicrosecondArray::from(recorded_at).with_timezone(tz)),
        std::sync::Arc::new(crate::arrow::array::Date32Array::from(balancing_day)),
    ];

    let mut columns = columns;
    let mut fields = Vec::with_capacity(extra.len());
    for (i, name) in extra.iter().enumerate() {
        let values: Vec<Option<String>> = rows
            .iter()
            .map(|r| r.try_get::<Option<String>, _>(core_column_count() + i))
            .collect::<std::result::Result<_, _>>()
            .map_err(pg)?;
        columns.push(std::sync::Arc::new(StringArray::from(values)));
        fields.push(crate::arrow::datatypes::Field::new(
            name,
            crate::arrow::datatypes::DataType::Utf8,
            true,
        ));
    }

    Ok(vec![RecordBatch::try_new(
        schema::storage_schema_at_scale(&fields, value_scale, &[]),
        columns,
    )?])
}

/// One row of a storage-schema batch, in the types Postgres binds.
struct RowView<'a> {
    malo: &'a str,
    melo: Option<&'a str>,
    obis: &'a str,
    sparte: &'a str,
    from: Timestamp,
    /// `None` on a point table: a register reading is an instant, not a span.
    to: Option<Timestamp>,
    value: Decimal,
    unit: &'a str,
    quality: &'a str,
    resolution: Option<&'a str>,
    source_kind: &'a str,
    source_detail: Option<&'a str>,
    provenance: Option<&'a str>,
    version: Decimal,
    version_scope: &'a str,
    recorded_at: Timestamp,
    /// Derived by the encoder, never here — this only carries it across.
    balancing_day: jiff::civil::Date,
}

impl<'a> RowView<'a> {
    fn new(batch: &'a RecordBatch, row: usize) -> Result<Self> {
        use crate::arrow::array::{Array, Decimal128Array, StringArray, TimestampMicrosecondArray};

        fn text<'b>(batch: &'b RecordBatch, name: &str, row: usize) -> Result<&'b str> {
            Ok(batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| Error::encode(name, "expected a string column"))?
                .value(row))
        }
        fn text_opt<'b>(batch: &'b RecordBatch, name: &str, row: usize) -> Option<&'b str> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .filter(|a| !a.is_null(row))
                .map(|a| a.value(row))
        }
        /// A timestamp that may be absent — `to` on a point table.
        fn ts_opt(batch: &RecordBatch, name: &str, row: usize) -> Result<Option<Timestamp>> {
            let column = batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>())
                .ok_or_else(|| Error::encode(name, "expected a timestamp column"))?;
            if column.is_null(row) {
                return Ok(None);
            }
            Timestamp::from_nanosecond(i128::from(column.value(row)) * 1_000)
                .map(Some)
                .map_err(|e| Error::encode(name, e.to_string()))
        }
        fn ts(batch: &RecordBatch, name: &str, row: usize) -> Result<Timestamp> {
            let micros = batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<TimestampMicrosecondArray>())
                .ok_or_else(|| Error::encode(name, "expected a timestamp column"))?
                .value(row);
            Timestamp::from_nanosecond(i128::from(micros) * 1_000)
                .map_err(|e| Error::encode(name, e.to_string()))
        }
        fn date(batch: &RecordBatch, name: &str, row: usize) -> Result<jiff::civil::Date> {
            let days = batch
                .column_by_name(name)
                .and_then(|c| {
                    c.as_any()
                        .downcast_ref::<crate::arrow::array::Date32Array>()
                })
                .ok_or_else(|| Error::encode(name, "expected a date column"))?
                .value(row);
            schema::date_of(days)
        }
        fn dec(batch: &RecordBatch, name: &str, row: usize) -> Result<Decimal> {
            let values = batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<Decimal128Array>())
                .ok_or_else(|| Error::encode(name, "expected a decimal column"))?;
            crate::encode::decimal_at(values, row, name)
        }

        Ok(Self {
            malo: text(batch, col::MALO_ID, row)?,
            melo: text_opt(batch, col::MELO_ID, row),
            obis: text(batch, col::OBIS_CODE, row)?,
            sparte: text(batch, col::SPARTE, row)?,
            from: ts(batch, col::FROM, row)?,
            to: ts_opt(batch, col::TO, row)?,
            value: dec(batch, col::VALUE, row)?,
            unit: text(batch, col::UNIT, row)?,
            quality: text(batch, col::QUALITY, row)?,
            resolution: text_opt(batch, col::RESOLUTION, row),
            source_kind: text(batch, col::SOURCE_KIND, row)?,
            source_detail: text_opt(batch, col::SOURCE_DETAIL, row),
            provenance: text_opt(batch, col::PROVENANCE, row),
            version: dec(batch, col::VERSION, row)?,
            version_scope: text(batch, col::VERSION_SCOPE, row)?,
            recorded_at: ts(batch, col::RECORDED_AT, row)?,
            balancing_day: date(batch, col::BALANCING_DAY, row)?,
        })
    }
}

/// Release any advisory lock still held on a freshly checked-out connection.
///
/// # Why a pooled connection can be holding one at all
///
/// A lease is a session advisory lock held on a connection the lease itself
/// owns, released when the lease is. A future dropped at an await point — a task
/// abort, a `timeout` around maintenance, shutdown — skips that release, and the
/// `PoolConnection` goes back to the pool **still holding the lock**.
///
/// The damage is worse than one lost lease, because advisory locks are
/// re-entrant per session: hand that connection out again and
/// `pg_try_advisory_lock` *succeeds*, taking the count to two, and the single
/// unlock on release leaves it at one. The lock is then held forever by a
/// connection nobody is using, every later attempt on a different connection is
/// refused, and it is reported as `lease_contended` — the one outcome operators
/// are told not to alert on.
///
/// Clearing on acquire is safe precisely because a live lease *owns* its
/// connection: a lock found on one sitting in the pool is by definition leaked.
///
/// `Settings` also installs an `after_release` hook that does this on checkin,
/// which is better because it frees the lock sooner. This is the half that works
/// for the pool a deployment built itself, which is the normal case.
async fn clear_leaked_locks(connection: &mut sqlx::PgConnection) -> Result<()> {
    sqlx::query("SELECT pg_advisory_unlock_all()")
        .execute(connection)
        .await
        .map_err(pg)?;
    Ok(())
}

/// Strip a `_YYYY_MM_DD_HHMM` partition suffix, if the name carries one.
///
/// Returns `None` when it does not, so a caller can tell "this was already a
/// parent-level name" from "this was a partition".
fn without_partition_suffix(name: &str) -> Option<&str> {
    // The shape `PartitionId::relation_name` writes: four groups of digits,
    // separated by `_`, of widths 4, 2, 2 and 4. Parsed rather than matched on
    // length alone, so a table legitimately called `meter_2026_01` is untouched.
    let widths = [4usize, 2, 2, 4];
    let mut rest = name;
    for width in widths.into_iter().rev() {
        let cut = rest.len().checked_sub(width)?;
        let (head, group) = rest.split_at(cut);
        if group.len() != width || !group.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        rest = head.strip_suffix('_')?;
    }
    (!rest.is_empty()).then_some(rest)
}

/// The stable rule name for a constraint PostgreSQL reported.
///
/// # Why this is not `db.constraint()` verbatim
///
/// [`Error::IntegrityViolation`] documents `constraint` as naming *the rule*, so
/// that a caller can branch on it without parsing the message. The two
/// exclusion constraints are created **per partition** and are therefore named
/// after one — `readings_2026_07_20_0000_one_operator` — so the raw name is a
/// different string every window, and branching on it means parsing after all.
///
/// The rules the write paths check themselves already carry stable names
/// (`version_identifies_one_assertion`, `melo_identifies_the_reading`); these
/// are the exclusion constraints' half of that vocabulary, so a rule answers to
/// one identifier whichever tier or partition refused the write.
///
/// Constraints declared on the parent — the `CHECK`s — are inherited by name and
/// are already stable, so they pass through unchanged.
fn rule_name(constraint: &str) -> String {
    // The rule suffix comes off first, and only then is what remains required to
    // be a partition relation. Checking the other way round never matches: the
    // name ends in the rule, not in the window.
    const RULES: [(&str, &str); 2] = [
        ("_one_operator", "one_operator_per_reading"),
        ("_no_overlap", "spans_do_not_overlap"),
    ];
    for (suffix, rule) in RULES {
        if let Some(head) = constraint.strip_suffix(suffix)
            && without_partition_suffix(head).is_some()
        {
            return rule.to_string();
        }
    }
    constraint.to_string()
}

/// PostgreSQL's `undefined_table`.
const UNDEFINED_TABLE: &str = "42P01";

/// [`pg`], for a statement reading a partition the scan enumerated earlier.
///
/// # Why this one failure gets a name
///
/// The hot scan lists the partitions overlapping its range and then reads each by
/// name, and those are two moments. Archival reclaims an archived partition once
/// the grace has passed and no live plan holds the floor, so a plan whose hold
/// has lapsed finds a relation that was there when it was enumerated and is not
/// there when it is read.
///
/// Raw, that is `42P01` inside `Error::Storage` — a message about a missing
/// relation, which reads as a schema problem and is not one. Named, it says what
/// happened and what to change, which is the difference between an operator
/// raising `max_pin_age` and an operator looking for a dropped table.
///
/// Reaching it at all means the plan's registered floor was gone by the time the
/// read ran — expired, or lost to the one transaction-wide race the registry
/// does not close. The sibling failure, a partition reclaimed *before* the
/// enumeration, is caught by `reclaimed_below` instead: absent alone cannot say
/// it, because a window nothing was ever written to is absent the same way.
fn scan_err(relation: &str, e: sqlx::Error) -> Error {
    if let Some(db) = e.as_database_error()
        && db.code().as_deref() == Some(UNDEFINED_TABLE)
    {
        return Error::boundary_moved(
            relation,
            "scan",
            format!(
                "the partition {relation:?} was reclaimed while this query was \
                 reading it: the scan enumerated it and archival dropped it before \
                 the read reached it. A plan holds the reclamation floor for \
                 `max_pin_age`, so raise that past the longest query this \
                 deployment runs"
            ),
        );
    }
    pg(e)
}

/// Map a `sqlx` failure into our error type.
fn pg(e: sqlx::Error) -> Error {
    if let Some(undecodable) = crate::pgtime::decode_failure(&e) {
        return undecodable;
    }
    let Some(db) = e.as_database_error() else {
        return Error::Storage(e.to_string());
    };
    match db.code().as_deref() {
        Some("40001" | "40P01") => Error::ConcurrentWrite,
        // A lock not granted within a `lock_timeout` — the store's on its own
        // transactions, or the deployment's. Nothing the statement did stays,
        // which is what separates it from a `Storage` failure.
        Some(LOCK_NOT_AVAILABLE) => Error::LockTimeout {
            relation: db
                .table()
                .map(|t| without_partition_suffix(t).unwrap_or(t).to_string())
                .unwrap_or_else(|| "<unknown>".to_string()),
            operation: "statement".to_string(),
            waited_ms: None,
        },
        // A `check_violation` naming no constraint is PostgreSQL finding no
        // partition for the row: archival detached the window between the
        // write's routing and its insert. Every rule this crate declares is a
        // named constraint, so the unnamed one is exactly this race — a valid
        // delivery that succeeds against the boundary archival is about to
        // publish.
        Some("23514") if db.constraint().is_none() => Error::boundary_moved(
            db.table()
                .map(|t| without_partition_suffix(t).unwrap_or(t).to_string())
                .unwrap_or_else(|| "<unknown>".to_string()),
            "write",
            db.message(),
        ),
        // The encoder applies every declared rule before a row reaches
        // PostgreSQL, so a refusal by one of these checks is no property of the
        // delivery: the table holds an earlier declaration. Sending it back to
        // the producer would ask them to correct a valid reading.
        Some("23514") if db.constraint().is_some_and(is_declared_check) => {
            let check = db.constraint().unwrap_or_default();
            Error::config(format!(
                "{}: the store accepts this value and the table's check {check:?} is older \
                 than the store's declaration. Run `create_tables` (`meterstore create`) to \
                 bring it up to date",
                db.message()
            ))
        }
        // Class 23 — integrity constraint violation. Every one of these is a
        // delivery the store refused on purpose, and none of them succeeds on a
        // retry, so they must not read as a transient storage failure.
        Some(code) if code.starts_with("23") => Error::IntegrityViolation {
            // The parent, not the partition the row happened to route to: which
            // window a refused delivery landed in is not a property of the rule
            // it broke, and a caller matching on the table name wants the one it
            // asked to write.
            table: db
                .table()
                .map(|t| without_partition_suffix(t).unwrap_or(t).to_string())
                .unwrap_or_else(|| "<unknown>".to_string()),
            constraint: db.constraint().map(rule_name),
            detail: db.message().to_string(),
        },
        // `undefined_column`. Every statement here names only columns the
        // configuration declares, so one the table lacks is a declaration not
        // yet applied — retrying would loop on it forever.
        Some("42703") => Error::config(format!(
            "{}: the configuration declares a column this table does not have yet. \
             Run `create_tables` (`meterstore create`) to add it to both tiers",
            db.message()
        )),
        // `insufficient_privilege`. A grant is missing, and only an operator can
        // add it: answered as transient, a supervisor would restart forever.
        Some("42501") => Error::config(format!(
            "{}: the role this store connects as lacks a privilege it needs. \
             The getting-started guide lists the grants per operation",
            db.message()
        )),
        // Class 22, data exception: the value is wrong, and stays wrong.
        Some(code) if code.starts_with("22") => Error::encode("a stored value", db.message()),
        _ => Error::Storage(e.to_string()),
    }
}

/// PostgreSQL's `lock_not_available`, raised when `lock_timeout` expires.
const LOCK_NOT_AVAILABLE: &str = "55P03";

/// [`pg`], for a statement running under a `lock_timeout`.
///
/// The timeout is the whole point of the DDL path (see [`Error::LockTimeout`]),
/// so the one error it exists to produce is named rather than flattened into a
/// storage failure whose message a caller would have to grep.
fn pg_ddl(relation: &str, operation: &str, timeout: SignedDuration, e: sqlx::Error) -> Error {
    let timed_out = e
        .as_database_error()
        .and_then(|db| db.code().map(|c| c == LOCK_NOT_AVAILABLE))
        .unwrap_or(false);

    match timed_out {
        true => Error::LockTimeout {
            relation: relation.to_string(),
            operation: operation.to_string(),
            waited_ms: (timeout > SignedDuration::ZERO).then(|| timeout.as_millis() as u64),
        },
        false => pg(e),
    }
}

/// Which partitions a catalog lookup should return.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attachment {
    /// Attached and detached alike.
    ///
    /// What a **scan** wants, always: a detached partition still holds its rows,
    /// and the whole reason the hot tier is read partition by partition is that
    /// a relation's contents do not change when its parentage does.
    Any,
    /// Detached only — a standalone relation still carrying the naming
    /// convention but with no parent in `pg_inherits`.
    ///
    /// What a *reclamation* wants: this is the set of partitions whose window is
    /// already durable in the cold tier and whose space is waiting on the reader
    /// grace, plus anything an interrupted run left behind.
    Detached,
}

/// Partition identifiers for one table, ascending.
///
/// The `LIKE` pattern escapes `_`, which is a wildcard in SQL and appears in
/// every relation name this crate creates. Relations that merely share a prefix
/// are skipped rather than failing the lookup, because the schema belongs to the
/// deployment and may hold anything.
async fn partitions_of<'a>(
    pool: impl sqlx::Executor<'a, Database = sqlx::Postgres>,
    table: &str,
    attachment: Attachment,
) -> Result<Vec<PartitionId>> {
    let sql = format!(
        r#"SELECT c.relname
             FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relkind = 'r'
              AND n.nspname = current_schema()
              AND c.relname LIKE $1
              {}
            ORDER BY c.relname"#,
        match attachment {
            Attachment::Any => "",
            Attachment::Detached =>
                "AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid)",
        },
    );

    let rows = sqlx::query_scalar::<_, String>(checked(sql, [""; 0])?)
        .bind(format!("{}\\_%", table.replace('_', "\\_")))
        .fetch_all(pool)
        .await
        .map_err(pg)?;

    let mut found: Vec<PartitionId> = rows
        .iter()
        .filter_map(|r| PartitionId::from_relation_name(table, r).ok())
        .collect();
    // Lexical relation order is chronological for a fixed-width suffix, but the
    // ordering that matters is the one on the bound itself.
    found.sort();
    Ok(found)
}

#[async_trait]
impl HotStore for PostgresHot {
    async fn try_archive_lease(
        &self,
        table: &str,
    ) -> Result<Option<Box<dyn crate::tiering::store::TableLease>>> {
        let key = lock_key("archive", table);
        let mut connection = self.pool.acquire().await.map_err(pg)?;
        clear_leaked_locks(&mut connection).await?;

        // `try_` rather than the blocking form: a second scheduled archiver
        // should discover it has nothing to do, not queue behind a run that may
        // take minutes and then start its own against a watermark that moved.
        let acquired = sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
            .bind(key)
            .fetch_one(&mut *connection)
            .await
            .map_err(pg)?;

        if !acquired {
            debug!(table, "archive lease held elsewhere");
            return Ok(None);
        }

        debug!(table, "archive lease acquired");
        Ok(Some(Box::new(PgTableLease {
            connection,
            key,
            table: table.to_string(),
            purpose: "archive",
        })))
    }

    async fn cold_append_lease(
        &self,
        table: &str,
    ) -> Result<Box<dyn crate::tiering::store::TableLease>> {
        let key = lock_key("cold-append", table);

        // Spun rather than taken with the blocking `pg_advisory_lock`, so a
        // caller waits for a bounded time and gets an error naming the contention
        // instead of hanging on a connection that may never be released. The
        // connection goes back between attempts: waiters that kept theirs would
        // drain the pool the holder needs to finish.
        for attempt in 0..COLD_APPEND_LEASE_ATTEMPTS {
            let mut connection = self.pool.acquire().await.map_err(pg)?;
            clear_leaked_locks(&mut connection).await?;
            let acquired = sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock($1)")
                .bind(key)
                .fetch_one(&mut *connection)
                .await
                .map_err(pg)?;
            if acquired {
                return Ok(Box::new(PgTableLease {
                    connection,
                    key,
                    table: table.to_string(),
                    purpose: "cold-append",
                }));
            }
            drop(connection);
            tokio::time::sleep(std::time::Duration::from_millis(25 << attempt.min(5))).await;
        }

        // A `LockTimeout` rather than a `Storage` error, which is what this
        // actually is: nothing was changed and the caller may retry. The
        // distinction is not cosmetic — `Storage` is what an unreachable database
        // raises, so conflating them wakes whoever is paged for one with the
        // other, and ordinary contention between two late corrections is not a
        // storage fault.
        Err(Error::LockTimeout {
            relation: table.to_string(),
            operation: "cold-append claim".to_string(),
            // The schedule's own sum rather than a measured elapsed: the number
            // an operator reads should be the budget that was spent, not the
            // wall clock, which on a loaded machine includes time this writer
            // was not waiting for anything.
            waited_ms: Some(COLD_APPEND_LEASE_BUDGET_MS),
        })
    }

    async fn stage_cold_statements(
        &self,
        intent: &crate::tiering::store::ColdIntent,
    ) -> Result<Box<dyn crate::tiering::store::StagedStatements>> {
        let statements = intent_statements(intent)?;
        let outcome: serde_json::Value = serde_json::from_str(&intent.outcome)
            .map_err(|e| Error::encode("outcome", e.to_string()))?;

        // Durable first, in its own transaction: whatever happens to the one
        // below, recovery finds this row. Recorded while its subjects are held,
        // so an erasure of one sees it.
        let mut tx = self.pool.begin().await.map_err(pg)?;
        crate::erasure::hold_subjects(&mut tx, &intent.namespace, &intent.subjects).await?;
        sqlx::query(
            r#"INSERT INTO meterstore_intents
                   (commit_id, "table", base_snapshot, statements, outcome, namespace, subjects)
               VALUES ($1, $2, $3, $4::text::jsonb, $5::text::jsonb, $6, $7)"#,
        )
        .bind(&intent.commit_id)
        .bind(&intent.table)
        .bind(intent.base_snapshot)
        .bind(&intent.statements)
        .bind(&intent.outcome)
        .bind(&intent.namespace)
        .bind(&intent.subjects)
        .execute(&mut *tx)
        .await
        .map_err(pg)?;
        tx.commit().await.map_err(pg)?;

        let staged = async {
            let mut tx = self.pool.begin().await.map_err(pg)?;
            crate::statement::run_with_outcome(&mut tx, &statements, &outcome).await?;
            sqlx::query("DELETE FROM meterstore_intents WHERE commit_id = $1")
                .bind(&intent.commit_id)
                .execute(&mut *tx)
                .await
                .map_err(pg)?;
            Ok::<_, Error>(tx)
        }
        .await;
        match staged {
            Ok(tx) => Ok(Box::new(PgStagedStatements { tx })),
            Err(error) => {
                // Nothing is committed to Iceberg yet and nothing will be.
                self.abandon_intent(&intent.table, &intent.commit_id)
                    .await?;
                Err(error)
            }
        }
    }

    async fn pending_intents(&self, table: &str) -> Result<Vec<crate::tiering::store::ColdIntent>> {
        if !self.relation_exists("meterstore_intents").await? {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            r#"SELECT commit_id, base_snapshot, statements::text, outcome::text, namespace, subjects
                 FROM meterstore_intents WHERE "table" = $1 ORDER BY created_at, commit_id"#,
        )
        .bind(table)
        .fetch_all(&self.pool)
        .await
        .map_err(pg)?;
        rows.iter()
            .map(|row| {
                Ok(crate::tiering::store::ColdIntent {
                    table: table.to_owned(),
                    commit_id: row.try_get(0).map_err(pg)?,
                    base_snapshot: row.try_get(1).map_err(pg)?,
                    statements: row.try_get(2).map_err(pg)?,
                    outcome: row.try_get(3).map_err(pg)?,
                    namespace: row.try_get(4).map_err(pg)?,
                    subjects: row.try_get(5).map_err(pg)?,
                })
            })
            .collect()
    }

    async fn complete_intent(&self, intent: &crate::tiering::store::ColdIntent) -> Result<()> {
        let statements = intent_statements(intent)?;
        let outcome: serde_json::Value = serde_json::from_str(&intent.outcome)
            .map_err(|e| Error::decode("outcome", e.to_string()))?;
        let mut tx = self.pool.begin().await.map_err(pg)?;
        // Deleted first and by its key, so two recoveries cannot both run it:
        // the second finds no row and runs nothing.
        let claimed = sqlx::query("DELETE FROM meterstore_intents WHERE commit_id = $1")
            .bind(&intent.commit_id)
            .execute(&mut *tx)
            .await
            .map_err(pg)?
            .rows_affected();
        if claimed == 1 {
            crate::statement::run_with_outcome(&mut tx, &statements, &outcome).await?;
        }
        tx.commit().await.map_err(pg)
    }

    async fn abandon_intent(&self, _table: &str, commit_id: &str) -> Result<()> {
        sqlx::query("DELETE FROM meterstore_intents WHERE commit_id = $1")
            .bind(commit_id)
            .execute(&self.pool)
            .await
            .map_err(pg)?;
        Ok(())
    }

    async fn ensure_partitions(
        &self,
        table: &str,
        from: Timestamp,
        until: Timestamp,
        step: SignedDuration,
    ) -> Result<Vec<PartitionId>> {
        if step <= SignedDuration::ZERO {
            return Err(Error::config("partition step must be positive"));
        }

        let mut created = Vec::new();
        let mut start = crate::watermark::align_to_step(from, step)?;

        // **A reclaimed window is never created again.** Its rows are in the
        // cold tier and the boundary is past it, so a partition made for it
        // would hold rows no query reads — a writer acting on a boundary it read
        // before archival moved it would land them there with no error. Refused
        // as the boundary move it is; the caller reads the boundary again.
        if start < until
            && self.relation_exists("meterstore_reclaimed").await?
            && let Some(reclaimed) = self.reclaimed_below(table).await?
            && start < reclaimed
        {
            return Err(Error::boundary_moved(
                table,
                "write",
                format!(
                    "a partition from {start} was asked for, and the hot tier has \
                     reclaimed everything below {reclaimed}: those rows belong to the \
                     cold tier now"
                ),
            ));
        }

        while start < until {
            let id = PartitionId::new(table, start);
            if self.create_partition(table, &id, step).await? {
                created.push(id);
            }
            start += step;
        }

        Ok(created)
    }

    async fn drop_table(&self, table: &str) -> Result<()> {
        // `CASCADE` because the partitions are dependent relations; without it
        // PostgreSQL refuses while any remains attached, and a detached orphan
        // from an interrupted run would survive as a table nobody owns.
        sqlx::query(checked(
            format!(r#"DROP TABLE IF EXISTS "{table}" CASCADE"#),
            [table],
        )?)
        .execute(&self.pool)
        .await
        .map_err(pg)?;

        // A detached partition is no longer a dependent relation, so `CASCADE`
        // above does not reach it. Left behind it would hold rows from a table
        // that no longer exists — invisible to every query and to the orphan
        // check, which needs the parent to find them.
        // Queried *after* the parent drop: `CASCADE` has already taken the
        // attached ones, so whatever still matches the naming convention with no
        // parent is exactly the detached leftovers.
        for orphan in self.orphaned_partitions(table).await? {
            let name = orphan.relation_name();
            sqlx::query(checked(
                format!(r#"DROP TABLE IF EXISTS "{name}""#),
                [name.as_str()],
            )?)
            .execute(&self.pool)
            .await
            .map_err(pg)?;
        }

        // The table's rows in the shared bookkeeping go with it. A reclaimed mark
        // left behind is a statement about rows a recreated table never held: its
        // scans would refuse below the old mark, and every unified query with
        // them, until its own boundary passed it.
        for bookkeeping in [
            "meterstore_reclaimed",
            "meterstore_pins",
            "meterstore_creation",
            "meterstore_intents",
        ] {
            if self.relation_exists(bookkeeping).await? {
                sqlx::query(checked(
                    format!(r#"DELETE FROM {bookkeeping} WHERE "table" = $1"#),
                    [bookkeeping],
                )?)
                .bind(table)
                .execute(&self.pool)
                .await
                .map_err(pg)?;
            }
        }

        info!(table, "hot table dropped");
        Ok(())
    }

    async fn partition_exists(&self, partition: &PartitionId) -> Result<bool> {
        self.relation_exists(&partition.relation_name()).await
    }

    /// Detach a partition, under the DDL lock timeout.
    ///
    /// This is the one statement in the crate that genuinely needs
    /// `ACCESS EXCLUSIVE` on the parent — a partition cannot be removed from a
    /// table's inheritance while anything might be reading through it — and it
    /// is issued by a *background* loop against a table under continuous write.
    /// Queued rather than timed out, its lock request would block every insert
    /// and every query that arrived after it, for as long as whatever it is
    /// waiting on runs.
    ///
    /// So it gives up instead. The archival cycle reports the run as
    /// [`deferred`](field@crate::ArchivalOutcome::deferred) and retries on the next
    /// one, with nothing changed in between.
    async fn detach_partition(&self, partition: &PartitionId) -> Result<()> {
        let name = partition.relation_name();
        let table = partition.table();
        let mut tx = self.begin_ddl().await?;

        // Already detached is already done.
        //
        // The state this admits is the one an interrupted run leaves: a crash
        // after the detach and before the cold commit leaves the partition
        // standalone, holding every row, with the watermark unmoved — which is
        // precisely the state the rest of `archive_window` wants it in. Without
        // this, resuming raises "is not a partition of", so the one crash point
        // in the middle of archival could not be retried.
        //
        // Inside the DDL transaction, so the answer is the one the `ALTER` would
        // have acted on.
        let attached: bool = sqlx::query_scalar(
            r#"SELECT EXISTS (
                   SELECT 1
                     FROM pg_inherits i
                     JOIN pg_class c ON c.oid = i.inhrelid
                     JOIN pg_namespace n ON n.oid = c.relnamespace
                    WHERE n.nspname = current_schema()
                      AND c.relname = $1
               )"#,
        )
        .bind(&name)
        .fetch_one(&mut *tx)
        .await
        .map_err(pg)?;
        if !attached {
            debug!(partition = %name, "already detached; nothing to do");
            return Ok(());
        }

        sqlx::query(checked(
            format!(r#"ALTER TABLE "{table}" DETACH PARTITION "{name}""#),
            [table, name.as_str()],
        )?)
        .execute(&mut *tx)
        .await
        .map_err(|e| pg_ddl(table, "detach partition", self.ddl_lock_timeout, e))?;
        tx.commit().await.map_err(pg)?;
        debug!(partition = %name, "detached");
        Ok(())
    }

    async fn create_tables(&self, config: &crate::ValidatedTableConfig) -> Result<()> {
        self.create_table_for(config).await
    }

    async fn has_column(&self, table: &str, column: &str) -> Result<bool> {
        let mut conn = self.pool.acquire().await.map_err(pg)?;
        has_column(&mut conn, table, column).await
    }

    async fn append_single_tier(
        &self,
        config: &crate::ValidatedTableConfig,
        batch: &RecordBatch,
        cold: &dyn ColdStore,
        expected: Option<&[crate::ScopedVersion]>,
        beside: crate::ApplicationRows<'_>,
    ) -> Result<Vec<crate::session::Displacement>> {
        self.insert_reporting(
            config.name(),
            &config.merge_key(),
            batch,
            Some((config.archival_step(), cold)),
            expected,
            beside,
        )
        .await
    }

    async fn append_reporting(
        &self,
        table: &str,
        merge_key: &[String],
        batches: &[RecordBatch],
    ) -> Result<Vec<crate::session::Displacement>> {
        let mut out = Vec::new();
        for batch in batches {
            out.extend(
                self.insert_reporting(table, merge_key, batch, None, None, Default::default())
                    .await?,
            );
        }
        Ok(out)
    }

    async fn append(
        &self,
        table: &str,
        merge_key: &[String],
        batches: &[RecordBatch],
    ) -> Result<u64> {
        let mut written = 0u64;
        for batch in batches {
            if batch.num_rows() == 0 {
                continue;
            }
            written += self.append_batch(table, merge_key, batch).await?;
        }
        Ok(written)
    }

    async fn scan_range(
        &self,
        table: &str,
        range: TimeRange,
        spec: &ScanSpec,
    ) -> Result<BatchStream> {
        // An empty range must not become a full scan.
        if range.is_empty() {
            return Ok(Box::pin(futures::stream::empty()));
        }

        // **Partition by partition, never through the parent.**
        //
        // A detached partition's rows still belong to the hot tier — the
        // watermark is published by the *commit*, not by the detach — and a
        // relation is stable under a detach, keeping its name, rows and identity.
        // So enumerating once and scanning each by name reads the same rows
        // whatever archival does in between, and reads each exactly once.
        //
        // Scanning the parent and adding whatever is currently detached is two
        // reads of one catalogue: a detach landing between them puts the
        // partition in neither, and a whole window vanishes with nothing to
        // report. A partition created *after* the enumeration is not scanned,
        // which is correct — it can only hold rows written after a query was
        // entitled to see them.
        let partitions = partitions_of(&self.pool, table, Attachment::Any).await?;

        // **The window this scan is entitled to and cannot get.**
        //
        // A plan whose hold has lapsed finds its partition simply *absent* from
        // the enumeration above, and the gap widens its predecessor's assumed
        // reach: the cold half stopped at the old boundary, the hot half starts
        // there, and nothing holds the range between. A smaller number, no error.
        //
        // Absence alone cannot see it — a window nothing was ever written to is
        // absent in exactly the same way, and refusing that would break every
        // deployment that ever went quiet. What tells them apart is the record
        // `drop_partition` writes in the transaction it drops in.
        //
        // An open start asks for everything, so any reclaimed window is one it
        // cannot get: a plan has no lower bound only where nothing had been
        // archived when it was made.
        if let Some(reclaimed_below) = self.reclaimed_below(table).await?
            && range.start().is_none_or(|from| from < reclaimed_below)
        {
            let from = match range.start() {
                Some(from) => from.to_string(),
                None => "the beginning".to_string(),
            };
            return Err(Error::boundary_moved(
                table,
                "scan",
                format!(
                    "this scan asks for rows from {from}, and the hot tier has \
                     reclaimed everything below {reclaimed_below}: the plan was \
                     built against a boundary that has since moved. The rows are \
                     durable in the cold tier, and a fresh plan reads them there; \
                     raise `max_pin_age` past the longest query this deployment runs"
                ),
            ));
        }

        // Ascending, and each one's exclusive upper bound is the next one's
        // start — the *actual* layout rather than the configured step, so an
        // idle stretch that left a gap in the grid over-estimates a partition's
        // reach and includes it. Over-inclusion costs a scan that returns
        // nothing; under-inclusion loses rows.
        let mut streams: Vec<BatchStream> = Vec::new();
        for (i, partition) in partitions.iter().enumerate() {
            let start = partition.start();
            let end = partitions.get(i + 1).map(|next| next.start());

            let starts_after_range = range.end().is_some_and(|to| start >= to);
            let ends_before_range = match (end, range.start()) {
                (Some(end), Some(from)) => end <= from,
                _ => false,
            };
            if starts_after_range || ends_before_range {
                continue;
            }

            let name = partition.relation_name();
            debug!(table, partition = %name, "scanning a hot partition");
            streams.push(self.chunked_scan(&name, range, spec));
        }

        match streams.len() {
            // No partition can hold a row in range, so neither can the table.
            0 => Ok(Box::pin(futures::stream::empty())),
            1 => Ok(streams.pop().expect("length checked")),
            // Sequential rather than interleaved: the partitions are disjoint, so
            // nothing is gained by polling them together, and one page in flight
            // at a time keeps a wide scan from holding a connection per partition.
            _ => {
                use futures::StreamExt;
                Ok(Box::pin(futures::stream::iter(streams).flatten()))
            }
        }
    }

    async fn scan_detached(&self, partition: &PartitionId, spec: &ScanSpec) -> Result<BatchStream> {
        // A detached partition holds exactly one window by construction, so the
        // range is unbounded *within* that relation and the chunking is the same
        // machinery the query path uses.
        Ok(self.chunked_scan(&partition.relation_name(), TimeRange::unbounded(), spec))
    }

    async fn distinct_malo_ids(&self, partition: &PartitionId) -> Result<Option<u64>> {
        let name = partition.relation_name();
        // Answerable from the `(malo_id, "from")` index as an index-only scan,
        // so it touches no heap pages and evicts nothing the operational
        // workload is using — which is the same reason archival prefers a closed
        // partition for the archival read itself.
        let count = sqlx::query_scalar::<_, i64>(checked(
            format!(r#"SELECT count(DISTINCT malo_id) FROM "{name}""#),
            [name.as_str()],
        )?)
        .fetch_one(&self.pool)
        .await
        .map_err(pg)?;
        Ok(Some(count.max(0) as u64))
    }

    /// Drop a detached partition, under the DDL lock timeout.
    ///
    /// The relation is already out of the parent's inheritance by the time this
    /// runs, so the `ACCESS EXCLUSIVE` lock is on the partition alone and the
    /// only thing that can hold a conflicting one is a query still reading it —
    /// [`scan_range`](HotStore::scan_range) reads detached partitions on purpose,
    /// so that is an ordinary occurrence rather than a fault.
    ///
    /// Timing out here costs nothing: the rows are already durable in the cold
    /// tier, so the partition is exactly the orphan an interrupted run leaves,
    /// and the next cycle reclaims it.
    async fn drop_partition(
        &self,
        partition: &PartitionId,
        reclaimed_below: Timestamp,
    ) -> Result<Reclamation> {
        let name = partition.relation_name();
        let mut tx = self.begin_ddl().await?;

        // **Expire first, then ask.** The sweep is the reclaimer's own work
        // rather than a separate job, because this is the only moment the answer
        // is used and a pin that outlived its cap must not hold the floor for
        // the length of one more cycle.
        sqlx::query("DELETE FROM meterstore_pins WHERE expires_at <= now()")
            .execute(&mut *tx)
            .await
            .map_err(pg)?;

        // **The quiescence check, in the transaction that does the drop.**
        //
        // A reader pinned at `W` scans `[W, ∞)`, so it is entitled to every
        // partition whose exclusive upper bound is above `W` — which for this
        // one is exactly `reclaimed_below`. Asking here rather than in the
        // caller is what makes the answer usable: a pin committed after the
        // question would have to be seen by the drop, and only one transaction
        // can promise that.
        //
        // What it does not close is the mirror race — a pin taken after this
        // read but before the commit. That one is caught on the reader's side,
        // which re-reads `reclaimed_below` after pinning, and failing that by
        // the scan's own guard. Both are loud.
        let floor = sqlx::query_scalar::<_, Option<PgTimestamp>>(
            r#"SELECT min(watermark) FROM meterstore_pins WHERE "table" = $1"#,
        )
        .bind(partition.table())
        .fetch_one(&mut *tx)
        .await
        .map_err(pg)?
        .map(|t| t.0);

        if let Some(floor) = floor
            && floor < reclaimed_below
        {
            tx.rollback().await.map_err(pg)?;
            debug!(
                partition = %name,
                pinned_at = %floor,
                "a live reader is pinned below this window; keeping it"
            );
            return Ok(Reclamation::HeldByReader);
        }

        sqlx::query(checked(
            format!(r#"DROP TABLE IF EXISTS "{name}""#),
            [name.as_str()],
        )?)
        .execute(&mut *tx)
        .await
        .map_err(|e| pg_ddl(&name, "drop partition", self.ddl_lock_timeout, e))?;

        // In the same transaction as the drop, and monotonic.
        //
        // A scan cannot otherwise tell a window whose space was taken back from
        // one nothing was ever written to: both are simply absent from the
        // partition enumeration, and only the first means the query is about to
        // come back a window short. `GREATEST` because reclamation runs oldest
        // first but a retry or a concurrent cycle must never move it backwards —
        // the value is a high-water mark, not a cursor.
        sqlx::query(
            r#"INSERT INTO meterstore_reclaimed ("table", reclaimed_below)
                    VALUES ($1, $2)
               ON CONFLICT ("table") DO UPDATE
                   SET reclaimed_below = GREATEST(
                           meterstore_reclaimed.reclaimed_below,
                           EXCLUDED.reclaimed_below
                       )"#,
        )
        .bind(partition.table())
        .bind(PgTimestamp(reclaimed_below))
        .execute(&mut *tx)
        .await
        .map_err(pg)?;

        // And closed to creation: a writer that read the boundary before
        // archival moved it would otherwise create the window again after its
        // own look at the mark above, and its rows would be read by no query.
        sqlx::query(
            r#"UPDATE meterstore_creation SET closed_below = GREATEST(closed_below, $2)
                WHERE "table" = $1"#,
        )
        .bind(partition.table())
        .bind(PgTimestamp(reclaimed_below))
        .execute(&mut *tx)
        .await
        .map_err(pg)?;

        tx.commit().await.map_err(pg)?;
        debug!(partition = %name, %reclaimed_below, "dropped");
        Ok(Reclamation::Dropped)
    }

    async fn pin_reader(
        &self,
        table: &str,
        watermark: Timestamp,
        expires_at: Timestamp,
    ) -> Result<Option<ReaderPin>> {
        let id = sqlx::query_scalar::<_, i64>(
            r#"INSERT INTO meterstore_pins ("table", watermark, expires_at)
                    VALUES ($1, $2, $3)
               RETURNING pin"#,
        )
        .bind(table)
        .bind(PgTimestamp(watermark))
        .bind(PgTimestamp(expires_at))
        .fetch_one(&self.pool)
        .await
        .map_err(pg)?;
        Ok(Some(ReaderPin::new(id)))
    }

    async fn release_pin(&self, pin: ReaderPin) -> Result<()> {
        sqlx::query("DELETE FROM meterstore_pins WHERE pin = $1")
            .bind(pin.id())
            .execute(&self.pool)
            .await
            .map_err(pg)?;
        Ok(())
    }

    async fn reclaimed_below(&self, table: &str) -> Result<Option<Timestamp>> {
        sqlx::query_scalar::<_, PgTimestamp>(
            r#"SELECT reclaimed_below FROM meterstore_reclaimed WHERE "table" = $1"#,
        )
        .bind(table)
        .fetch_optional(&self.pool)
        .await
        .map(|t| t.map(|t| t.0))
        .map_err(pg)
    }

    async fn orphaned_partitions(&self, table: &str) -> Result<Vec<PartitionId>> {
        partitions_of(&self.pool, table, Attachment::Detached).await
    }

    async fn reserve_empty(
        &self,
        table: &str,
        window: crate::watermark::ArchivalWindow,
    ) -> Result<()> {
        let mut tx = self.begin_ddl().await?;
        // A separate statement after the UPDATE must see any creator that
        // committed while we waited, even on a stricter deployment default.
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *tx)
            .await
            .map_err(pg)?;
        sqlx::query_scalar::<_, PgTimestamp>(
            r#"UPDATE meterstore_creation SET closed_below = GREATEST(closed_below,$2)
                WHERE "table"=$1 RETURNING closed_below"#,
        )
        .bind(table)
        .bind(PgTimestamp(window.to()))
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| pg_ddl(table, "reserve empty range", self.ddl_lock_timeout, e))?;
        if partitions_of(&mut *tx, table, Attachment::Any)
            .await?
            .iter()
            .any(|p| window.from() <= p.start() && p.start() < window.to())
        {
            return Err(Error::boundary_moved(
                table,
                "archive",
                "a partition appeared inside the proposed empty range",
            ));
        }
        tx.commit().await.map_err(pg)
    }

    async fn partition_starts(&self, table: &str) -> Result<Option<Vec<Timestamp>>> {
        Ok(Some(
            partitions_of(&self.pool, table, Attachment::Any)
                .await?
                .into_iter()
                .map(|p| p.start())
                .collect(),
        ))
    }

    async fn invariant_violations(&self, table: &str, watermark: TieringWatermark) -> Result<u64> {
        let sql = format!(r#"SELECT count(*) FROM "{table}" WHERE "from" < $1"#);
        let count = sqlx::query_scalar::<_, i64>(checked(sql, [table])?)
            .bind(PgTimestamp(watermark.get()))
            .fetch_one(&self.pool)
            .await
            .map_err(pg)?;
        Ok(count as u64)
    }
}

/// One deployment column's definition: name, type and nullability. Its check, if
/// it declares one, is among [`declared_checks`].
fn column_ddl(f: &crate::arrow::datatypes::Field) -> Result<String> {
    Ok(format!(
        "{:?} {}{}",
        f.name(),
        pg_type(f.data_type())?,
        if f.is_nullable() { "" } else { " NOT NULL" },
    ))
}

/// A `CHECK` this store puts on the hot table.
struct DeclaredCheck {
    name: String,
    column: String,
    expression: String,
}

impl DeclaredCheck {
    fn new(name: impl Into<String>, column: &str, expression: String) -> Self {
        Self {
            name: name.into(),
            column: column.to_string(),
            expression,
        }
    }

    /// A column whose values are a closed vocabulary.
    fn vocabulary(column: &str, codes: &[&str]) -> Self {
        Self::new(
            known_check(column),
            column,
            format!("{column:?} IN ({})", sql_code_list(codes)),
        )
    }

    fn ddl(&self) -> String {
        format!(r#"CONSTRAINT "{}" CHECK ({})"#, self.name, self.expression)
    }
}

/// The name of a vocabulary check, as PostgreSQL stores it.
fn known_check(column: &str) -> String {
    constraint_name(column, "_known")
}

/// The name of an identifier-shape check, as PostgreSQL stores it.
fn shape_check(column: &str) -> String {
    constraint_name(column, "_shape")
}

/// `<column><suffix>`, cut at the 63 bytes PostgreSQL silently truncates an
/// identifier to: a longer name would never be found again in the catalogue.
/// The cut falls in the column, so the two suffixes stay distinct.
fn constraint_name(column: &str, suffix: &str) -> String {
    let head: String = column.chars().take(63 - suffix.len()).collect();
    format!("{head}{suffix}")
}

/// The names of the checks on built-in columns that are not a vocabulary's.
const OBIS_CANONICAL: &str = "obis_code_canonical";
const SCOPE_CANONICAL: &str = "version_scope_canonical";
const INTERVAL_FORWARD: &str = "interval_forward";

/// Every `CHECK` the hot table carries for this configuration.
///
/// The one list: table creation renders it and
/// [`PostgresHot::reconcile_checks`] compares an existing table with it.
///
/// The vocabularies are `metering`'s own. Whether a commodity and a unit fit an
/// OBIS code is a rule about the row, and the write path's: a narrower list here
/// would refuse what the encoder requires, such as `KVARH` under `1-0:3.8.0`.
fn declared_checks(config: &crate::ValidatedTableConfig) -> Vec<DeclaredCheck> {
    let mut checks = vec![
        // Canonical OBIS only. The column is part of the merge key, so two
        // spellings of one channel would let a correction fail to supersede the
        // value it corrects. The canonical form omits the storage group when it
        // is unused (255) and keeps it when it carries information, so `*255` is
        // the one suffix that must never appear.
        DeclaredCheck::new(
            OBIS_CANONICAL,
            col::OBIS_CODE,
            r"obis_code ~ '^[0-9]+-[0-9]+:[0-9]+\.[0-9]+\.[0-9]+(\*[0-9]+)?$' AND obis_code !~ '\*255$'"
                .to_string(),
        ),
        DeclaredCheck::vocabulary(col::SPARTE, metering::Sparte::CODES),
        DeclaredCheck::vocabulary(col::UNIT, metering::Unit::CODES),
        DeclaredCheck::vocabulary(col::QUALITY, metering::QualityFlag::CODES),
        // Canonical `<Marktpartner-ID>:<YYYY-MM>` only. The operator half is a
        // `metering::BdewCode`, thirteen digits, so it cannot hold the separator
        // the one-operator exclusion splits it at. Its check digit is the write
        // path's half: BDEW's procedure or GS1's, which no pattern can express.
        DeclaredCheck::new(
            SCOPE_CANONICAL,
            col::VERSION_SCOPE,
            "version_scope ~ '^[0-9]{13}:[0-9]{4}-(0[1-9]|1[0-2])$'".to_string(),
        ),
    ];
    if config.time_model().has_interval_end() {
        checks.push(DeclaredCheck::new(
            INTERVAL_FORWARD,
            col::TO,
            r#""to" > "from""#.to_string(),
        ));
    }
    for f in &config.extra_columns() {
        if let Some(codes) = f.metadata().get(crate::config::CHECK_VALUES_KEY) {
            // A coded column: the deployment's own vocabulary.
            let codes: Vec<&str> = codes.split(',').collect();
            checks.push(DeclaredCheck::vocabulary(f.name(), &codes));
        } else if let Some(kind) = crate::config::declared_value_check(f) {
            // A checked identifier, for the half of its rule a regular
            // expression can carry: the shape. The arithmetic — an EIC check
            // character, a MaLo check digit — is the write path's, so a row from
            // another writer is well-shaped, not necessarily well-formed.
            checks.push(DeclaredCheck::new(
                shape_check(f.name()),
                f.name(),
                format!("{:?} ~ '{}'", f.name(), value_check_pattern(kind)),
            ));
        }
    }
    checks
}

/// Whether a constraint PostgreSQL reported is one [`declared_checks`] names.
fn is_declared_check(constraint: &str) -> bool {
    matches!(
        constraint,
        OBIS_CANONICAL | SCOPE_CANONICAL | INTERVAL_FORWARD
    ) || constraint.ends_with("_known")
        || constraint.ends_with("_shape")
}

/// The `CHECK`s on a relation, by name, as PostgreSQL renders their expression.
async fn stored_checks(
    conn: &mut sqlx::PgConnection,
    relation: &str,
) -> Result<std::collections::BTreeMap<String, String>> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT conname::text, pg_get_expr(conbin, conrelid) FROM pg_constraint \
          WHERE conrelid = $1::regclass AND contype = 'c'",
    )
    .bind(format!("\"{relation}\""))
    .fetch_all(conn)
    .await
    .map_err(pg)?;
    Ok(rows.into_iter().collect())
}

/// The Unix epoch as a date, the origin `Date32` counts from.
/// Render a timestamp for inclusion in DDL.
///
/// Partition bounds cannot be parameterised, so this is the one place a value
/// reaches SQL as text. It is a `Timestamp` we produced ourselves — never user
/// input — and the format is fixed.
fn pg_timestamp(ts: Timestamp) -> Result<String> {
    Ok(ts.to_string())
}

/// Convert a Postgres `NUMERIC` into the fixed-point column representation.
fn decimal_to_i128(value: Decimal, scale: i8, column: &str) -> Result<i128> {
    let target = u32::try_from(scale).map_err(|_| Error::decode(column, "negative scale"))?;
    let v = value.normalize();
    if v.scale() > target {
        return Err(Error::decode(
            column,
            format!("{value} has more than {scale} decimal places"),
        ));
    }
    v.mantissa()
        .checked_mul(10i128.pow(target - v.scale()))
        .ok_or_else(|| Error::decode(column, format!("{value} does not fit i128")))
}

#[cfg(test)]
mod tests {
    #[test]
    fn checked_refuses_an_identifier_that_could_end_its_quotes() {
        // `"x"; DROP TABLE y; "z` balances its own quotes once interpolated into
        // `"{table}"`, so only a check of the name itself can refuse it.
        for bad in ["a\"b", "x\"; DROP TABLE y; \"z", "", "1st", "with space"] {
            let Err(err) = super::checked("SELECT 1".to_string(), [bad]) else {
                panic!("{bad:?} was accepted");
            };
            assert!(matches!(err, Error::Config(_)), "{bad:?}: {err}");
        }
        for good in ["readings", "readings_2026_07_20_0000", "_x9"] {
            assert!(
                super::checked("SELECT 1".to_string(), [good]).is_ok(),
                "{good}"
            );
        }
    }

    #[test]
    fn only_checked_statements_reach_sqlx() {
        // A built statement reaches `sqlx` through `checked`, or through
        // `statement::execute`, which runs the deployment's own SQL. A third
        // `AssertSqlSafe` would be a statement nothing checked.
        fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("read src") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    walk(&path, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    out.push(path);
                }
            }
        }
        let mut files = Vec::new();
        walk(
            &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"),
            &mut files,
        );
        assert!(
            files.len() > 20,
            "read {} files: not the source tree",
            files.len()
        );
        let needle = concat!("AssertSqlSafe", "(");
        let mut sites = Vec::new();
        for file in &files {
            let text = std::fs::read_to_string(file).expect("read");
            for (n, line) in text.lines().enumerate() {
                if line.contains(needle) && !line.trim_start().starts_with("//") {
                    sites.push(format!("{}:{}", file.display(), n + 1));
                }
            }
        }
        assert_eq!(
            sites.len(),
            2,
            "AssertSqlSafe outside `checked` and `statement::execute`: {sites:#?}"
        );
        assert!(
            sites.iter().any(|s| s.contains("hot/postgres.rs")),
            "{sites:#?}"
        );
        assert!(
            sites.iter().any(|s| s.contains("statement.rs")),
            "{sites:#?}"
        );
    }

    use super::*;
    use crate::ts;

    #[test]
    fn partitions_are_created_on_the_shared_alignment() {
        // The bound a partition is created at and the bound a window starts at
        // have to come from one function, or a window lands between partitions
        // and archives as empty. This asserts the hot tier uses the
        // shared one rather than a private copy.
        assert_eq!(
            crate::watermark::align_to_step(
                ts("2026-07-20T13:47:03Z"),
                SignedDuration::from_hours(24)
            )
            .unwrap(),
            ts("2026-07-20T00:00Z")
        );
    }

    #[test]
    fn the_cold_append_lease_waits_long_enough_for_a_slow_commit() {
        // The budget is the schedule's own sum, so the number an operator reads
        // in the error cannot drift from the number of sleeps. The range it has
        // to sit in is the point: a cold append is a compare-and-swap that
        // retries plus a Parquet write sized by the delivery, so a budget short
        // enough to expire on an ordinary contended append would report a busy
        // holder as a stuck one.
        let mut total = 0u64;
        for attempt in 0..COLD_APPEND_LEASE_ATTEMPTS {
            total += 25u64 << attempt.min(5);
        }
        assert_eq!(total, COLD_APPEND_LEASE_BUDGET_MS);
        assert!(
            (10_000..60_000).contains(&COLD_APPEND_LEASE_BUDGET_MS),
            "the budget has to cover a slow Iceberg commit under contention and \
             still report a genuinely stuck holder rather than wait forever: {}ms",
            COLD_APPEND_LEASE_BUDGET_MS
        );

        // And the condition is a lock this writer declined to queue for, not a
        // storage fault — `Storage` is what an unreachable database raises, and
        // waking whoever is paged for that with ordinary contention between two
        // late corrections is the confusion the taxonomy exists to prevent.
        let contended = Error::LockTimeout {
            relation: "readings_versions".to_string(),
            operation: "cold-append claim".to_string(),
            waited_ms: Some(COLD_APPEND_LEASE_BUDGET_MS),
        };
        assert!(contended.is_retryable(), "nothing was changed");
        let rendered = contended.to_string();
        assert!(rendered.contains("cold-append claim"), "{rendered}");
        assert!(rendered.contains("nothing was changed"), "{rendered}");
    }

    #[test]
    fn every_shape_pattern_admits_what_metering_parses_and_no_less() {
        // The DDL check is a regular expression over the *shape*; whatever
        // arithmetic the scheme has is enforced on the write path. So a pattern
        // must not be narrower than the domain type — a code PostgreSQL refuses
        // and `metering` accepts is a row that cannot be stored at all.
        //
        // The patterns use only anchors, character classes and bounded
        // repetition, so they are evaluated here by the same rules PostgreSQL's
        // POSIX engine would apply. `tests/it/checked_columns.rs` runs them
        // against a real server, where a dialect difference would show.
        use crate::config::{EicType, ValueCheck};

        let ok = |c: char| c.is_ascii_digit() || c.is_ascii_uppercase() || c == '-';
        let matches = |scheme: ValueCheck, code: &str| {
            let b: Vec<char> = code.chars().collect();
            match scheme {
                ValueCheck::Eic(want) => {
                    b.len() == 16
                        && b.iter().copied().all(ok)
                        && b[15] != '-'
                        && match want {
                            // The refinement pins position 3 to one letter; the
                            // unrefined form only requires a letter there.
                            Some(ty) => b[2].to_string() == ty.as_str(),
                            None => b[2].is_ascii_uppercase(),
                        }
                }
                ValueCheck::Malo => {
                    b.len() == 11 && b.iter().all(char::is_ascii_digit) && b[0] != '0'
                }
                ValueCheck::Melo => {
                    b.len() == 33
                        && b[..2].iter().all(char::is_ascii_uppercase)
                        && b[2..8].iter().all(char::is_ascii_digit)
                        && b[8..]
                            .iter()
                            .all(|c| c.is_ascii_alphanumeric() && !c.is_lowercase())
                }
                ValueCheck::Bdew => b.len() == 13 && b.iter().all(char::is_ascii_digit),
            }
        };

        // The pattern strings themselves, so a change to one is a deliberate
        // change rather than a silently widened constraint.
        assert_eq!(
            ValueCheck::ALL.map(ValueCheck::shape_pattern),
            [
                "^[0-9A-Z-]{2}[A-Z][0-9A-Z-]{12}[0-9A-Z]$",
                "^[0-9A-Z-]{2}X[0-9A-Z-]{12}[0-9A-Z]$",
                "^[0-9A-Z-]{2}Y[0-9A-Z-]{12}[0-9A-Z]$",
                "^[0-9A-Z-]{2}Z[0-9A-Z-]{12}[0-9A-Z]$",
                "^[0-9A-Z-]{2}W[0-9A-Z-]{12}[0-9A-Z]$",
                "^[0-9A-Z-]{2}T[0-9A-Z-]{12}[0-9A-Z]$",
                "^[0-9A-Z-]{2}V[0-9A-Z-]{12}[0-9A-Z]$",
                "^[0-9A-Z-]{2}A[0-9A-Z-]{12}[0-9A-Z]$",
                "^[1-9][0-9]{10}$",
                "^[A-Z]{2}[0-9]{6}[0-9A-Z]{25}$",
                "^[0-9]{13}$",
            ]
        );
        for scheme in ValueCheck::ALL {
            assert_eq!(value_check_pattern(scheme.as_str()), scheme.shape_pattern());
        }
        // A refined pattern is the unrefined one with position 3 pinned, and
        // nothing else: written out per variant, they could otherwise drift.
        for ty in EicType::ALL {
            assert_eq!(
                ValueCheck::Eic(Some(ty)).shape_pattern(),
                ValueCheck::Eic(None)
                    .shape_pattern()
                    .replace("[A-Z]", ty.as_str()),
                "{ty}"
            );
        }

        // Every one of these is a value the domain type accepts, so every one
        // has to reach the database.
        let party = ValueCheck::Eic(Some(EicType::Party));
        let area = ValueCheck::Eic(Some(EicType::Area));
        for (scheme, valid) in [
            (ValueCheck::Eic(None), "10X168Y4E6H0041Z"),
            (ValueCheck::Eic(None), "10X---ENTSOE---L"),
            (ValueCheck::Eic(None), "11XBK0000000001A"),
            (ValueCheck::Eic(None), "11YN000000000016"),
            (party, "11XBK0000000001A"),
            (area, "11YN000000000016"),
            (ValueCheck::Malo, "41373559241"),
            (ValueCheck::Malo, "12345678905"),
            (ValueCheck::Melo, "DE00056266802AO6G56M11SN51G21M24S"),
            (ValueCheck::Bdew, "9900987654329"),
            (ValueCheck::Bdew, "9812345678900"),
        ] {
            assert_eq!(
                scheme.canonicalise("c", valid).ok().as_deref(),
                Some(valid),
                "{scheme} does not accept {valid}"
            );
            assert!(matches(scheme, valid), "the DDL would refuse {valid}");
        }

        for (scheme, bad) in [
            (ValueCheck::Eic(None), "11XBK0000000001"), // fifteen characters
            (ValueCheck::Eic(None), "11xbk0000000001a"), // the DDL sees what was stored
            (ValueCheck::Eic(None), "11-BK0000000001A"), // position 3 is the object type
            // EIC-Vergabe § 5.2 forbids `-` as a check character.
            (ValueCheck::Eic(None), "11XBK0000000001-"),
            // The refinement's own half, and the whole reason it is worth
            // declaring: both of these are valid EICs, and each is in the wrong
            // column. The database refuses them without the write path.
            (party, "11YN000000000016"),
            (area, "11XBK0000000001A"),
            (ValueCheck::Malo, "0137355924"), // ten digits, and a leading zero
            (ValueCheck::Malo, "04137355924"), // no Vergabestelle issues one
            (ValueCheck::Malo, "4137355924A"), // not a digit
            (ValueCheck::Melo, "de00056266802AO6G56M11SN51G21M24S"),
            (ValueCheck::Melo, "DEX0056266802AO6G56M11SN51G21M24S"), // 3..8 are digits
            (ValueCheck::Melo, "DE00056266802AO6G56M11SN51G21M24"),  // 32 characters
            (ValueCheck::Bdew, "990098765432"),                      // twelve digits
            (ValueCheck::Bdew, "99009876543210"),                    // fourteen
            (ValueCheck::Bdew, "99009876543A1"),                     // not a digit
        ] {
            assert!(
                !matches(scheme, bad),
                "the DDL would accept {bad} as {scheme}"
            );
        }
    }

    #[test]
    fn an_unknown_value_check_renders_a_pattern_nothing_matches() {
        // A column declared as checked must not become an unconstrained one
        // because this build did not recognise the declaration. The write path
        // refuses it too, so the two halves agree.
        assert_eq!(value_check_pattern("IBAN"), "$^");
    }

    #[test]
    fn decimal_conversion_rejects_excess_precision() {
        assert!(decimal_to_i128("0.1".parse().unwrap(), 6, "x").is_ok());
        assert!(decimal_to_i128("0.0000001".parse().unwrap(), 6, "x").is_err());
    }

    #[test]
    fn decimal_conversion_scales_correctly() {
        assert_eq!(
            decimal_to_i128("1.5".parse().unwrap(), 6, "x").unwrap(),
            1_500_000
        );
        assert_eq!(
            decimal_to_i128("20260727000001".parse().unwrap(), 0, "v").unwrap(),
            20_260_727_000_001
        );
    }

    #[test]
    fn a_version_at_the_top_of_the_column_range_round_trips() {
        // `version` is Decimal128(20,0), and the top of that range is three
        // orders of magnitude past i64::MAX. Reading it back through an i64
        // would fail on data the encoder was happy to write.
        let max = 10i128.pow(20) - 1;
        let as_decimal = Decimal::try_from_i128_with_scale(max, 0).unwrap();
        assert_eq!(decimal_to_i128(as_decimal, 0, col::VERSION).unwrap(), max);
    }

    #[test]
    fn a_partition_qualified_constraint_reports_its_rule() {
        // The bug this exists for: the two exclusion constraints are created per
        // partition, so the raw name carried the window and a caller branching on
        // it saw a different string every day.
        assert_eq!(
            rule_name("readings_2026_07_20_0000_one_operator"),
            "one_operator_per_reading"
        );
        assert_eq!(
            rule_name("readings_2026_07_20_0000_no_overlap"),
            "spans_do_not_overlap"
        );
        // Two windows, one rule — which is the whole point.
        assert_eq!(
            rule_name("readings_2026_07_20_0000_one_operator"),
            rule_name("readings_2099_01_01_1545_one_operator"),
        );
    }

    #[test]
    fn a_parent_constraint_passes_through_unchanged() {
        // The `CHECK`s are declared on the parent and inherited by name, so they
        // are already stable and must not be rewritten.
        for name in [
            "interval_forward",
            "obis_code_canonical",
            "sparte_known",
            "unit_known",
            "quality_known",
            "version_scope_canonical",
        ] {
            assert_eq!(rule_name(name), name);
        }
    }

    #[test]
    fn every_declared_check_is_recognised_when_it_refuses() {
        // A declared check missing from `is_declared_check` would report an
        // outdated table as a refused delivery.
        let long = "c".repeat(63);
        let config = crate::TableConfig::new("readings")
            .attribute_column(crate::coded_column("source", &["A"], true))
            .attribute_column(crate::checked_column("malo", crate::ValueCheck::Malo, true))
            .attribute_column(crate::coded_column(&long, &["A"], true))
            .build()
            .unwrap();
        let checks = declared_checks(&config);
        assert!(checks.len() > 6, "{}", checks.len());
        for check in &checks {
            assert!(is_declared_check(&check.name), "{}", check.name);
            assert!(check.name.len() <= 63, "{}", check.name);
        }
        for other in ["no_blocked", "readings_pkey"] {
            assert!(!is_declared_check(other), "{other}");
        }
    }

    #[test]
    fn a_suffix_is_only_stripped_when_it_is_really_one() {
        assert_eq!(
            without_partition_suffix("readings_2026_07_20_0000"),
            Some("readings")
        );
        // A table whose own name ends in digits is not a partition of anything.
        assert_eq!(without_partition_suffix("meter_2026_01"), None);
        assert_eq!(without_partition_suffix("readings"), None);
        // All four groups must be present and the right width.
        assert_eq!(without_partition_suffix("readings_26_07_20_0000"), None);
        assert_eq!(without_partition_suffix("readings_2026_07_20_000"), None);
        // Nothing left of the suffix is not a partition name either.
        assert_eq!(without_partition_suffix("2026_07_20_0000"), None);
    }
}
