//! The `meterstore` command-line tool.
//!
//! A thin front end over the same public API a service uses: every subcommand is
//! one or two library calls, and nothing here is unreachable from Rust.
//!
//! Two shapes of use. An **operator** answering a question during an incident
//! reaches for [`Status`](Command::Status) and [`Query`](Command::Query), both of
//! which read the deployment's own configuration file. A **deployment** needs
//! archival to run somewhere: [`Maintain`](Command::Maintain) is the foreground
//! loop a container or a systemd unit wants, [`Archive`](Command::Archive) the
//! one-shot form for cron.
//!
//! There is no `meterstore append`. A reading arrives as an MSCONS message, an
//! SMGW push or a CSV a utility exports its own way, and each needs a mapping
//! this crate has no opinion about — which OBIS code, which operator
//! issued the version, which Messlokation.

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};
use jiff::Timestamp;
use metering::series::interval::Sparte;

use crate::error::{Error, Result};
use crate::session::system::TableStatus;
use crate::settings::Settings;

mod render;

pub use render::Format;

/// Hot/cold tiered storage for metering time series.
#[derive(Debug, Parser)]
#[command(
    name = "meterstore",
    version,
    about,
    long_about = None,
    propagate_version = true
)]
pub struct Cli {
    /// Configuration file.
    #[arg(
        short,
        long,
        global = true,
        default_value = "meterstore.toml",
        env = "METERSTORE_CONFIG",
        value_name = "FILE"
    )]
    pub config: PathBuf,

    /// How to render results.
    #[arg(long, global = true, value_enum, default_value_t = Format::Table)]
    pub format: Format,

    /// Log filter, in `RUST_LOG` syntax.
    #[arg(
        long,
        global = true,
        env = "RUST_LOG",
        default_value = "meterstore=info"
    )]
    pub log: String,

    /// What to do.
    #[command(subcommand)]
    pub command: Command,
}

/// The subcommands.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Write a starter configuration file.
    ///
    /// Commented, and with the settings that interact placed next to each other —
    /// `settlement_lag` and `archival_step` are each valid alone and wrong when
    /// the lag is the shorter of the two.
    Init {
        /// Overwrite an existing file.
        #[arg(long)]
        force: bool,
    },

    /// Validate the configuration without connecting to anything.
    ///
    /// Runs the full cross-field validation, so a file whose `settlement_lag`
    /// is shorter than its `archival_step` fails here rather than stranding
    /// corrections below the watermark in production.
    Check,

    /// Create every table the configuration declares, in both tiers.
    ///
    /// Idempotent, and safe to run on every start: an existing table is left
    /// alone, and a *changed* declaration is refused rather than silently
    /// ignored.
    Create,

    /// Report each table's boundary, lag and health.
    ///
    /// `invariant_violations` is the one number to alert on — anything but zero
    /// means rows sit below the watermark in PostgreSQL, where no query looks.
    /// `partitions_ahead` is the one that predicts a failure rather than
    /// describing one: at zero, inserts stop.
    Status,

    /// Archive every window that is due, then stop.
    ///
    /// The cron shape. One window per commit, so a store that has been down for a
    /// month catches up over several runs rather than holding one process for
    /// hours — raise `--max-windows` to let a single run go further.
    Archive {
        /// Only this table.
        #[arg(long, value_name = "NAME")]
        table: Option<String>,
        /// Most windows to archive in this run, per table.
        #[arg(long, default_value_t = 8, value_name = "N")]
        max_windows: usize,
    },

    /// Run the maintenance loop in the foreground until interrupted.
    ///
    /// The sidecar shape. Archives what is due, optionally expires snapshots,
    /// then checks the invariant — and repeats. Every replica may run it: one
    /// wins each table's lease and the others report contention and stop, which
    /// is not a failure.
    Maintain {
        /// How often a cycle runs.
        #[arg(long, default_value = "15m", value_name = "DURATION")]
        interval: String,
        /// Also expire cold snapshots older than the configured retention.
        ///
        /// Off by default: retention is a compliance decision, because a snapshot
        /// is what makes a past settlement reproducible.
        #[arg(long)]
        expire_snapshots: bool,
        /// Expire registry mappings after N full calendar years following collection.
        /// This leaves readings and location identifiers intact. Preview with
        /// retention-preview --years N before enabling the sweep.
        #[arg(long, value_name = "YEARS", requires = "retention_reason")]
        expire_mappings_after_years: Option<u32>,
        /// Non-personal policy or ticket identifier for the audit trail.
        #[arg(long, value_name = "POLICY", requires = "expire_mappings_after_years")]
        retention_reason: Option<String>,
        /// Audit actor. Defaults to "meterstore maintain".
        #[arg(long, value_name = "WHO", requires = "expire_mappings_after_years")]
        retention_actor: Option<String>,
    },

    /// Put the tiering boundary back on the cold table's current snapshot.
    ///
    /// **Run this at the head of any out-of-band maintenance**, before a foreign
    /// tool — or a catalogue that maintains the table unasked — expires
    /// anything. A foreign commit carries no boundary, and the boundary is then
    /// findable only by walking back the parent chain — which snapshot expiry can
    /// punch a hole in, and a hole there fails *every* query on the table at
    /// once.
    ///
    /// It republishes what the history already says, so it **cannot move the
    /// boundary**, and it does nothing when the current snapshot already carries
    /// one. Both make it safe on a schedule and safe to run twice.
    ReassertWatermark {
        /// Only this table.
        #[arg(long, value_name = "NAME")]
        table: Option<String>,
    },

    /// Run a query across both tiers.
    ///
    /// The result carries the boundary it was computed against, which is printed
    /// alongside it: a number from the hot window is only valid for now, and one
    /// from the cold tier alone reproduces.
    Query {
        /// The statement. Reads standard input when `-`.
        #[arg(value_name = "SQL")]
        sql: String,
        /// Read only the settled history, with no load on PostgreSQL.
        #[arg(long, conflicts_with = "operational")]
        historical: bool,
        /// Read only the recent hot window.
        #[arg(long, conflicts_with = "historical")]
        operational: bool,
    },

    /// Report which channels are short, and which delivered nothing at all.
    ///
    /// The question a settlement run asks before it trusts a `SUM`: an
    /// incomplete month returns a smaller number and no reason. The expectation
    /// is the DST-aware calendar's — 92 intervals on the spring day, 100 on the
    /// autumn one, and for gas both on the **Gastag** rather than the Sunday —
    /// over every day of the range, including days nothing arrived on.
    ///
    /// `--month` states the period the way the market does. `--seen-since` adds
    /// the finding the range cannot make about itself: a channel that delivered
    /// *nothing* produces no rows to aggregate, so it is absent from the report
    /// unless a roster is drawn from an earlier window.
    ///
    /// This exits zero whatever it finds. A gap is a fact to triage, not a
    /// broken deployment — `status` is the check that fails, because a stranded
    /// row means query results are wrong rather than incomplete.
    Completeness {
        /// Only this table.
        #[arg(long, value_name = "NAME")]
        table: Option<String>,
        /// Range start, RFC 3339 — `2026-06-01T00:00:00Z`.
        #[arg(
            long,
            value_name = "TS",
            conflicts_with = "month",
            required_unless_present = "month",
            requires = "to"
        )]
        from: Option<String>,
        /// Range end, RFC 3339, exclusive.
        #[arg(
            long,
            value_name = "TS",
            conflicts_with = "month",
            required_unless_present = "month",
            requires = "from"
        )]
        to: Option<String>,
        /// A whole Bilanzierungsmonat instead of `--from`/`--to`, as `YYYY-MM`.
        #[arg(long, value_name = "YYYY-MM")]
        month: Option<String>,
        /// Which commodity's month boundary `--month` means.
        ///
        /// A gas Bilanzierungsmonat runs 06:00 to 06:00 local, so the range is
        /// six hours later than the electricity one. Rows are still counted
        /// against their own `sparte`; this decides where the *range* is cut,
        /// which one value cannot do for a table holding both.
        #[arg(
            long,
            value_name = "SPARTE",
            default_value = "STROM",
            requires = "month"
        )]
        sparte: String,
        /// Also report channels that reported this long before the range and are
        /// silent inside it — `30d`, `12h`.
        ///
        /// There is no default: too short and a meter read monthly looks
        /// decommissioned, too long and every terminated measuring point is a
        /// standing finding.
        #[arg(long, value_name = "DURATION")]
        seen_since: Option<String>,
        /// Report one measuring point, by MaLo-ID.
        #[arg(long, value_name = "MALO")]
        malo: Option<String>,
        /// Report one meter, by MeLo-ID (Zählpunktbezeichnung).
        ///
        /// A Marktlokation may be measured by several, and on a table that
        /// identifies a reading by its Messlokation each is its own row.
        #[arg(long, value_name = "MELO")]
        melo: Option<String>,
        /// Report one channel, by OBIS code.
        #[arg(long, value_name = "OBIS")]
        obis: Option<String>,
        /// Report only the channels that are not complete.
        #[arg(long)]
        gaps_only: bool,
    },

    /// Export one location's version-resolved history to a file.
    ///
    /// The file a final customer or an eligible party is handed: one row per
    /// interval in force, with unit, resolution, quality code, version, source
    /// and `known_at`, the knowledge cut the rows answer to. The format follows
    /// the extension — `.parquet` keeps exact decimal types, `.csv` writes them
    /// as exact text under a header. `--known-at` exports what was known then,
    /// so a later correction is left out.
    ///
    /// Written beside the target and renamed into place, so a failed export
    /// leaves no truncated file behind.
    Export {
        /// The Marktlokation.
        #[arg(value_name = "MALO")]
        malo: String,
        /// Where to write: `history.parquet` or `history.csv`.
        #[arg(long, short, value_name = "FILE")]
        output: PathBuf,
        /// Only this table; required when the deployment configures several.
        #[arg(long, value_name = "NAME")]
        table: Option<String>,
        /// Range start, RFC 3339, inclusive.
        #[arg(long, value_name = "TS")]
        from: Option<String>,
        /// Range end, RFC 3339, exclusive.
        #[arg(long, value_name = "TS")]
        to: Option<String>,
        /// Only this OBIS channel.
        #[arg(long, value_name = "OBIS")]
        obis: Option<String>,
        /// Export what was known at this instant, RFC 3339.
        #[arg(long, value_name = "TS")]
        known_at: Option<String>,
        /// Confine the export to one party: `--scope tenant=north`.
        ///
        /// Required once per identity column the table declares, because the file
        /// leaves the store and may hold only one party's readings.
        #[arg(long, value_name = "COLUMN=VALUE")]
        scope: Vec<String>,
    },

    /// Show the query plan and the tiers it would read, without running it.
    ///
    /// What a slow query is actually doing: which tiers, over what range, and
    /// whether version resolution was elided.
    Explain {
        /// The statement. Reads standard input when `-`.
        #[arg(value_name = "SQL")]
        sql: String,
    },

    /// List the cold tier's snapshots.
    ///
    /// One of these is what a settlement rerun pins to. The `watermark` column is
    /// where the boundary stood when it was committed.
    Snapshots {
        /// Only this table.
        #[arg(long, value_name = "NAME")]
        table: Option<String>,
    },

    /// Check declared attribute columns against the rows already stored.
    ///
    /// The one schema mistake that raises no error: an identity column declared
    /// as an *attribute* lets two identities share a merge key, so one silently
    /// supersedes the other and the only symptom is a number. Nothing at write
    /// time can tell the two apart, so this asks the data — for how many merge
    /// keys does the column take more than one value?
    ///
    /// A report, not a verdict. A correction may legitimately restate an
    /// attribute, so a few are ordinary; a large share means the column is
    /// identity in everything but the declaration. It exits zero either way.
    ///
    /// A full group-by over the table, so it is a deliberate run rather than
    /// something to put on a schedule.
    Audit {
        /// Only this table.
        #[arg(long, value_name = "NAME")]
        table: Option<String>,
        /// Only this column.
        #[arg(long, value_name = "NAME")]
        column: Option<String>,
    },

    /// Serve the store to external clients.
    ///
    /// Two surfaces, answering different questions. **Flight SQL** carries the
    /// unified hot + cold view — the one thing an external client cannot assemble
    /// for itself, because the hot tier is not in the Iceberg catalogue. The
    /// **catalogue façade** is a read-only Iceberg REST endpoint, which is what a
    /// SQL-catalog deployment needs so Spark, Trino, DuckDB and PyIceberg can read
    /// the settled history straight from object storage — with this process in the
    /// metadata path only, never the data path.
    ///
    /// A deployment already on a REST catalogue needs no façade: point engines at
    /// the endpoint it already has.
    ///
    /// **Unauthenticated, both of them.** This crate has no business deciding what
    /// kind of authentication a deployment uses, and the library hands back a
    /// tonic service and an axum router to wrap in your own interceptor, TLS and
    /// tracing. The CLI binds them bare, so bind them to a loopback address or a
    /// trusted network — never to a public one.
    Serve {
        /// Address to bind Flight SQL to.
        #[arg(long, default_value = "127.0.0.1:50051", value_name = "ADDR")]
        addr: String,
        /// Also serve the read-only Iceberg REST façade here.
        #[arg(long, value_name = "ADDR")]
        catalog_addr: Option<String>,
        /// Concurrent Flight SQL requests. Additional requests fail immediately.
        #[arg(long, default_value = "16")]
        max_concurrent: std::num::NonZeroUsize,
        /// Deadline per Flight SQL request, including streaming.
        #[arg(long, default_value = "120")]
        timeout_secs: std::num::NonZeroU64,
        /// Shared tracked DataFusion execution memory in MiB.
        #[arg(long, default_value = "512")]
        memory_mib: std::num::NonZeroUsize,
    },

    /// Count mappings due in this namespace without running a sweep.
    RetentionPreview {
        /// Full calendar years after the collection year.
        #[arg(long)]
        years: u32,
    },

    /// Show the erasure audit trail.
    ///
    /// Reads all tables in the configured privacy.registry_namespace (default: default).
    ///
    /// `--since`/`--until` and `--trigger` are what turn it into evidence for a
    /// period: a bare row cap answers "what happened lately", and an auditor asks
    /// "what happened in Q3" and "show me that the retention sweep runs".
    Erasures {
        /// Most rows to show, newest first.
        #[arg(long, default_value_t = 50, value_name = "N")]
        limit: i64,
        /// Only erasures at or after this instant (RFC 3339).
        #[arg(long, value_name = "INSTANT")]
        since: Option<String>,
        /// Only erasures strictly before this instant (RFC 3339).
        ///
        /// Half-open with `--since`, so consecutive periods tile without
        /// reporting the row on the boundary twice.
        #[arg(long, value_name = "INSTANT")]
        until: Option<String>,
        /// Only one duty: `request` for Article 17, `retention` for § 60 Abs. 6.
        #[arg(long, value_name = "TRIGGER")]
        trigger: Option<String>,
    },

    /// Destroy a table: every partition, the catalogue entry and the data files.
    ///
    /// The only operation in the crate that deletes stored readings. There is no
    /// recovery path, so the name has to be given twice.
    Purge {
        /// The table to destroy.
        #[arg(long, value_name = "NAME")]
        table: String,
        /// The same name again.
        #[arg(long, value_name = "NAME")]
        confirm: String,
    },
}

/// Run the CLI, returning a process exit code.
///
/// Errors are rendered to stderr rather than returned: a `Result` from `main`
/// prints the `Debug` form, which for this crate's error type is a struct dump
/// rather than the message written for a human.
pub fn main() -> ExitCode {
    let cli = Cli::parse();
    install_tracing(&cli.log);

    let runtime = match tokio::runtime::Runtime::new() {
        Ok(runtime) => runtime,
        Err(e) => {
            eprintln!("meterstore: cannot start the async runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    match runtime.block_on(run(&cli)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("meterstore: {e}");
            ExitCode::from(exit_code(&e))
        }
    }
}

/// `EX_TEMPFAIL`: failed, and worth trying again.
const EX_TEMPFAIL: u8 = 75;

/// The process exit code for a failed command.
///
/// A retryable failure is one a supervisor should try again on, and a distinct
/// code is how a shell script tells the two apart without matching on the
/// message. It follows [`Error::is_retryable`] exactly, so a boundary move
/// raised under the query engine exits 75 like a lost connection does.
fn exit_code(e: &Error) -> u8 {
    match e.is_retryable() {
        true => EX_TEMPFAIL,
        false => 1,
    }
}

/// Install a subscriber, unless the embedding process already did.
///
/// A library must never do this; a binary is the process, so it may. `try_init`
/// rather than `init` so the CLI running inside a test harness that already set
/// one is not a panic.
fn install_tracing(filter: &str) {
    use tracing_subscriber::EnvFilter;
    let _ = tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_new(filter).unwrap_or_else(|_| EnvFilter::new("info")))
        .with_writer(std::io::stderr)
        .try_init();
}

impl Cli {
    /// Run this invocation.
    ///
    /// Public so the commands can be driven against a real deployment from a
    /// test rather than only through a process — the alternative is a binary
    /// whose behaviour nothing checks, which for the one surface an operator
    /// reaches for during an incident is the wrong trade.
    ///
    /// [`main`] is this plus argument parsing, a tracing subscriber and the
    /// mapping from an error to an exit code.
    pub async fn run(&self) -> Result<()> {
        run(self).await
    }
}

/// Dispatch one invocation.
async fn run(cli: &Cli) -> Result<()> {
    match &cli.command {
        Command::Init { force } => init(&cli.config, *force),
        Command::Check => check(&cli.config),
        Command::Create => create(cli).await,
        Command::Status => status(cli).await,
        Command::Archive { table, max_windows } => {
            archive(cli, table.as_deref(), *max_windows).await
        }
        Command::Maintain {
            interval,
            expire_snapshots,
            expire_mappings_after_years,
            retention_reason,
            retention_actor,
        } => {
            maintain(
                cli,
                interval,
                *expire_snapshots,
                *expire_mappings_after_years,
                retention_reason.as_deref(),
                retention_actor.as_deref(),
            )
            .await
        }
        Command::ReassertWatermark { table } => reassert_watermark(cli, table.as_deref()).await,
        Command::Query {
            sql,
            historical,
            operational,
        } => query(cli, sql, *historical, *operational).await,
        Command::Completeness {
            table,
            from,
            to,
            month,
            sparte,
            seen_since,
            malo,
            melo,
            obis,
            gaps_only,
        } => {
            completeness(
                cli,
                table.as_deref(),
                Period {
                    from: from.as_deref(),
                    to: to.as_deref(),
                    month: month.as_deref(),
                    sparte,
                },
                seen_since.as_deref(),
                Narrowing {
                    malo: malo.as_deref(),
                    melo: melo.as_deref(),
                    obis: obis.as_deref(),
                },
                *gaps_only,
            )
            .await
        }
        Command::Export {
            malo,
            output,
            table,
            from,
            to,
            obis,
            known_at,
            scope,
        } => {
            export(
                cli,
                malo,
                output,
                table.as_deref(),
                [from.as_deref(), to.as_deref(), known_at.as_deref()],
                obis.as_deref(),
                scope,
            )
            .await
        }
        Command::Explain { sql } => explain(cli, sql).await,
        Command::Snapshots { table } => snapshots(cli, table.as_deref()).await,
        Command::Audit { table, column } => audit(cli, table.as_deref(), column.as_deref()).await,
        Command::Serve {
            addr,
            catalog_addr,
            max_concurrent,
            timeout_secs,
            memory_mib,
        } => {
            let bytes = memory_mib
                .get()
                .checked_mul(1024 * 1024)
                .ok_or_else(|| Error::config("Flight SQL memory limit overflows bytes"))?;
            serve(
                cli,
                addr,
                catalog_addr.as_deref(),
                max_concurrent.get(),
                std::time::Duration::from_secs(timeout_secs.get()),
                bytes,
            )
            .await
        }
        Command::RetentionPreview { years } => {
            let catalog = load(cli).await?;
            let cutoff = crate::Retention::CalendarYears(*years).cutoff(Timestamp::now());
            render::mapping_expiry(&catalog.preview_mapping_expiry(cutoff).await?, cli.format)
        }
        Command::Erasures {
            limit,
            since,
            until,
            trigger,
        } => {
            erasures(
                cli,
                *limit,
                since.as_deref(),
                until.as_deref(),
                trigger.as_deref(),
            )
            .await
        }
        Command::Purge { table, confirm } => purge(cli, table, confirm).await,
    }
}

/// The starter configuration [`Command::Init`] writes.
const TEMPLATE: &str = include_str!("template.toml");

fn init(path: &std::path::Path, force: bool) -> Result<()> {
    if path.exists() && !force {
        return Err(Error::config(format!(
            "{} already exists; pass --force to overwrite it",
            path.display()
        )));
    }
    std::fs::write(path, TEMPLATE)
        .map_err(|e| Error::config(format!("cannot write {}: {e}", path.display())))?;
    println!("wrote {}", path.display());
    println!("edit it, then run `meterstore check`");
    Ok(())
}

fn check(path: &std::path::Path) -> Result<()> {
    let settings = Settings::from_path(path)?;
    let tables = settings.validate_all()?;

    use crate::settings::CatalogKind;
    let hot = crate::tls::transport(&settings.hot.url)?;
    let cold = match settings.cold.catalog {
        CatalogKind::Sql => crate::tls::transport(&settings.cold.uri)?,
        CatalogKind::Rest if settings.cold.ca_file.is_some() => "HTTPS (private CA bundle)",
        CatalogKind::Rest => "HTTPS (platform trust)",
        CatalogKind::S3Tables => "AWS SDK transport",
        CatalogKind::None => "none: PostgreSQL alone, nothing archives",
    };
    println!("{}: valid", path.display());
    println!("  hot: {hot}\n  catalog: {cold}");
    for table in &tables {
        println!(
            "  {} — {} model, settlement lag {}, archival step {}",
            table.name(),
            match table.time_model().has_interval_end() {
                true => "interval",
                false => "point",
            },
            fmt_duration(table.settlement_lag()),
            fmt_duration(table.archival_step()),
        );
    }
    Ok(())
}

async fn create(cli: &Cli) -> Result<()> {
    let catalog = load(cli).await?;
    for store in catalog.tables() {
        println!("{}: ready", store.table());
    }
    Ok(())
}

async fn status(cli: &Cli) -> Result<()> {
    let catalog = open(cli).await?;
    let now = Timestamp::now();

    let mut failures = Failures::default();
    let rows: Vec<TableStatus> = catalog
        .status(now)
        .await
        .into_iter()
        .filter_map(|(table, status)| failures.keep(&table, status))
        .collect();
    render::status(&rows, cli.format)?;

    // A non-zero exit is what a monitoring check reads, so an unhealthy table
    // has to reach it — and the message has to name the *actual* condition. The
    // two ways a table stops working fail differently and want different
    // responses, so reporting one as the other sends an operator to the wrong
    // place.
    let stranded: Vec<&TableStatus> = rows.iter().filter(|r| r.invariant_violations > 0).collect();
    if let Some(first) = stranded.first() {
        return Err(Error::InvariantViolated {
            table: names(&stranded),
            detail: format!(
                "{} row(s) sit below the watermark in PostgreSQL, where no query looks. \
                 Query results may be wrong",
                first.invariant_violations,
            ),
        });
    }

    // After the invariant, which is the one answer that must not be hidden.
    failures.finish()?;

    let starved: Vec<&TableStatus> = rows.iter().filter(|r| !r.healthy).collect();
    match starved.is_empty() {
        true => Ok(()),
        false => Err(Error::config(format!(
            "{} has no hot partition left that can hold a row written from now on, so \
             the next insert fails outright. Archival pre-creates them — check that \
             `meterstore maintain` is running",
            names(&starved),
        ))),
    }
}

/// The table names in a status list, for an error that has to name them.
fn names(rows: &[&TableStatus]) -> String {
    rows.iter()
        .map(|r| r.table.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

async fn archive(cli: &Cli, only: Option<&str>, max_windows: usize) -> Result<()> {
    let catalog = load(cli).await?;
    let now = Timestamp::now();

    let mut failures = Failures::default();
    let mut lines = Vec::new();
    for store in selected(&catalog, only)? {
        let outcomes = store.admin().archive(now, max_windows).await;
        if let Some(outcomes) = failures.keep(store.table(), outcomes) {
            lines.push(render::ArchiveLine::of(store.table(), &outcomes));
        }
    }
    render::archive(&lines, cli.format)?;
    failures.finish()
}

/// The tables a command could not answer for, while it goes on with the rest.
#[derive(Default)]
struct Failures(Vec<(String, Error)>);

impl Failures {
    /// The table's answer, or `None` with its error kept and named on stderr.
    fn keep<T>(&mut self, table: &str, answer: Result<T>) -> Option<T> {
        match answer {
            Ok(answer) => Some(answer),
            Err(e) => {
                eprintln!("meterstore: {table}: {e}");
                self.0.push((table.to_string(), e));
                None
            }
        }
    }

    /// The error the command exits with: one no retry fixes ahead of one a
    /// retry might, or a supervisor would keep retrying past it.
    fn finish(mut self) -> Result<()> {
        self.0.sort_by_key(|(_, e)| e.is_retryable());
        match self.0.into_iter().next() {
            None => Ok(()),
            Some((_, e)) => Err(e),
        }
    }
}

async fn maintain(
    cli: &Cli,
    interval: &str,
    expire_snapshots: bool,
    expire_mappings_after_years: Option<u32>,
    reason: Option<&str>,
    actor: Option<&str>,
) -> Result<()> {
    let every = crate::settings::parse_human_duration(interval)?;
    let policy = match (expire_mappings_after_years, reason, actor) {
        (None, None, None) => None,
        (Some(years), Some(reason), actor) => {
            let actor = actor.unwrap_or("meterstore maintain");
            crate::erasure::check_audit_context(reason, actor)?;
            Some((crate::Retention::CalendarYears(years), reason, actor))
        }
        _ => {
            return Err(Error::config(
                "mapping expiry requires --expire-mappings-after-years and --retention-reason together",
            ));
        }
    };
    let catalog = load(cli).await?;

    let mut maintenance = catalog
        .maintenance()
        .interval(every)
        .expire_snapshots(expire_snapshots);
    if let Some((policy, reason, actor)) = policy {
        if catalog.subject_registry().is_none() {
            return Err(Error::config(
                "mapping expiry needs a configured subject registry",
            ));
        }
        maintenance = maintenance.expire_mappings_after(policy, reason, actor);
    }
    let handle = maintenance.spawn();

    tracing::info!(
        interval = %interval,
        tables = catalog.len(),
        expire_mappings_after_years,
        "maintenance loop running; press ctrl-c to stop"
    );

    // The loop owns itself, so a signal has to reach it rather than the process
    // simply ending: `shutdown` lets the cycle in flight finish, which for a
    // cycle mid-archival is the difference between an orphaned partition and a
    // clean stop.
    stop_requested().await?;
    tracing::info!("stopping after the cycle in flight");
    handle.shutdown().await;
    Ok(())
}

/// Wait for an operator or a supervisor to ask for a stop.
///
/// Ctrl-C from a terminal, SIGTERM from systemd and every container runtime. The
/// second matters most: a process that ignores it is killed mid-cycle once the
/// grace period ends.
async fn stop_requested() -> Result<()> {
    let listening = |e| Error::Storage(format!("cannot listen for a stop signal: {e}"));
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate()).map_err(listening)?;
        tokio::select! {
            interrupted = tokio::signal::ctrl_c() => interrupted.map_err(listening),
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.map_err(listening)
}

async fn reassert_watermark(cli: &Cli, only: Option<&str>) -> Result<()> {
    let catalog = load(cli).await?;

    let mut lines = Vec::new();
    for store in selected(&catalog, only)? {
        // The boundary is read after the call, not before: on a table that
        // needed re-stamping the two are the same value by construction, and
        // reporting the one the table now states is what an operator came for.
        let restated = store.admin().reassert_watermark().await?;
        let watermark = store.watermark().await?;
        lines.push(render::ReassertLine {
            table: store.table().to_string(),
            restated,
            watermark,
        });
    }
    render::reassert_watermark(&lines, cli.format)
}

async fn query(cli: &Cli, sql: &str, historical: bool, operational: bool) -> Result<()> {
    let sql = read_sql(sql)?;
    let catalog = open(cli).await?;

    let mode = match (historical, operational) {
        (true, _) => Some(crate::ReadMode::Historical),
        (_, true) => Some(crate::ReadMode::Operational),
        _ => None,
    };

    let result = match mode {
        None => catalog.query(&sql).await?,
        Some(mode) => {
            // A read mode is a property of a store rather than of a statement, so
            // the single-table case is the only one that can honour it. Saying so
            // beats running the query against the wrong tiers.
            let store = single(&catalog)?;
            store.in_read_mode(mode).await?.query(&sql).await?
        }
    };
    render::query(&result, cli.format)
}

/// The range a `completeness` invocation reports on.
///
/// `--month` and `--from`/`--to` are the two spellings, and clap has already
/// refused both at once — so this is a parse rather than a precedence rule.
fn completeness_range(period: Period<'_>) -> Result<(Timestamp, Timestamp)> {
    let Period {
        from,
        to,
        month,
        sparte,
    } = period;
    if let Some(month) = month {
        let sparte: Sparte = sparte.parse().map_err(|e| {
            Error::config(format!(
                "--sparte {sparte:?}: {e} — expected one of {:?}",
                Sparte::CODES
            ))
        })?;
        let (year, month) = parse_year_month(month)?;
        return crate::planner::bilanzierungsmonat(year, month, sparte).ok_or_else(|| {
            Error::config(format!(
                "{year}-{month:02} is outside the years the calendar covers"
            ))
        });
    }
    let (Some(from), Some(to)) = (from, to) else {
        // clap enforces this, so reaching it means the argument declaration and
        // this function have drifted apart.
        return Err(Error::config(
            "completeness needs either --month or both --from and --to",
        ));
    };
    let (from, to) = (parse_instant("--from", from)?, parse_instant("--to", to)?);
    match from < to {
        true => Ok((from, to)),
        false => Err(Error::config(format!(
            "--from {from} is not before --to {to}; the range is half-open [from, to)"
        ))),
    }
}

/// `YYYY-MM`, the way a settlement period is named.
fn parse_year_month(text: &str) -> Result<(i16, i8)> {
    let bad = || {
        Error::config(format!(
            "--month {text:?} is not a settlement month; write it as YYYY-MM, for \
             example 2026-06"
        ))
    };
    let (year, month) = text.split_once('-').ok_or_else(bad)?;
    let year: i16 = year.parse().map_err(|_| bad())?;
    let month: i8 = month.parse().map_err(|_| bad())?;
    if !(1..=12).contains(&month) {
        return Err(bad());
    }
    Ok((year, month))
}

/// An RFC 3339 instant, naming the flag it came from.
fn parse_instant(flag: &str, text: &str) -> Result<Timestamp> {
    text.parse::<Timestamp>().map_err(|e| {
        Error::config(format!(
            "{flag} {text:?} is not an instant: {e}. Write it as RFC 3339, for \
             example 2026-06-01T00:00:00Z"
        ))
    })
}

/// The period a `completeness` invocation reports on.
///
/// A struct rather than four parameters: `--from`, `--to` and `--month` are one
/// decision spelled three ways, and three `Option<&str>` passed positionally are
/// an invitation to transpose two that mean different things.
#[derive(Debug, Clone, Copy)]
struct Period<'a> {
    from: Option<&'a str>,
    to: Option<&'a str>,
    month: Option<&'a str>,
    sparte: &'a str,
}

/// What a `completeness` invocation reports **about**.
///
/// Transposing these is silent: a MaLo-ID in the OBIS slot narrows to nothing
/// and the report comes back empty, which reads as "everything is fine".
#[derive(Debug, Clone, Copy, Default)]
struct Narrowing<'a> {
    malo: Option<&'a str>,
    melo: Option<&'a str>,
    obis: Option<&'a str>,
}

async fn completeness(
    cli: &Cli,
    only: Option<&str>,
    period: Period<'_>,
    seen_since: Option<&str>,
    narrowing: Narrowing<'_>,
    gaps_only: bool,
) -> Result<()> {
    let (from, to) = completeness_range(period)?;
    // A duration before the range rather than an absolute instant: the roster
    // window is stated relative to the period being checked, and `--month`
    // leaves the caller with no start date to subtract from.
    let roster = match seen_since {
        None => None,
        Some(text) => {
            let window = crate::settings::parse_human_duration(text)?;
            // A roster drawn from the range itself can only hold channels the
            // range already reports, so it finds nothing — and "no silent
            // channels" is exactly what a zero window would appear to say.
            if window <= jiff::SignedDuration::ZERO {
                return Err(Error::config(format!(
                    "--seen-since {text:?} is not a window before the range. A roster \
                     drawn from the range itself can only hold channels the range \
                     already reports, so it would find nothing and read as \
                     \"nothing went silent\""
                )));
            }
            Some(from - window)
        }
    };

    let catalog = open(cli).await?;
    let mut rows = Vec::new();
    for store in selected(&catalog, only)? {
        let mut query = store.completeness(from, to);
        if let Some(since) = roster {
            query = query.seen_since(since);
        }
        // Narrowed in the scan rather than in the printed result: filtering the
        // output would still have computed the whole portfolio to answer a
        // question about one meter.
        if let Some(malo) = narrowing.malo {
            query = query.malo(malo)?;
        }
        if let Some(melo) = narrowing.melo {
            query = query.melo(melo)?;
        }
        if let Some(obis) = narrowing.obis {
            query = query.obis(obis)?;
        }
        for row in query.await? {
            if gaps_only && !row.needs_attention() {
                continue;
            }
            rows.push((store.table().to_string(), row));
        }
    }
    render::completeness(&rows, from, to, cli.format)
}

/// The file kinds `export` writes, named by the output's extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExportFile {
    Parquet,
    Csv,
}

impl ExportFile {
    fn of(path: &std::path::Path) -> Result<Self> {
        match path.extension().and_then(|e| e.to_str()) {
            Some(e) if e.eq_ignore_ascii_case("parquet") => Ok(Self::Parquet),
            Some(e) if e.eq_ignore_ascii_case("csv") => Ok(Self::Csv),
            _ => Err(Error::config(format!(
                "--output {} names no format this export writes. End it in .parquet \
                 (exact decimal types) or .csv (exact text under a header)",
                path.display()
            ))),
        }
    }
}

async fn export(
    cli: &Cli,
    malo: &str,
    output: &std::path::Path,
    only: Option<&str>,
    [from, to, known_at]: [Option<&str>; 3],
    obis: Option<&str>,
    scope: &[String],
) -> Result<()> {
    // Everything that can be refused without a connection is refused first.
    let kind = ExportFile::of(output)?;
    let from = from.map(|t| parse_instant("--from", t)).transpose()?;
    let to = to.map(|t| parse_instant("--to", t)).transpose()?;
    let known_at = known_at
        .map(|t| parse_instant("--known-at", t))
        .transpose()?;
    let scope = scope
        .iter()
        .map(|s| {
            s.split_once('=').ok_or_else(|| {
                Error::config(format!(
                    "--scope takes COLUMN=VALUE, and {s:?} has no \"=\""
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let catalog = open(cli).await?;
    let mut store = match selected(&catalog, only)?.as_slice() {
        [store] => (*store).clone(),
        several => {
            return Err(Error::config(format!(
                "this deployment configures {} tables; name the one to export with --table",
                several.len()
            )));
        }
    };
    for (column, value) in scope {
        store = store.scoped(column, value).await?;
    }
    let store = match known_at {
        Some(at) => store.as_known_at(at).await?,
        None => store,
    };
    let mut query = store.series(malo)?;
    if let Some(obis) = obis {
        query = query.obis(obis)?;
    }
    if let Some(from) = from {
        query = query.since(from);
    }
    if let Some(to) = to {
        query = query.until(to);
    }
    let result = query.export().await?;

    let mut partial = output.as_os_str().to_owned();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    let file = std::fs::File::create(&partial)
        .map_err(|e| Error::config(format!("cannot write {}: {e}", partial.display())))?;
    let written = match kind {
        ExportFile::Parquet => result.write_parquet(std::io::BufWriter::new(file)),
        ExportFile::Csv => result.write_csv(std::io::BufWriter::new(file)),
    };
    if let Err(e) = written {
        let _ = std::fs::remove_file(&partial);
        return Err(e);
    }
    std::fs::rename(&partial, output).map_err(|e| {
        Error::config(format!(
            "cannot move {} to {}: {e}",
            partial.display(),
            output.display()
        ))
    })?;
    render::export(&result, malo, output, cli.format)
}

async fn explain(cli: &Cli, sql: &str) -> Result<()> {
    let sql = read_sql(sql)?;
    let catalog = open(cli).await?;
    let described = catalog.describe(&sql).await?;
    render::describe(&described, cli.format)
}

async fn snapshots(cli: &Cli, only: Option<&str>) -> Result<()> {
    let catalog = open(cli).await?;
    let mut rows = Vec::new();
    for store in selected(&catalog, only)? {
        for snapshot in store.admin().snapshots().await? {
            rows.push((store.table().to_string(), snapshot));
        }
    }
    render::snapshots(&rows, cli.format)
}

async fn audit(cli: &Cli, only: Option<&str>, column: Option<&str>) -> Result<()> {
    let catalog = open(cli).await?;
    let mut rows = Vec::new();
    for store in selected(&catalog, only)? {
        let found = match column {
            Some(name) => vec![store.admin().audit_attribute_column(name).await?],
            None => store.admin().audit_attribute_columns().await?,
        };
        rows.extend(found.into_iter().map(|a| (store.table().to_string(), a)));
    }
    render::audit(&rows, cli.format)
}

/// The tables a `--table` flag selects, or all of them.
///
/// Resolved through the catalog, so the **resolved** name works too: `readings`
/// and `readings_versions` are the two relations of one table, and an operator
/// reading a query has the first in front of them. A name that matches neither is
/// an error naming what is configured, rather than a run that quietly does
/// nothing — which on `archive` would read exactly like "nothing was due".
fn selected<'a>(
    catalog: &'a crate::MeterCatalog,
    only: Option<&str>,
) -> Result<Vec<&'a crate::MeterStore>> {
    let Some(name) = only else {
        return Ok(catalog.tables().collect());
    };
    catalog.table(name).map(|store| vec![store]).ok_or_else(|| {
        Error::config(format!(
            "no table named {name:?} is configured; this deployment has {}",
            catalog
                .tables()
                .map(crate::MeterStore::table)
                .collect::<Vec<_>>()
                .join(", "),
        ))
    })
}

async fn serve(
    cli: &Cli,
    addr: &str,
    catalog_addr: Option<&str>,
    concurrent: usize,
    deadline: std::time::Duration,
    bytes: usize,
) -> Result<()> {
    use crate::serve::FlightSqlServer;

    let deployment = Settings::from_path(&cli.config)?.connect().await?;
    let facade = match (&deployment.cold, catalog_addr) {
        (Some(tier), _) => Some(tier.catalog_facade()),
        (None, Some(_)) => {
            return Err(Error::config(
                "--catalog serves the Iceberg tables, and [cold] catalog = \"none\" has none",
            ));
        }
        (None, None) => None,
    };
    let catalog = deployment.open().await?;

    let flight_addr = bind_address(addr)?;
    tracing::warn!(
        "served without authentication; bind to a trusted network only, and put \
         your own TLS and authentication in front of it"
    );

    let server = FlightSqlServer::new(catalog).with_limits(concurrent, deadline, bytes)?;
    tracing::info!(addr = %flight_addr, concurrent, ?deadline, bytes, "serving Flight SQL");
    // Retain the shutdown state even when Ctrl-C arrives before a listener
    // starts polling. Cancel query workers before draining the transport.
    let (signal, mut stop) = tokio::sync::watch::channel(false);
    let cancel = server.clone();
    tokio::spawn(async move {
        if let Err(error) = stop_requested().await {
            tracing::error!(%error, "shutting down: a stop could not be waited for");
        }
        tracing::info!("shutting down");
        cancel.shutdown();
        signal.send_replace(true);
    });
    let mut flight_stop = stop.clone();
    let flight = tonic::transport::Server::builder()
        .add_service(server.into_service())
        .serve_with_shutdown(flight_addr, async move {
            let _ = flight_stop.changed().await;
        });

    let (Some(catalog_addr), Some(facade)) = (catalog_addr, facade) else {
        return flight
            .await
            .map_err(|e| Error::Storage(format!("Flight SQL server: {e}")));
    };

    let rest_addr = bind_address(catalog_addr)?;
    let listener = tokio::net::TcpListener::bind(rest_addr)
        .await
        .map_err(|e| Error::config(format!("cannot bind {rest_addr}: {e}")))?;
    tracing::info!(addr = %rest_addr, "serving the read-only Iceberg REST facade");
    let rest = axum::serve(listener, facade.router()).with_graceful_shutdown(async move {
        let _ = stop.changed().await;
    });

    // Both, and the first failure ends the process. A server still answering
    // metadata while its query surface is down is worse than one that stopped,
    // because a client cannot tell the difference from the outside.
    tokio::try_join!(
        async {
            flight
                .await
                .map_err(|e| Error::Storage(format!("Flight SQL server: {e}")))
        },
        async {
            rest.await
                .map_err(|e| Error::Storage(format!("catalog facade: {e}")))
        },
    )?;
    Ok(())
}

/// Parse an address to bind, naming the shape rather than the parse error alone.
fn bind_address(addr: &str) -> Result<std::net::SocketAddr> {
    addr.parse().map_err(|e| {
        Error::config(format!(
            "{addr:?} is not an address to bind: {e}. Write it as host:port, for \
             example 127.0.0.1:50051"
        ))
    })
}

/// Read the catalog's registry once across all its tables.
async fn erasures(
    cli: &Cli,
    limit: i64,
    since: Option<&str>,
    until: Option<&str>,
    trigger: Option<&str>,
) -> Result<()> {
    if limit <= 0 {
        return Err(Error::config(format!(
            "--limit is a row count and must be positive; got {limit}"
        )));
    }
    let mut query = crate::ErasureQuery::new().limit(limit);
    if let Some(text) = since {
        query = query.since(parse_instant("--since", text)?);
    }
    if let Some(text) = until {
        query = query.until(parse_instant("--until", text)?);
    }
    if let Some(text) = trigger {
        query = query.trigger(text.parse()?);
    }

    let catalog = open(cli).await?;
    if catalog.subject_registry().is_none() {
        return Err(Error::config(
            "this deployment has no subject registry — no table declares a \
             subject_column and the database holds no subject map — so there is \
             nothing to erase or to report. See the privacy documentation",
        ));
    }
    render::erasures(&catalog.erasures(&query).await?, cli.format)
}

async fn purge(cli: &Cli, table: &str, confirm: &str) -> Result<()> {
    Settings::from_path(&cli.config)?
        .connect()
        .await?
        .purge_table(table, confirm)
        .await?;
    println!("{table}: destroyed");
    Ok(())
}

/// Open the deployment the configuration file describes.
///
/// Always a catalog, even for one table: the subcommands all iterate, and a
/// single-table deployment is a catalog of one rather than a different shape.
/// Every declared table, **creating nothing** — what a verb that only reads
/// opens, so it runs no DDL and works on a read-only role.
async fn open(cli: &Cli) -> Result<crate::MeterCatalog> {
    Settings::from_path(&cli.config)?
        .connect()
        .await?
        .open()
        .await
}

/// Every declared table, created where missing — the verbs that write.
async fn load(cli: &Cli) -> Result<crate::MeterCatalog> {
    Settings::from_path(&cli.config)?
        .connect()
        .await?
        .catalog()
        .await
}

/// The one store, for a subcommand that cannot mean several.
fn single(catalog: &crate::MeterCatalog) -> Result<&crate::MeterStore> {
    let mut tables = catalog.tables();
    match (tables.next(), tables.next()) {
        (Some(one), None) => Ok(one),
        _ => Err(Error::config(
            "--historical and --operational select which tiers one table is read \
             from, and this configuration declares several. Query them one at a \
             time, or drop the flag and read both tiers",
        )),
    }
}

/// A statement, or standard input when it is `-`.
fn read_sql(sql: &str) -> Result<String> {
    if sql != "-" {
        return Ok(sql.to_string());
    }
    use std::io::Read;
    let mut text = String::new();
    std::io::stdin()
        .read_to_string(&mut text)
        .map_err(|e| Error::config(format!("cannot read the statement from stdin: {e}")))?;
    Ok(text)
}

/// A duration the way the configuration file spells it.
fn fmt_duration(d: jiff::SignedDuration) -> String {
    crate::settings::format_human_duration(d)
}

#[cfg(test)]
mod tests {
    use crate::ts;
    #[test]
    fn the_exit_code_says_whether_a_retry_helps() {
        use datafusion::common::DataFusionError as Df;
        let moved = Error::BoundaryMoved {
            table: "readings".into(),
            detail: "reclaimed".into(),
        };
        assert_eq!(exit_code(&moved), EX_TEMPFAIL);
        // Raised under the engine, it keeps its meaning and its code.
        let through_engine = Error::from(Df::External(Box::new(Error::BoundaryMoved {
            table: "readings".into(),
            detail: "reclaimed".into(),
        })));
        assert_eq!(exit_code(&through_engine), EX_TEMPFAIL);
        let fault = Error::from(Df::External(Box::new(Error::InvariantViolated {
            table: "readings".into(),
            detail: "rows below the watermark".into(),
        })));
        assert_eq!(exit_code(&fault), 1);
        assert_eq!(exit_code(&Error::config("bad")), 1);
    }

    use super::*;
    use clap::CommandFactory;

    #[test]
    fn the_argument_parser_is_well_formed() {
        // clap's own consistency check: duplicate flags, a `conflicts_with`
        // naming an argument that does not exist, a subcommand with no about.
        // All of them are panics at first use rather than compile errors.
        Cli::command().debug_assert();
    }

    #[test]
    fn the_template_is_a_configuration_file_that_validates() {
        // `meterstore init` writing something `meterstore check` rejects would be
        // the worst possible first impression, and nothing else would catch it:
        // the template is an opaque string to the compiler.
        let settings = Settings::from_toml(
            &TEMPLATE.replace("${DATABASE_URL}", "postgresql://localhost/meterstore"),
        )
        .expect("the template parses");
        settings
            .validate_all()
            .expect("the template passes full validation");
    }

    #[test]
    fn a_missing_config_file_names_itself() {
        let err = check(std::path::Path::new("/nonexistent/meterstore.toml"))
            .expect_err("there is no such file");
        assert!(err.to_string().contains("meterstore.toml"), "{err}");
    }

    #[test]
    fn the_two_read_mode_flags_are_mutually_exclusive() {
        // Both would be a query over no tier at all, and clap refusing it is
        // better than picking one.
        let err = Cli::try_parse_from([
            "meterstore",
            "query",
            "SELECT 1",
            "--historical",
            "--operational",
        ])
        .expect_err("--historical and --operational contradict each other");
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);
    }

    #[test]
    fn the_facade_is_opt_in_and_flight_is_not() {
        // Flight SQL is the surface a client cannot assemble for itself, so it
        // has a default. The façade is only needed by a SQL-catalog deployment —
        // one already on a REST catalogue has an endpoint engines understand —
        // so binding a second port has to be asked for.
        let bare = Cli::try_parse_from(["meterstore", "serve"]).expect("no address needed");
        let Command::Serve {
            addr, catalog_addr, ..
        } = bare.command
        else {
            panic!("expected serve");
        };
        assert_eq!(addr, "127.0.0.1:50051");
        assert_eq!(catalog_addr, None);
        for flag in ["--max-concurrent", "--timeout-secs", "--memory-mib"] {
            assert!(Cli::try_parse_from(["meterstore", "serve", flag, "0"]).is_err());
        }

        // And the default is loopback. A public bind on an unauthenticated
        // surface has to be typed out.
        assert!(addr.starts_with("127.0.0.1:"));
    }

    #[test]
    fn an_address_that_is_not_one_says_what_a_bind_address_looks_like() {
        let err = bind_address("50051").expect_err("a port alone is not an address");
        assert!(err.to_string().contains("host:port"), "{err}");
        assert!(bind_address("0.0.0.0:50051").is_ok());
    }

    #[test]
    fn a_completeness_range_is_stated_once() {
        // `--month` and an explicit range are two spellings of the same thing,
        // and accepting both would leave a precedence rule for a reader to
        // guess at.
        let err = Cli::try_parse_from([
            "meterstore",
            "completeness",
            "--month",
            "2026-06",
            "--from",
            "2026-06-01T00:00:00Z",
        ])
        .expect_err("--month and --from contradict each other");
        assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);

        // Half a range is not a range: a missing `--to` would otherwise have to
        // default to something, and every candidate is wrong for some caller.
        assert!(
            Cli::try_parse_from([
                "meterstore",
                "completeness",
                "--from",
                "2026-06-01T00:00:00Z",
            ])
            .is_err(),
            "--from alone does not describe a period"
        );

        // And one of the two has to be given.
        assert!(
            Cli::try_parse_from(["meterstore", "completeness"]).is_err(),
            "a report with no period is a full-table scan nobody asked for"
        );
    }

    #[test]
    fn an_explicit_range_needs_no_month_despite_the_sparte_default() {
        // `--sparte` has a default, and a defaulted argument is "present" as far
        // as some of clap's relations are concerned. If `requires = "month"`
        // fired on the default, the `--from`/`--to` spelling would be
        // unreachable from a shell — which the unit tests calling
        // `completeness_range` directly would never notice.
        let parsed = Cli::try_parse_from([
            "meterstore",
            "completeness",
            "--from",
            "2026-06-01T00:00:00Z",
            "--to",
            "2026-07-01T00:00:00Z",
        ])
        .expect("an explicit range is a complete invocation");
        let Command::Completeness { month, sparte, .. } = parsed.command else {
            panic!("expected completeness");
        };
        assert_eq!(month, None);
        assert_eq!(sparte, "STROM");

        // And `--month` alone, likewise.
        assert!(Cli::try_parse_from(["meterstore", "completeness", "--month", "2026-06"]).is_ok());
    }

    /// A period naming a settlement month.
    fn month_of<'a>(month: &'a str, sparte: &'static str) -> Period<'a> {
        Period {
            from: None,
            to: None,
            month: Some(month),
            sparte,
        }
    }

    /// A period stated as two instants.
    fn between<'a>(from: &'a str, to: &'a str) -> Period<'a> {
        Period {
            from: Some(from),
            to: Some(to),
            month: None,
            sparte: "STROM",
        }
    }

    #[test]
    fn a_settlement_month_is_cut_where_the_commodity_balances() {
        // The market names a period "Juni 2026"; the store has to turn that into
        // an instant, and the gas month is the same span six hours later. Both
        // ends move, so a gas month is a whole number of Gastage rather than a
        // calendar month shifted at one end.
        let (from, to) = completeness_range(month_of("2026-06", "STROM")).unwrap();
        assert_eq!(from, ts("2026-05-31T22:00Z"));
        assert_eq!(to, ts("2026-06-30T22:00Z"));

        let (gas_from, gas_to) = completeness_range(month_of("2026-06", "GAS")).unwrap();
        assert_eq!(gas_from, ts("2026-06-01T04:00Z"));
        assert_eq!(gas_to, ts("2026-07-01T04:00Z"));
        assert_eq!(gas_from - from, jiff::SignedDuration::from_hours(6));
    }

    #[test]
    fn a_month_needs_a_month_number_that_exists() {
        // A month number is 1 through 12; a parser that only checked digits
        // would hand 13 on to the calendar.
        assert!(parse_year_month("2026-06").is_ok());
        for bad in [
            "2026-00",
            "2026-13",
            "2026-6-15",
            "2026",
            "-1-06",
            "20xx-06",
        ] {
            assert!(parse_year_month(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_period_that_is_not_one_says_what_it_should_look_like() {
        for (bad, wanted) in [
            ("2026-13", "YYYY-MM"),
            ("June 2026", "YYYY-MM"),
            ("2026", "YYYY-MM"),
        ] {
            let err = completeness_range(month_of(bad, "STROM"))
                .expect_err(bad)
                .to_string();
            assert!(err.contains(wanted), "{bad}: {err}");
        }

        let err = completeness_range(month_of("2026-06", "OEL"))
            .expect_err("there is no such commodity")
            .to_string();
        assert!(err.contains("--sparte"), "{err}");
    }

    #[test]
    fn an_explicit_range_must_run_forwards() {
        // Reversed, the report would come back empty and read as "nothing is
        // missing" — the one answer a completeness check must never give by
        // accident.
        let err = completeness_range(between("2026-06-30T00:00:00Z", "2026-06-01T00:00:00Z"))
            .expect_err("the range is half-open [from, to)")
            .to_string();
        assert!(err.contains("half-open"), "{err}");

        let ok =
            completeness_range(between("2026-06-01T00:00:00Z", "2026-07-01T00:00:00Z")).unwrap();
        assert_eq!(ok.0, ts("2026-06-01T00:00Z"));

        let err = completeness_range(between("yesterday", "today"))
            .expect_err("not an instant")
            .to_string();
        assert!(err.contains("RFC 3339"), "{err}");
    }

    #[test]
    fn purge_needs_the_name_twice() {
        assert!(
            Cli::try_parse_from(["meterstore", "purge", "--table", "readings_versions"]).is_err(),
            "there is no recovery path, so one mention is not enough"
        );
        assert!(
            Cli::try_parse_from([
                "meterstore",
                "purge",
                "--table",
                "readings_versions",
                "--confirm",
                "readings_versions",
            ])
            .is_ok()
        );
    }
}
