//! The command-line tool, against a real deployment.
//!
//! The CLI is a thin front end and its parsing is unit-tested, but the two
//! things worth checking here cannot be: that the subcommands actually drive a
//! live store end to end, and that `status` **fails** when a table is unhealthy.
//! The second is the whole of its value to a monitoring check — a `status` that
//! always exits zero is a check that never fires.

#![cfg(all(feature = "testkit", feature = "cli"))]

use meterstore::cli::{Cli, Command, Format};

/// The deployment's subject registry, reached through the one table handle these
/// tests hold.
///
/// Tables sharing a registry namespace can share a mapping.
fn subjects(store: &meterstore::MeterStore) -> &meterstore::SubjectRegistry {
    store
        .subject_registry()
        .expect("this store was built with a registry")
}

/// A configuration file describing a real database and a real warehouse.
fn config_file(url: &str, warehouse: &std::path::Path) -> tempfile::NamedTempFile {
    use std::io::Write;
    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    write!(
        file,
        r#"
[hot]
url = "{url}"
max_connections = 4
ddl_lock_timeout = "2s"

[cold]
catalog = "sql"
uri = "{url}"
warehouse = "file://{}"
namespace = "metering"
file_target_bytes = 8388608
metadata_pool_max_connections = 2

[[tables]]
name = "readings_versions"

[tables.archival]
settlement_lag = "1d"
archival_step = "1d"
"#,
        warehouse.display(),
    )
    .expect("write");
    file
}

fn cli(config: &std::path::Path, command: Command) -> Cli {
    Cli {
        config: config.to_path_buf(),
        format: Format::Json,
        log: "off".to_string(),
        command,
    }
}

#[tokio::test]
async fn the_commands_drive_a_real_deployment() {
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());
    let path = file.path();

    // Validation needs no database at all, which is the point of having it
    // separate: a deployment checks its file in CI.
    cli(path, Command::Check).run().await.expect("check");

    cli(path, Command::Create).run().await.expect("create");

    // Before anything is archived, so there is no boundary to restate. That is a
    // clean run and not an error: an operator scheduling this beside their
    // maintenance must not have it fail on a table that has simply been quiet.
    cli(path, Command::ReassertWatermark { table: None })
        .run()
        .await
        .expect("a table with no boundary yet has nothing to restate");

    // A table created a moment ago has no partitions and no frontier to run out
    // of. Reporting that as degraded would make the very first status of every
    // new deployment an alarm.
    cli(path, Command::Status)
        .run()
        .await
        .expect("a freshly created table is healthy");

    // Nothing has been written, so this advances the boundary over an empty
    // stretch in one commit rather than one per day since the epoch.
    cli(
        path,
        Command::Archive {
            table: None,
            max_windows: 4,
        },
    )
    .run()
    .await
    .expect("archive");

    cli(path, Command::Snapshots { table: None })
        .run()
        .await
        .expect("the archival committed a snapshot to list");

    // Nothing declared, so nothing to check — and that is a clean run rather
    // than an error, since `audit` is what a deployment puts in a script.
    cli(
        path,
        Command::Audit {
            table: None,
            column: None,
        },
    )
    .run()
    .await
    .expect("audit over a table with no attribute columns");

    // A column that is not a declared attribute is refused, because a clean bill
    // for a column nobody checked is the worst answer available.
    for column in ["malo_id", "no_such_column"] {
        cli(
            path,
            Command::Audit {
                table: None,
                column: Some(column.to_string()),
            },
        )
        .run()
        .await
        .expect_err("only a declared attribute column can be audited");
    }

    cli(
        path,
        Command::Query {
            sql: "SELECT count(*) AS n FROM readings".to_string(),
            historical: false,
            operational: false,
        },
    )
    .run()
    .await
    .expect("query");

    cli(
        path,
        Command::Explain {
            sql: "SELECT malo_id, SUM(value) FROM readings GROUP BY 1".to_string(),
        },
    )
    .run()
    .await
    .expect("explain");

    // A settlement month, named the way the market names one. On an empty table
    // the report is empty, which is the honest answer: completeness reports on
    // the channels that exist, and `seen_since` is what finds the ones that do
    // not.
    cli(
        path,
        Command::Completeness {
            table: None,
            from: None,
            to: None,
            month: Some("2026-06".to_string()),
            sparte: "STROM".to_string(),
            seen_since: Some("30d".to_string()),
            malo: None,
            melo: None,
            obis: None,
            gaps_only: false,
        },
    )
    .run()
    .await
    .expect("completeness over a Bilanzierungsmonat");

    // And an explicit range, which is the other spelling.
    cli(
        path,
        Command::Completeness {
            table: Some("readings".to_string()),
            from: Some("2026-06-01T00:00:00Z".to_string()),
            to: Some("2026-07-01T00:00:00Z".to_string()),
            month: None,
            sparte: "STROM".to_string(),
            seen_since: None,
            // Narrowed in the scan: the report is about one meter's one channel.
            malo: Some("12345678905".to_string()),
            melo: Some("DE0001234567890123456789012345678".to_string()),
            obis: Some("1-0:1.29.0".to_string()),
            gaps_only: true,
        },
    )
    .run()
    .await
    .expect("completeness over an explicit range");
}

/// The same warehouse the configuration file points at, opened directly.
///
/// The CLI is the thing under test, so the assertions have to come from
/// somewhere it does not control.
async fn cold_tier(url: &str, warehouse: &std::path::Path) -> meterstore::cold::IcebergCold {
    use iceberg::{CatalogBuilder, NamespaceIdent};
    use iceberg_catalog_sql::{
        SQL_CATALOG_PROP_BIND_STYLE, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE,
        SqlBindStyle, SqlCatalogBuilder,
    };

    let catalog = SqlCatalogBuilder::default()
        .with_storage_factory(std::sync::Arc::new(iceberg::io::LocalFsStorageFactory))
        .load(
            "meterstore",
            std::collections::HashMap::from([
                (SQL_CATALOG_PROP_URI.to_string(), url.to_string()),
                (
                    SQL_CATALOG_PROP_WAREHOUSE.to_string(),
                    format!("file://{}", warehouse.display()),
                ),
                (
                    SQL_CATALOG_PROP_BIND_STYLE.to_string(),
                    SqlBindStyle::DollarNumeric.to_string(),
                ),
            ]),
        )
        .await
        .expect("sql catalog");

    meterstore::cold::IcebergCold::new(
        std::sync::Arc::new(catalog),
        NamespaceIdent::new("metering".to_string()),
        8 * 1024 * 1024,
    )
}

/// Commit the way an out-of-band compaction does: valid Iceberg, saying nothing
/// about tiering.
async fn foreign_commit(cold: &meterstore::cold::IcebergCold, table: &str) {
    use iceberg::transaction::{ApplyTransactionAction, Transaction};

    let loaded = cold.load(table).await.expect("load");
    let txn = Transaction::new(&loaded);
    txn.fast_append()
        .add_data_files(Vec::new())
        .set_snapshot_properties(std::collections::HashMap::from([(
            "engine".to_string(),
            "out-of-band-compaction".to_string(),
        )]))
        .apply(txn)
        .expect("apply")
        .commit(cold.catalog().as_ref())
        .await
        .expect("a foreign commit is a perfectly valid Iceberg commit");
}

#[tokio::test]
async fn reassert_watermark_puts_the_boundary_back_after_a_foreign_commit() {
    // This is the one step of the maintenance contract whose omission fails
    // *every* query on the table at once, and the person running out-of-band
    // compaction is writing a cron entry, not a Rust binary.
    use meterstore::tiering::store::ColdStore;

    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());
    let path = file.path();
    const TABLE: &str = "readings_versions";

    cli(path, Command::Create).run().await.expect("create");
    cli(
        path,
        Command::Archive {
            table: None,
            max_windows: 4,
        },
    )
    .run()
    .await
    .expect("archive");

    let cold = cold_tier(&url, warehouse.path()).await;
    let boundary_before = cold.watermark(TABLE).await.expect("watermark");

    foreign_commit(&cold, TABLE).await;
    // `snapshots` is newest first, and nothing else is committing here, so the
    // head of the list is the current snapshot.
    assert!(
        cold.snapshots(TABLE)
            .await
            .expect("snapshots")
            .first()
            .expect("at least one")
            .watermark
            .is_none(),
        "the foreign commit has to leave the current snapshot stating no boundary, \
         or there is nothing here to repair"
    );

    cli(path, Command::ReassertWatermark { table: None })
        .run()
        .await
        .expect("reassert");

    let after = cold.snapshots(TABLE).await.expect("snapshots");
    assert_eq!(
        after.first().expect("at least one").watermark,
        Some(boundary_before),
        "the current snapshot must state the boundary again, and the same one — \
         this republishes what the history already said and cannot move it"
    );

    // Idempotent, which is what makes it safe in a cron entry beside the
    // maintenance it follows.
    let before_count = after.len();
    cli(path, Command::ReassertWatermark { table: None })
        .run()
        .await
        .expect("reassert again");
    assert_eq!(
        cold.snapshots(TABLE).await.expect("snapshots").len(),
        before_count,
        "a second run must commit nothing"
    );
}

#[tokio::test]
async fn a_statement_that_will_not_plan_is_not_reported_as_retryable() {
    // The CLI turns a retryable failure into exit 75 so a supervisor tries
    // again. A typo in a query is not that, and looping on it forever is what
    // getting this backwards costs.
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());

    cli(file.path(), Command::Create)
        .run()
        .await
        .expect("create");

    let err = cli(
        file.path(),
        Command::Query {
            sql: "SELECT * FROM no_such_relation".to_string(),
            historical: false,
            operational: false,
        },
    )
    .run()
    .await
    .expect_err("there is no such relation");

    assert!(!err.is_retryable(), "{err:?}");
}

#[tokio::test]
async fn a_table_flag_takes_either_of_a_tables_two_names() {
    // A table registers two relations — `readings_versions` holds every version
    // and `readings` resolves them — and the one an operator has in front of
    // them, in a query, is the second. A `--table` that only accepted the
    // physical name would archive nothing and say nothing, which reads exactly
    // like "nothing was due".
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());
    let path = file.path();

    cli(path, Command::Create).run().await.expect("create");

    for name in ["readings_versions", "readings"] {
        cli(
            path,
            Command::Archive {
                table: Some(name.to_string()),
                max_windows: 1,
            },
        )
        .run()
        .await
        .unwrap_or_else(|e| panic!("--table {name} should select the table: {e}"));
    }

    // And a name that matches neither is an error naming what *is* configured,
    // not a silent no-op.
    let err = cli(
        path,
        Command::Archive {
            table: Some("esa_typ2".to_string()),
            max_windows: 1,
        },
    )
    .run()
    .await
    .expect_err("no such table");
    assert!(err.to_string().contains("readings_versions"), "{err}");
}

#[tokio::test]
async fn purge_needs_the_table_named_twice() {
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());

    cli(file.path(), Command::Create)
        .run()
        .await
        .expect("create");

    let err = cli(
        file.path(),
        Command::Purge {
            table: "readings_versions".to_string(),
            confirm: "readings".to_string(),
        },
    )
    .run()
    .await
    .expect_err("the confirmation does not match, and there is no recovery path");
    assert!(err.to_string().contains("readings_versions"), "{err}");

    // The table is still there, which is the property the refusal exists for.
    cli(file.path(), Command::Status)
        .run()
        .await
        .expect("status");
}

#[tokio::test]
async fn an_interrupted_purge_is_finished_from_the_shell() {
    // The cold half is destroyed first. A run that stops there leaves a table
    // no store can open, and the command that finishes it must not need one.
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());
    cli(file.path(), Command::Create)
        .run()
        .await
        .expect("create");
    let deployment = meterstore::Settings::from_path(file.path())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let cold = deployment.cold.as_ref().expect("a warehouse").cold();
    meterstore::ColdStore::purge_table(cold.as_ref(), "readings_versions")
        .await
        .expect("the cold half");

    // By the resolved name, which is the one an operator sees in SQL.
    cli(
        file.path(),
        Command::Purge {
            table: "readings".to_string(),
            confirm: "readings_versions".to_string(),
        },
    )
    .run()
    .await
    .expect("the rest of it");
    let left: bool = sqlx::query_scalar("SELECT to_regclass('readings_versions') IS NOT NULL")
        .fetch_one(&crate::fixture_pool(&url))
        .await
        .unwrap();
    assert!(!left, "the hot half is still there");
}

/// A configuration whose table declares a `subject_column`, so the deployment
/// carries a subject registry.
fn config_with_subjects(url: &str, warehouse: &std::path::Path) -> tempfile::NamedTempFile {
    use std::io::Write;
    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    write!(
        file,
        r#"
[hot]
url = "{url}"
max_connections = 4

[cold]
catalog = "sql"
uri = "{url}"
warehouse = "file://{}"
namespace = "metering"
file_target_bytes = 8388608
metadata_pool_max_connections = 2

[privacy]
registry_namespace = "tenant-a"

[[tables]]
name = "readings_versions"
subject_column = "subject_ref"

[tables.archival]
settlement_lag = "1d"
archival_step = "1d"
"#,
        warehouse.display(),
    )
    .expect("write");
    file
}

#[tokio::test]
async fn the_erasure_trail_is_readable_from_the_shell() {
    // "We deleted it" is not evidence, and the trail is what a regulator asks
    // for — from a shell, which is where an auditor's question arrives.
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_with_subjects(&url, warehouse.path());
    let path = file.path();

    cli(path, Command::Create).run().await.expect("create");

    // An empty trail is a fact, not an error: a deployment that has had no
    // Article 17 request has erased nothing.
    cli(
        path,
        Command::Erasures {
            limit: 50,
            since: None,
            until: None,
            trigger: None,
        },
    )
    .run()
    .await
    .expect("an empty trail reports as empty");

    // Erase through the library — which is the only door, see `no meterstore
    // erase` — and read it back through the shell.
    let deployment = meterstore::Settings::from_path(path)
        .expect("settings")
        .connect()
        .await
        .expect("connect");
    let catalog = deployment.catalog().await.expect("catalog");
    let store = catalog.table("readings_versions").expect("table");
    assert_eq!(subjects(store).namespace(), "tenant-a");
    let subject = subjects(store)
        .register(
            "12345678905",
            crate::ts("2026-07-20T00:00Z"),
            metering::series::interval::Sparte::Strom,
        )
        .await
        .expect("register");
    subjects(store)
        .erase(
            &subject,
            "DSAR-2026-0042",
            "privacy-team",
            crate::ts("2026-08-31T09:00Z"),
        )
        .await
        .expect("erase");

    cli(
        path,
        Command::Erasures {
            limit: 50,
            since: None,
            until: None,
            trigger: None,
        },
    )
    .run()
    .await
    .expect("the trail now holds a row");

    // Narrowed the way an auditor narrows it: a period and a duty. Both are
    // parsed here rather than reaching PostgreSQL as text.
    cli(
        path,
        Command::Erasures {
            limit: 50,
            since: Some("2026-08-01T00:00:00Z".to_string()),
            until: Some("2026-09-01T00:00:00Z".to_string()),
            trigger: Some("request".to_string()),
        },
    )
    .run()
    .await
    .expect("a period and a duty");

    // A row count that is not one is refused at the call rather than reaching
    // PostgreSQL as a negative LIMIT.
    let err = cli(
        path,
        Command::Erasures {
            limit: 0,
            since: None,
            until: None,
            trigger: None,
        },
    )
    .run()
    .await
    .expect_err("a limit is a row count");
    assert!(err.to_string().contains("--limit"), "{err}");

    // And the flags that cannot mean anything say so, rather than reporting an
    // empty trail — which would read as "nothing was erased".
    for (since, until, trigger) in [
        (Some("last tuesday"), None, None),
        (None, None, Some("sweep")),
        (
            Some("2026-10-01T00:00:00Z"),
            Some("2026-07-01T00:00:00Z"),
            None,
        ),
    ] {
        let err = cli(
            path,
            Command::Erasures {
                limit: 50,
                since: since.map(str::to_string),
                until: until.map(str::to_string),
                trigger: trigger.map(str::to_string),
            },
        )
        .run()
        .await
        .expect_err("{since:?} {until:?} {trigger:?} should be refused");
        assert!(!err.to_string().is_empty());
    }
}

#[tokio::test]
async fn asking_for_erasures_where_no_subject_is_declared_says_so() {
    // The commonest configuration has no subject column at all. An empty list
    // there would read as "nothing has been erased", which is true and useless:
    // the deployment holds no mapping to erase in the first place.
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());

    cli(file.path(), Command::Create)
        .run()
        .await
        .expect("create");

    let err = cli(
        file.path(),
        Command::Erasures {
            limit: 10,
            since: None,
            until: None,
            trigger: None,
        },
    )
    .run()
    .await
    .expect_err("no subject column is declared");
    assert!(err.to_string().contains("subject_column"), "{err}");
}

#[tokio::test]
async fn a_reading_verb_creates_nothing() {
    // A query, a status check or a server opens what exists: it runs no DDL,
    // so it works on a role that may only read, and a deployment nobody has
    // created yet is told how to create it rather than created by a query.
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());

    let err = cli(file.path(), Command::Status)
        .run()
        .await
        .expect_err("nothing exists yet");
    assert!(err.to_string().contains("meterstore create"), "{err}");

    let pool = sqlx::PgPool::connect(&url).await.expect("connect");
    let hot_table: bool = sqlx::query_scalar("SELECT to_regclass('readings_versions') IS NOT NULL")
        .fetch_one(&pool)
        .await
        .expect("lookup");
    assert!(!hot_table, "a reading verb created the hot table");

    cli(file.path(), Command::Create)
        .run()
        .await
        .expect("create");
    cli(file.path(), Command::Status)
        .run()
        .await
        .expect("now it reads");
}

#[tokio::test]
async fn mapping_expiry_preview_is_an_aggregate_and_the_schedule_requires_a_reason() {
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .unwrap();
    let warehouse = tempfile::tempdir().unwrap();
    let file = config_with_subjects(&url, warehouse.path());
    cli(file.path(), Command::Create).run().await.unwrap();
    let deployment = meterstore::Settings::from_path(file.path())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let registry = deployment.registry.unwrap();
    let subject = registry
        .register_in_epoch("private-customer", 2018)
        .await
        .unwrap();
    let run = |args: &[&str]| {
        std::process::Command::new(env!("CARGO_BIN_EXE_meterstore"))
            .arg("--config")
            .arg(file.path())
            .args(args)
            .output()
            .unwrap()
    };
    let output = run(&["--format", "json", "retention-preview", "--years", "3"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(!text.contains("private-customer") && !text.contains(subject.as_str()));
    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["namespace"], "tenant-a");
    assert_eq!(value["mappings"], 1);
    assert_eq!(value["epochs"]["2018"], 1);
    assert!(value["cutoff"].is_string());
    assert!(registry.resolve(&subject).await.unwrap().is_some());
    let refused = run(&["maintain", "--expire-mappings-after-years", "3", "--help"]);
    assert!(refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stdout).contains("--retention-reason"));
    use clap::Parser;
    assert!(
        Cli::try_parse_from([
            "meterstore",
            "maintain",
            "--expire-mappings-after-years",
            "3"
        ])
        .is_err()
    );
    assert!(
        Cli::try_parse_from([
            "meterstore",
            "maintain",
            "--expire-mappings-after-years",
            "3",
            "--retention-reason",
            "policy-1"
        ])
        .is_ok()
    );
}

#[tokio::test]
async fn export_writes_a_locations_history_to_the_named_file() {
    // The shell is where a final customer's request lands [MsbG § 61 Abs. 1].
    // The file's kind follows its extension; anything else is refused before a
    // connection is opened, and a refused export leaves nothing behind.
    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());
    let path = file.path();
    cli(path, Command::Create).run().await.expect("create");
    // An archival cycle moves the boundary to the settlement lag and creates
    // the partitions ahead of it that today's readings land in.
    cli(
        path,
        Command::Archive {
            table: None,
            max_windows: 4,
        },
    )
    .run()
    .await
    .expect("archive");

    let now = jiff::Timestamp::now().as_second();
    let today = jiff::Timestamp::from_second(now - now.rem_euclid(86_400)).expect("today");
    let mut day = meterstore::testkit::MeteringWorkload::new(today)
        .seed(0xE7)
        .malo_ids(1)
        .days(1)
        .generate()
        .expect("workload");
    for delivery in &mut day {
        // The workload records a day when it ends, and an export answers as of now.
        delivery.recorded_at = jiff::Timestamp::now();
    }
    let malo = day[0].series.malo_id.to_string();
    let deployment = meterstore::Settings::from_path(path)
        .expect("settings")
        .connect()
        .await
        .expect("connect");
    let catalog = deployment.catalog().await.expect("catalog");
    catalog
        .table("readings_versions")
        .expect("table")
        .append(&day)
        .await
        .expect("append");

    let out = tempfile::tempdir().expect("output dir");
    let export = |output: std::path::PathBuf| Command::Export {
        malo: malo.clone(),
        output,
        table: None,
        from: None,
        to: None,
        obis: None,
        known_at: None,
        scope: Vec::new(),
    };

    let csv = out.path().join("history.csv");
    cli(path, export(csv.clone())).run().await.expect("csv");
    let text = std::fs::read_to_string(&csv).expect("read csv");
    let mut lines = text.lines();
    assert_eq!(
        lines.next(),
        Some(
            "malo_id,melo_id,obis_code,sparte,from,to,value,unit,resolution,quality,\
             source_kind,source_detail,version,recorded_at,known_at"
        )
    );
    assert_eq!(lines.count(), 96, "one row per quarter hour of the day");

    let parquet = out.path().join("history.parquet");
    cli(path, export(parquet.clone()))
        .run()
        .await
        .expect("parquet");
    assert!(std::fs::metadata(&parquet).expect("parquet written").len() > 0);

    let json = out.path().join("history.json");
    let err = cli(path, export(json.clone()))
        .run()
        .await
        .expect_err("a format the export does not write");
    assert!(err.to_string().contains(".parquet"), "{err}");
    let left: Vec<_> = std::fs::read_dir(out.path())
        .expect("list")
        .map(|e| e.expect("entry").file_name())
        .collect();
    assert_eq!(
        left.len(),
        2,
        "no partial or refused file is left: {left:?}"
    );
}

/// systemd and every container runtime stop a process with SIGTERM and kill it
/// when the grace period ends, so ignoring it means dying in mid-cycle.
#[cfg(unix)]
#[tokio::test]
async fn maintain_stops_cleanly_on_sigterm() {
    use std::io::{BufRead, BufReader, Read};

    let url = meterstore::testkit::postgres::fresh_database()
        .await
        .expect("postgres");
    let warehouse = tempfile::tempdir().expect("temp warehouse");
    let file = config_file(&url, warehouse.path());
    cli(file.path(), Command::Create)
        .run()
        .await
        .expect("create");

    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_meterstore"))
        .args([
            "--config",
            file.path().to_str().unwrap(),
            "--log",
            "info",
            "maintain",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("the binary starts");
    let mut log = BufReader::new(child.stderr.take().expect("stderr"));
    let (code, text) = tokio::task::spawn_blocking(move || {
        let mut text = String::new();
        // The first line it logs is written with the loop already running.
        while !text.contains("maintenance") {
            assert!(log.read_line(&mut text).expect("log") > 0, "exited: {text}");
        }
        std::thread::sleep(std::time::Duration::from_millis(500));
        let sent = std::process::Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status()
            .expect("kill");
        assert!(sent.success());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let status = loop {
            if let Some(status) = child.try_wait().expect("wait") {
                break status;
            }
            if std::time::Instant::now() > deadline {
                child.kill().expect("kill");
                panic!("still running 30 s after SIGTERM: {text}");
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        };
        log.read_to_string(&mut text).expect("log");
        (status.code(), text)
    })
    .await
    .expect("join");
    assert_eq!(code, Some(0), "stopped by the signal, not after it: {text}");
    assert!(
        text.contains("stopping after the cycle in flight"),
        "{text}"
    );
}
