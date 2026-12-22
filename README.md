# MeterStore

MeterStore is a Rust library for German metering time series. Query recent readings in PostgreSQL and settled history in Apache Iceberg with one SQL statement.

[![CI](https://github.com/hupe1980/meterstore/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/meterstore/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

📖 **[Documentation](https://hupe1980.github.io/meterstore)** · [API reference](https://docs.rs/meterstore) · [Changelog](CHANGELOG.md)

> **Pre-1.0.** Releases can change the Rust API and SQL schema.

---

## How it works

```
  MeterInterval::from() ──────────────────────────────────▶

  │◀──── Iceberg (cold, settled) ────▶│
                                      │◀── Postgres (hot) ──▶│
  epoch                       tiering_watermark            now
```

The interval start determines its tier. Archival commits the readings and the
watermark in one Iceberg snapshot. PostgreSQL reclaims archived partitions
after the reader checks pass. Corrections append a new version, so a settlement
can be reproduced at the version or transaction time used for the original run.

[How tiering works →](https://hupe1980.github.io/meterstore/docs/architecture/)

## Quick start

Without writing a program:

```bash
cargo install meterstore --features cli

# Set DATABASE_URL to the PostgreSQL connection URL before validation.
meterstore init      # a commented starter configuration
meterstore check     # full validation — no database needed
meterstore create    # both tiers, every declared table
meterstore status    # boundary, lag, write runway, health
```

Use `meterstore query` for SQL, `meterstore completeness` to check coverage,
`meterstore export` to hand over a location's history as Parquet or CSV, and
`meterstore maintain` to run archival. [CLI reference](https://hupe1980.github.io/meterstore/docs/cli/).

As a library:

```bash
cargo add meterstore
```

```rust
use meterstore::prelude::*;

let deployment = Settings::from_path("meterstore.toml")?.connect().await?;
let store = deployment.store().await?;
```

Then write and read:

```rust
// Routes each interval to the tier that owns it.
store.append(&[stored_series]).await?;

// One statement, both tiers — with the boundary it was computed against.
let result = store.query(r#"
    SELECT balancing_day, obis_code, unit, SUM(value) AS quantity
    FROM readings
    WHERE malo_id = '41373559241'
      AND "from" >= '2025-01-01' AND "from" < '2026-01-01'
    GROUP BY 1, 2, 3 ORDER BY 1, 2, 3
"#).await?;

result.watermark();        // where cold ended and hot began
result.touched_hot_tier(); // whether PostgreSQL contributed
```

Use `require_single_tier(true)` to reject a batch that crosses the watermark.
`correct_if_current` publishes an authored value — a correction, or an
Ersatzwert filling a gap (`Version::ABSENT`) — only if every slot still holds
what its author reviewed, with the application's own rows in the same commit on
either tier. [Configure settlement ingestion](https://hupe1980.github.io/meterstore/docs/writing/#settlement-ingestion).

## Requirements

| | Version | Why |
|---|---|---|
| Rust | 1.95 | Minimum supported toolchain |
| PostgreSQL | **15 or later** | Integration-tested on 15 and 19 |
| `metering` | **0.40** | The public measurement types. Use `metering::jiff`, `metering::rust_decimal` and `metering::dec!`; MeterStore enables `serde` on neither |
| Apache Iceberg | format v2 | [Deliberately not v3](https://hupe1980.github.io/meterstore/docs/architecture/#format-version) |

The default features support SQL and REST Iceberg catalogs. Enable `s3tables`
for AWS S3 Tables or the matching `object-store-*` feature for cloud storage.

PostgreSQL provisioning needs `CREATE` on the schema and permission to install
`btree_gist` when integrity constraints are enabled. Unified reads need
`INSERT` and `DELETE` on `meterstore_pins`. Connections default to `verify-full`.
Set `max_pin_age` above the longest query duration.
[Deployment requirements](https://hupe1980.github.io/meterstore/docs/getting-started/#requirements).

## Relationship to `metering`

[`metering`](https://crates.io/crates/metering) defines measurement types,
calendars, units and validation. MeterStore persists those types and adds
delivery provenance, correction versions, transaction-time reads and tiering.

## Rehearse a settlement

From a checkout with Docker running, run `just rehearse`. The rehearsal uses
disposable PostgreSQL databases and local Iceberg files. It checks a replay,
a correction after archival, both registry layouts, a lost archive lease,
restore failures and a stalled Flight SQL consumer. It also checks both
PostgreSQL pools and the HTTPS catalogue against a disposable certificate
authority. Run `meterstore check` to see the configured
[transport policy](https://hupe1980.github.io/meterstore/docs/configuration/#encrypted-connections)
without opening a connection.

The two tenant totals are **12 and 30**. Each tenant is missing one interval,
so the period is incomplete even though the populated slot sums to 42.
[Read the operating procedure](https://hupe1980.github.io/meterstore/docs/operations/#settlement-rehearsal).

## Documentation

| | |
|---|---|
| [Getting started](https://hupe1980.github.io/meterstore/docs/getting-started/) | Requirements, install, a store over both tiers |
| [Architecture](https://hupe1980.github.io/meterstore/docs/architecture/) | The watermark, the invariant, crash-safe archival |
| [Storage model](https://hupe1980.github.io/meterstore/docs/storage-model/) | Columns, the merge key, identity vs attribute, constraints |
| [Writing readings](https://hupe1980.github.io/meterstore/docs/writing/) | Routed writes, corrections, application rows in the same transaction |
| [Querying](https://hupe1980.github.io/meterstore/docs/querying/) | SQL across tiers, provenance, typed series, location export |
| [Reproducibility](https://hupe1980.github.io/meterstore/docs/reproducibility/) | Settlement reruns on two independent time axes |
| [Completeness](https://hupe1980.github.io/meterstore/docs/completeness/) | DST- and Gastag-aware gaps per channel and per day, including silent channels |
| [Operations](https://hupe1980.github.io/meterstore/docs/operations/) | Scheduling, locks, system tables, metrics, failure matrix |
| [The CLI](https://hupe1980.github.io/meterstore/docs/cli/) | `meterstore` — check, create, status, archive, maintain, query, export, serve, preview retention |
| [External engines](https://hupe1980.github.io/meterstore/docs/interop/) | Resolve versions in Spark, Trino and DuckDB |
| [Privacy and retention](https://hupe1980.github.io/meterstore/docs/privacy/) | Registry namespaces, mapping expiry and audit history |
| [Configuration](https://hupe1980.github.io/meterstore/docs/configuration/) | TOML over the same validated types; PostgreSQL alone with `catalog = "none"` |

## Status

**1175 tests** cover version resolution, concurrency, recovery, transport and
tenant isolation. Integration tests exercise PostgreSQL 15 and 19, Iceberg,
DuckDB, PyIceberg and Flight SQL.

## Tenant privacy

When tenants share PostgreSQL registry tables, set `[privacy] registry_namespace`
or call `SubjectRegistry::with_namespace` for each tenant. The same natural ID
can have independent mappings, suppressions and erasure histories. A dedicated
schema can use the default namespace. Give each registry its own catalog and
retention schedule. Pass clones of one configured `SubjectRegistry` to the
table builders in that catalog. Settings does this automatically.

Run `meterstore retention-preview --years 3` to count eligible mappings by
collection year in this namespace. The preview changes no mappings.
The retention sweep removes the subject mapping. Readings retain `malo_id`
and may still identify a person. See [privacy and retention](https://hupe1980.github.io/meterstore/docs/privacy/).

## Security

Report vulnerabilities privately, never as a public issue. [SECURITY.md](SECURITY.md)
names the channel, the supported versions and the page stating each boundary.

## Development

Requires a Rust toolchain and, for integration tests, a running Docker daemon.

```bash
just            # list all recipes
just dev        # format + unit tests (no Docker)
just test       # full suite
just check      # everything CI runs
just cli status # run the command-line tool from source
just site       # serve the documentation site
```

The integration tests share a PostgreSQL container and use a separate database per test.
`just deps` checks the dependency graph for incompatible copies of core storage
types. The Iceberg SQL catalog uses SQLx 0.8 alongside the hot tier’s private
SQLx 0.9 pool.

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your
option. Part of the [mako](https://github.com/hupe1980/mako) platform.
