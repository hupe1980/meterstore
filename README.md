# MeterStore

MeterStore is a Rust library and command-line tool for German metering time series. It keeps recent readings in PostgreSQL and settled history in Apache Iceberg, and one SQL statement reads both.

[![CI](https://github.com/hupe1980/meterstore/actions/workflows/ci.yml/badge.svg)](https://github.com/hupe1980/meterstore/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/meterstore.svg)](https://crates.io/crates/meterstore)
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
      -- 2025 in Berlin: a bare date would be midnight UTC, an hour late
      AND "from" >= '2024-12-31T23:00:00Z' AND "from" < '2025-12-31T23:00:00Z'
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
| `metering` | **0.42** | The public measurement types. Use `metering::jiff`, `metering::rust_decimal` and `metering::dec!`; MeterStore enables `serde` on neither |
| Apache Iceberg | format v2 | [Deliberately not v3](https://hupe1980.github.io/meterstore/docs/architecture/#format-version) |

The default features support SQL and REST Iceberg catalogs. Enable `s3tables`
for AWS S3 Tables or the matching `object-store-*` feature for cloud storage.

PostgreSQL provisioning needs `CREATE` on the schema and permission to install
`btree_gist` when integrity constraints are enabled. Unified reads need
`SELECT`, `INSERT` and `DELETE` on `meterstore_pins`, `USAGE` on its sequence and
`SELECT` on `meterstore_reclaimed`. Connections default to `verify-full`.
Set `max_pin_age` above the longest query duration.
[Deployment requirements](https://hupe1980.github.io/meterstore/docs/getting-started/#requirements).

## Relationship to `metering`

[`metering`](https://crates.io/crates/metering) defines measurement types,
calendars, units and validation. MeterStore persists those types and adds
delivery provenance, correction versions, transaction-time reads and tiering.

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
| [External engines](https://hupe1980.github.io/meterstore/docs/interop/) | Resolve versions in DuckDB, PyIceberg, Spark and Trino; Flight SQL |
| [Privacy and retention](https://hupe1980.github.io/meterstore/docs/privacy/) | Registry namespaces, mapping expiry and audit history |
| [Configuration](https://hupe1980.github.io/meterstore/docs/configuration/) | TOML over the same validated types; PostgreSQL alone with `catalog = "none"` |

## Status

**1219 tests** cover version resolution, concurrency, recovery, transport and
tenant isolation. Integration tests exercise PostgreSQL 15 and 19, Iceberg,
DuckDB, PyIceberg and Flight SQL; Spark and Trino are untested.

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
just rehearse   # a settlement with faults injected, on synthetic data
just site       # serve the documentation site
```

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your
option. Part of the [mako](https://github.com/hupe1980/mako) platform.
