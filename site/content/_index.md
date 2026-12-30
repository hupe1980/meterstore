+++
title = "MeterStore"
description = "MeterStore is a Rust library for German metering time series. Query recent readings in PostgreSQL and settled history in Apache Iceberg with one SQL statement."
template = "index.html"
sort_by = "weight"
+++

## What is MeterStore for?

Storing and settling interval and register readings of electricity, gas, heat and
water in the German market. It keeps every MSCONS correction version, counts gaps
by the DST-aware calendar and the Gastag, and reproduces a past settlement. It
runs inside your Rust application or as a command-line tool.
[Get started](@/docs/getting-started.md)

## Which registers and units can I store?

Every unit an OBIS code names: active and reactive energy (kWh, kvarh), maximum
demand (kW, kvar), gas and water volume (m³), and the gas Brennwert and
Zustandszahl. The code decides the unit, so kvarh under `1-0:3.8.0` cannot be
stored as kWh and slip into an energy total.
[Units and OBIS codes](@/docs/storage-model.md#the-quantity-column-carries-no-unit-in-its-name)

## How does one SQL query read both tiers?

MeterStore splits the time range at the watermark. The `readings` view resolves
corrections before aggregation. This query totals one market location by
settlement day, OBIS channel and unit.

```sql
SELECT balancing_day, obis_code, unit, SUM(value) AS quantity
FROM readings
WHERE malo_id = '41373559241'
  AND balancing_day BETWEEN DATE '2025-01-01' AND DATE '2025-12-31'
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3
```

[Query from Rust or SQL](@/docs/querying.md) ·
[Resolve versions in DuckDB or PyIceberg](@/docs/interop.md)

## How do I reproduce a settlement?

Pin the Iceberg snapshot and version ceiling for archived data. For a result
that spans both tiers, use a transaction-time cutoff to see what the store
knew at that instant. [Reproduce a settlement](@/docs/reproducibility.md)

## How does my application's row commit with the readings?

Pass it as an `ApplicationStatement` to `append_with` or
`correct_if_current_with`. It runs in the write's PostgreSQL transaction, so the
audit row and the readings commit together or not at all, and it can read what
the write did from `meterstore_written`. Below the watermark the store records
an intent and settles it after a crash. A retried correction returns
`Duplicate`. [Commit application rows](@/docs/writing.md#application-rows)

## How do I publish an Ersatzwert without overwriting a later measurement?

Pass it to `correct_if_current` with the version the slot held when you formed
it — `Version::ABSENT` for a gap. A measurement that arrived in between refuses
the write; one that arrives afterwards supersedes it, because the store ranks
the substitute directly above what it replaced. [Publish substitutes](@/docs/writing.md#substitutes)

## Which write failures should I retry?

Those for which `err.is_retryable()` is true: a declined lock, a serialization
conflict, a lost connection. Repeating a write at the same version is safe even
when its outcome is unknown, because rows already stored insert nothing and run
no statement again.
A refused delivery or a refused application statement (`StatementFailed`) fails
the same way every time. [Errors and retries](@/docs/operations.md#errors-and-which-to-retry)

## Can I start without Iceberg?

Yes. With `catalog = "none"` everything except archival runs on PostgreSQL
alone. Name a warehouse later and archival starts. [Choose a catalogue](@/docs/configuration.md#catalogue)

## How do I hand a customer their history?

`meterstore export <malo> --output history.parquet` writes the resolved
intervals with unit, quality code, version and knowledge cut, confined to the
caller's tenant. CSV works the same way. [Export a location](@/docs/querying.md#export)

## How do I keep tenant erasure histories separate?

Set `privacy.registry_namespace` per tenant in shared PostgreSQL tables. Each
namespace has its own mappings, suppressions and audit trail. [Configure tenant privacy](@/docs/privacy.md#tenants-sharing-a-registry)
