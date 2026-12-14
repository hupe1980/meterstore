+++
title = "MeterStore"
description = "MeterStore is a Rust library for German metering time series. Query recent readings in PostgreSQL and settled history in Apache Iceberg with one SQL statement."
template = "index.html"
sort_by = "weight"
+++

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

## How do I keep tenant erasure histories separate?

Set `privacy.registry_namespace` per tenant in shared PostgreSQL tables.
A dedicated schema can use the default namespace. Preview eligible mappings
with `meterstore retention-preview --years 3`. Expiry leaves the location
identifier in each reading. [Configure tenant privacy](@/docs/privacy.md#tenants-sharing-a-registry)
