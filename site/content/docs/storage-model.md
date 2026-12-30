+++
title = "Storage model"
description = "The columns, units and merge key of stored meter readings: kWh, kvarh, kW and m³ under their OBIS codes, with every MSCONS version kept."
weight = 3

[extra]
seo_title = "Storage model: columns, units, merge key and MSCONS versions"
+++

## Physical columns

The Arrow and Iceberg encoding of a `MeasurementSeries` (`meterstore::delivery`)
plus the three things storage adds. Column names match `metering`'s field names.

| Column | Arrow | Iceberg | Source |
|---|---|---|---|
| `malo_id` | `Utf8` | `string` | 11-digit Marktlokation, check digit verified |
| `melo_id` | `Utf8`, nullable | `string` | 33-char Messlokation — **`NOT NULL` and part of the key** where the table [identifies a reading by it](#the-messlokation-may-be-part-of-the-identity) |
| `obis_code` | `Utf8` | `string` | Canonical form only |
| `sparte` | `Utf8` | `string` | `STROM`, `GAS`, `WAERME`, `WASSER` |
| `from` | `Timestamp(µs, UTC)` | `timestamptz` | Interval start, inclusive |
| `to` | `Timestamp(µs, UTC)` | `timestamptz` | Interval end — **stored, never derived** |
| `value` | `Decimal128(18,s)` | `decimal(18,s)` | The quantity at the table’s fixed scale (default 6) |
| `unit` | `Utf8` | `string` | `KWH`, `KVARH`, `KW`, `KVAR`, `M3`, `KWH_PER_M3` or `ONE` |
| `quality` | `Utf8` | `string` | `MEASURED`, `SUBSTITUTED`, … |
| `resolution` | `Utf8`, nullable | `string` | ISO 8601, e.g. `PT15M` |
| `source_kind` | `Utf8` | `string` | Filterable discriminant — the payload's own tag (`MSCONS`, …) |
| `source_detail` | `Utf8`, nullable | `string` | JSON variant payload |
| `provenance` | `Utf8`, nullable | `string` | JSON audit trail, [RFC 3339 timestamps](#json-columns) |
| `version` | `Decimal128(20,0)` | `decimal(20,0)` | MSCONS correction version |
| `version_scope` | `Utf8` | `string` | `<Marktpartner-ID>:<YYYY-MM>` — twenty-one characters, the **Bilanzierungsmonat**, cut at 06:00 for gas |
| `recorded_at` | `Timestamp(µs, UTC)` | `timestamptz` | Transaction time |
| `balancing_day` | `Date32` | `date` | The local day this reading is booked on |

`to` is the one column whose meaning depends on the table's **time model**: the
span's end on an interval table, null on a point one.

**Merge key:** `(malo_id, obis_code, from)` — plus `melo_id` on a table that
[identifies a reading by its Messlokation](#the-messlokation-may-be-part-of-the-identity),
plus any [identity columns](#identity-versus-attribute-columns) · **winner:**
`max(version)` within the same `version_scope`.

### Quantity precision

Choose `value_scale` when provisioning the table. At scale seven the smallest
positive quantity is 0.0000001 and up to eleven digits fit before the decimal
point. Trailing fractional zeros are insignificant. A nonzero eighth fractional
digit or an integer part outside that range yields an encoding error. The same
scale applies to the PostgreSQL column, the Arrow field and the Iceberg column.
Iceberg preserves scale during decimal type promotion. [Iceberg schema evolution](https://iceberg.apache.org/spec/#schema-evolution)

### `balancing_day` is derived, and stored anyway

The rule — Berlin calendar day for electricity, heat and water, the **Gastag**
(06:00 to 06:00 local) for gas — needs a zone conversion and a wall-clock six-hour
shift that SQL dialects spell differently, so it is applied once at write time for
engines reading the Iceberg files directly:

```sql
SELECT balancing_day, unit, SUM(value) FROM readings GROUP BY 1, 2;
```

Only the encoder sets it, from `metering`'s calendar. The column is `NOT NULL`
with no default, so a hand-written `INSERT` that omits it fails rather than
storing a wrong day.

### `source_kind` is the payload's own tag

`MeasurementSource` (in `meterstore::delivery`, with a frozen
`SCREAMING_SNAKE_CASE` spelling) is a data-carrying enum, so it takes two columns:
a discriminant that filters cheaply and a JSON payload that round-trips the
variant. The discriminant is **read off the serialised payload**, so the two
columns cannot disagree; renaming a variant moves both together, which is a
stored-data break the [stored-form corpus](#json-columns) refuses.

### Recording an energy-sharing allocation

For a share computed by `metering::allocation::sharing::allocate`, pass
`MeasurementSource::EnergySharing` to `MeasurementSeries::new`. SQL readers can
filter on `source_kind = 'ENERGY_SHARING'` and read the agreement from `source_detail`:

```json
{"ENERGY_SHARING":{"agreement_ref":"pool-7","agreement_version":"v2"}}
```

Supply a nonblank, opaque identifier and revision, and keep the immutable
agreement revision in the application: plant order, member lists, distribution
keys and rounding policy. An archived settlement output deserializes as
`metering::allocation::sharing::SharingAllocation`, which rejects totals that
disagree with their quarters.

To reproduce the allocation, rerun `allocate` with the agreement and the original
input: `collect_series()` reads each series, and `as_known_at` reads it as it was
known when the allocation ran.

When a revised agreement changes a share, append a correction
with the new revision. A read with `as_known_at` returns the agreement revision
that accompanied the value at that instant, including after archival. For a
range spanning several agreements, use `collect_deliveries()` to keep the
source of each winning delivery.

### Two JSON columns {#json-columns}

`source_detail` and `provenance` are the only columns holding serialised structure
rather than a scalar. Both are the `serde` output of `meterstore::delivery` — a
delivery's origin and its audit trail are process state, which `metering` does
not model — and every derive there states its spelling.

`source_detail` carries **nested** vocabularies — `AutoSubstitute` holds
`metering`'s `Method`, `SubstitutionReason` and VDE FNN `Procedure`,
`VirtualMeter` a `VirtualMeterKind` — so retagging one of those leaves
`source_kind` correct and only the payload stops decoding.

### A substitute names its procedure {#substitute-procedure}

A substitute formed by `metering`'s Strom chain carries the VDE FNN procedure
that formed it as its `MVE` id; what each id means, and the clause that defines
it, is `metering`'s
[`Procedure`](https://docs.rs/metering/latest/metering/vee/substitute/enum.Procedure.html).
Build the source from the slot rather than restating its fields, so the
procedure cannot be left behind:

```rust
let source = MeasurementSource::from(&filled.substitutes[0]);
```

A register reading formed after the Zählerstand chain (`substitute_readings`,
MVE016–MVE029) converts the same way, from its `ReadingSubstitute`. Every id
from MVE001 to MVE040 is stored as written, including those `metering` reads
from another Messwertverarbeiter but never forms, and a value calculated from
other registers carries the method `CALCULATED`.

```json
{"AUTO_SUBSTITUTE":{"method":"INTERPOLATION","procedure":"MVE008","reason":"COMMUNICATION_FAILURE"}}
```

The key is absent, and a JSON path reads `NULL`, where `metering` gives no
procedure: a gas substitute, which follows the MeteringCode chain, and an outage. To select every interpolated value in an external engine, filter
`source_kind = 'AUTO_SUBSTITUTE'` and the payload's `procedure`, for example
`json_extract_string(source_detail, '$.AUTO_SUBSTITUTE.procedure') = 'MVE008'` in
DuckDB.

`provenance` carries RFC 3339 timestamps, which is what lets an external engine
cast one straight out of the JSON:

```json
[{"occurred_at":"2026-03-01T00:00:00Z","event_type":"INGESTED","actor":"MSCONS","note":null}]
```

`delivery` formats that instant itself rather than through a date-time crate's
feature-gated `serde` impl: the on-disk shape is this crate's, whatever else the
build enables.

A typed read returns `Error::Decode` for an `AUTO_SUBSTITUTE` payload with an
unknown method or procedure code, a noncanonical resolution such as `PT60S`, or a
Marktpartner-ID that fails both check-digit procedures. External engines can
inspect the raw text.

### Codes are stored canonically, and only canonically

`sparte`, `unit`, `quality` and `resolution` hold exactly the string the domain
writes. `metering`'s `FromStr` is lenient (it accepts `WÄRME`), which is right at
ingest and wrong for `GROUP BY` keys, where two spellings are two rows. The hot
tier checks the canonical `CODES`; **Iceberg has no constraints**, so decoding
enforces the same rule and names the canonical spelling. A grid is whole minutes
dividing the hour, an hour, a day, a month or a year: `PT15M`, never `PT900S`;
`PT1M`, never `PT60S`.

### `to` is null on a point table

A **point** row — a Zählerstand — carries null, because an instant has no end,
and its `value` is the register's cumulative reading; the two shapes are never one
table ([Zählerstandsgänge](@/docs/writing.md)). An interval
table keeps `to` `NOT NULL` in its DDL, and the encoder refuses a null.

### `to` is stored, not computed

Deriving `end = start + 15 min` is wrong across a DST transition, and
`MeterInterval` makes it impossible by carrying both bounds. A 100-interval
autumn day survives archival with its irregular boundaries intact.

### An interval is as long as its declared grid

`resolution` defaults to the OBIS code's own grid, and completeness counts against
it. A write whose interval has another length than a declared `PT…` grid is
**refused**: a month stored as `PT15M` would report 2 879 missing quarter-hours.
Declare the delivery's grid with `MeasurementSeries::with_resolution`, or set
`resolution` to `None` for an irregular series, which completeness then reports
as not measurable. `P1D`, `P1M` and `P1Y` have no fixed length and are not
checked.

### The quantity column carries no unit in its name

Water is metered and settled in m³, and gas appears on both sides of the
Brennwert conversion, so `value`, `sparte` and `unit` are three core,
non-nullable columns and a mixed portfolio groups by the dimension it sums:

```sql
SELECT sparte, unit, SUM(value) FROM readings GROUP BY 1, 2;
```

The OBIS code decides both. A write whose code belongs to another commodity, or
counts in another unit, is **refused**, naming the right one: electricity under
`6-0:1.0.0`, or a gas volume `7-0:3.0.0` in kWh. Gas converted to energy has
its own codes, `7-20:99.33.17` with the Abrechnungsbrennwert and `7-10:99.33.17`
with the Bilanzierungsbrennwert [Codeliste der OBIS-Kennzahlen 2.5c § 2.3]. Where
a code names no unit, the commodity's measured or billing unit is accepted. The
rules are `metering`'s (`ObisCode::sparte`, `ObisCode::unit`,
`Sparte::measured_unit`, `Sparte::billing_unit`).

| `unit` | Counts | Example code |
|---|---|---|
| `KWH` | Active or thermal energy | `1-0:1.8.0`, `6-0:1.0.0` |
| `KVARH` | Reactive energy | `1-0:3.8.0` |
| `KW` | Active power maximum | `1-0:1.6.0` |
| `KVAR` | Reactive power maximum | `1-0:3.6.0` |
| `M3` | Gas or water volume | `7-0:3.0.0`, `8-0:1.0.0` |
| `KWH_PER_M3` | Gas Brennwert | `7-0:54.0.22` |
| `ONE` | Gas Zustandszahl | `7-0:52.0.22` |

A read is wider: a stored row whose unit fits its commodity or its code comes back
with the labels it carries.

Neither joins the merge key: a Marktlokation belongs to one commodity, and in the
key a correction spelling it differently would silently fail to supersede.
`sparte` also tells the read path **which calendar a row is balanced on**, so
`meter_balancing_day` and completeness are right for a mixed table. See
[the gas-day trap](@/docs/interop.md#the-gas-day-trap).

### The identifiers are parsed, not carried

`malo_id` is a `Utf8` column, but the *value* is `metering`'s `MaloId` on both
sides of the encoding: past the decoder, a transposed digit is simply a different
measuring point. So decoding parses, and a failure is an error rather than a
filtered row, which would understate a settlement. `melo_id` is checked
structurally; the Zählpunktbezeichnung has no check digit.

### Stored values are their vocabulary's own strings

Every enum is stored as its vocabulary's own string — `metering`'s code
(`SUBSTITUTED`) or `meterstore::delivery`'s frozen spelling (`MSCONS`) — never an
opaque integer. The data is self-describing to an external engine, and Parquet
dictionary encoding makes the size cost nil.

## Correction versioning

In MSCONS a correction **versions the value** rather than replacing it
`[MSCONS AHB 3.2 Kap. 5.1]`. The label is a timestamp in digits, so it ascends,
and the **sender** of the message assigns it — usually the Messstellenbetreiber.

- **Nothing is deleted or updated in place.** No tombstones, no equality deletes,
  no deletion vectors; MeterStore needs only Iceberg's `append`.
- **The domain supplies the sequence number.** `version` is meaningful to auditors
  and stable across re-ingestion.
- **Version scope is `(assigning market partner, month)`, and the month is the
  *interval's*.** Resolution partitions by scope. A scope keyed to the
  **delivery** month would give a July reading corrected in August two scopes,
  both rows would survive resolution, and every sum would be silently inflated.
  `VersionScope::for_interval` derives it from the interval, and encoding rejects
  a scope that does not cover its intervals.

### The month is the Bilanzierungsmonat, and gas cuts it at 06:00

It is a *local* month: an interval starting `2026-07-31T23:00Z` is already August
in Berlin. For gas it runs from 06:00 on the first to 06:00 on the next first, a
whole number of Gastage [EDI@Energy *Allgemeine Festlegungen* v6.1d, Kap. 3.1].
An interval at 02:00 local on 1 March belongs to *February's* gas scope.

So `VersionScope::for_interval` and `covers` take a `Sparte`:

```rust
let scope = VersionScope::for_interval("9900000000003", interval.from(), Sparte::Gas)?;
```

A gas Bilanzierungsmonat and a calendar month disagree by six hours at every
month boundary, and `covers` refuses whichever the store was not told to expect.

### The operator is parsed, not carried

The operator half of a scope is the **Marktpartner-ID** of the party that
assigned the version — thirteen digits, what MSCONS puts in `NAD+MS`, and the same identifier `MeasurementSource::Mscons` carries. The
constructors take `metering`'s `BdewCode`: a wrong-but-plausible operator is a
**different scope**, so its correction would never supersede and every sum would
be silently inflated. The stored column is a fixed twenty-one characters, with an
exact hot-table `CHECK` (`^[0-9]{13}:[0-9]{4}-(0[1-9]|1[0-2])$`).

The **check digit is enforced** — `BdewCode`'s rule: BDEW's procedure or GS1's,
because BDEW's *Identifikatoren in der Marktkommunikation* §2.3 admits GS1-issued
GLNs — so a transposed operator is refused when the scope is built.

## Identity versus attribute columns

Deployments carry columns the core schema does not — a tenant discriminator,
Bilanzkreis, grid area — and each is declared as one of two kinds:

```rust
TableConfig::new("readings_versions")
    .identity_column(Field::new("tenant", DataType::Utf8, false))   // joins the merge key
    .attribute_column(checked_column("bilanzkreis", ValueCheck::Eic(None), true))  // carries data
```

**Identity columns join the merge key.** Two rows differing in one are different
readings. A tenant discriminator belongs here: as an attribute, one tenant's
correction would silently supersede another's reading of the same measuring point.

**Attribute columns carry data.** A higher version may change them. Declare an
attribute with `assertion_column` when a change at the *same* version should
raise a conflict. A nullable settlement price is one example. It stays outside
the merge key, so a new price at a higher version still corrects the same reading.

The wrong choice raises no error, so it can be checked afterwards:
`store.admin().audit_attribute_column("tenant")` (or `meterstore audit`) counts
the merge keys for which the column takes more than one value. Corrections give a
handful; a misdeclared identity column gives a large share.

Identity columns must be non-nullable: a null cannot identify a reading, and in
SQL it does not compare equal to itself, so two such rows would never resolve
against each other.

The choice propagates to the storage schema, the hot primary key, the
`ON CONFLICT` target and the resolution view's `PARTITION BY`, which is why
`create_tables` is the single entry point.

Extra columns are `Utf8` only, and a declared name must be a plain identifier,
since identifiers cannot be parameterised. The **table** name is held to the same
rule and to at most 34 characters: PostgreSQL silently truncates identifiers at 63
bytes, and past 34 two derived constraint names on one partition
(`_YYYY_MM_DD_HHMM` plus `_one_operator`) would collide on the first write of a
new day. `build()` refuses it.

### Coded columns

An extra column whose values are a fixed vocabulary — an ingestion source, a
delivery status — can declare it:

```rust
.attribute_column(coded_column("ingest_source", &["MSCONS", "SMGW"], true))
```

```toml
extra_columns = [{ name = "ingest_source", values = ["MSCONS", "SMGW"] }]
```

Every write path checks the value before it is encoded, on both tiers.

That renders a `CHECK … IN (…)` on the hot table, like the built-in code columns,
so a value outside the set fails the write. The set rides in the field's Arrow
metadata, disturbing neither the type nor schema evolution.

### Checked columns

A column holding a market identifier can say so:

```rust
.attribute_column(checked_column("bilanzkreis", ValueCheck::Eic(Some(EicType::Party)), true))
.attribute_column(checked_column("bilanzierungsgebiet", ValueCheck::Eic(Some(EicType::Area)), true))
.attribute_column(checked_column("lieferant", ValueCheck::Bdew, true))
.attribute_column(checked_column("unterliegende_malo", ValueCheck::Malo, true))
```

```toml
extra_columns = [
  { name = "bilanzkreis",         check = "EIC:X" },
  { name = "bilanzierungsgebiet", check = "EIC:Y" },
  { name = "lieferant",           check = "BDEW" },
  { name = "unterliegende_malo",  check = "MALO" },
]
```

The write path parses every value with `metering`'s own type and stores its
**canonical spelling** — on an identity column, two spellings would be two
readings that never supersede each other.

**Each scheme stops somewhere, and it is not the same place.**

| `check` | Length | Shape | Arithmetic | Canonicalises |
|---|---|---|---|---|
| `EIC` | 16 | `0-9 A-Z -`, letter at 3, check character not `-` | **check character** | trim, uppercase |
| `EIC:X` … `EIC:A` | 16 | the same, with position 3 pinned to that object type | **check character** | trim, uppercase |
| `MALO` | 11 | digits, first not `0` | **check digit** | trim |
| `MELO` | 33 | 2 letters, 6 digits, 25 alphanumerics | none exists | trim, uppercase |
| `BDEW` | 13 | digits | BDEW's procedure, or GS1's | trim |

A Marktpartner-ID passes on either procedure (BDEW's Bildungsvorschrift §2.3
admits GS1-issued GLNs); one that passes on neither is refused. `MELO` has no
arithmetic but fixes the **casing**.

The hot table gets a `CHECK` for the *shape*, anchored on the stored form, so a
lower-case row from another writer is refused; the arithmetic is enforced only on
the write path, since no regular expression expresses a check digit. A row written
to PostgreSQL by something else gets the shape check and not the arithmetic.

`check` and `values` are mutually exclusive.

#### Which *kind* of EIC — `EIC:X` and the rest

A Bilanzkreis and a Bilanzierungsgebiet differ only at **position 3**, the
ENTSO-E object type: `X` a party, `Y` an area. A bare `check = "EIC"` column
accepts either, so a `Y` code in `bilanzkreis` would silently corrupt every MaBiS
grouping over it. `check = "EIC:X"` pins it, in the database constraint as well as
the write path:

```
EIC     ^[0-9A-Z-]{2}[A-Z][0-9A-Z-]{12}[0-9A-Z]$
EIC:X   ^[0-9A-Z-]{2}X[0-9A-Z-]{12}[0-9A-Z]$
```

The letters are ENTSO-E's list — `X` party, `Y` area, `Z` measurement point, `W`
resource object, `T` tie line, `V` location, `A` substation — and an unlisted one
such as `EIC:Q` is refused at declaration rather than degrading to bare `EIC`.

**Bare `EIC` stays tolerant**: `metering` parses an unlisted object type as `None`,
because the list is ENTSO-E's to extend. Where another, strict parser reads the
same codes,
[`eic_normalise` and `eic_object_type`](@/docs/querying.md#what-an-eic-names-is-a-query-not-a-constraint)
find the rows it would reject.

`eic_regelzone(code)` reads a Bilanzierungsgebiet's **Regelzone** off position 4 —
the grouping key of a MaBiS Summenzeitreihe.
[Querying →](@/docs/querying.md#the-other-stored-identifier)

### Changing a vocabulary

Edit the declaration and run `create_tables` (`meterstore create`). It brings
every check the store declares on the hot table to the declaration, the ones on
the built-in columns included, so an upgrade that knows a new unit or code needs
no SQL of yours either:

| Declaration | On an existing table |
|---|---|
| A code added | Admitted from then on |
| A code removed | Refused from then on; rows that carry it stay, and still read |
| `values` or `check` added to a column | The check is added |
| `values` or `check` removed | The check is dropped |

No stored row is read or changed, and a table whose checks already match is not
locked. A change needs a brief exclusive lock and gives up after
`ddl_lock_timeout` with a retryable error. PostgreSQL shows a replaced check as
`NOT VALID`: it holds for every row written since, and partitions created later
carry it validated.

Until `create_tables` has run, a write the table's old check refuses fails with a
configuration error naming the check and `create_tables`.

A check you add yourself is left alone. Avoid the names `<column>_known` and
`<column>_shape` for a declared column; those belong to the store.

## The Messlokation may be part of the identity

A **Marktlokation** may be measured by more than one **Messlokation** — a
Mehrfamilienhaus split into sub-measurements, an Einliegerwohnung with its own
meter.

| | Lastgang (`TimeModel::Interval`) | Zählerstandsgang (`TimeModel::Point`) |
|---|---|---|
| What a row is | the market location's load in a span | **a meter's** register reading at an instant |
| `melo_id` | labels the row | *names* it |
| In the merge key | no, by default | **yes**, by default |

A load profile belongs to the market location, one channel however many meters
produce it; keyed on the Messlokation, a correction against a re-registered meter
would fail to supersede. A register belongs to the *meter*: keyed on the market
location, two meters' readings collide — a differing pair is refused as a restated
version, an agreeing pair (two new meters at zero) as a second Messlokation.

```rust
TableConfig::new("meter_reads_versions").time_model(TimeModel::Point)
TableConfig::new("readings_versions").identify_by_melo(true)   // or pin it either way
```

A sub-metering deployment may want the wider key on a Lastgang too. In the key, `melo_id` is `NOT NULL`, a delivery naming none is refused, and a
session can be [scoped](@/docs/querying.md#confining-a-session) to one
Messlokation. Out of it, both tiers still **compare** the column on a redelivery
and refuse a second Messlokation under an existing reading, naming
`identify_by_melo`.

## A tenant is not a market participant

Easy to conflate, with a financial consequence:

| | Answers | Where it lives |
|---|---|---|
| **Tenant** | *Whose installation this is.* An account, a customer of a service bureau, an isolation boundary. Opaque to MeterStore. | A deployment-declared identity column |
| **Operator** | *Who assigned this version.* A 13-digit BDEW/DVGW Marktpartner-ID (`metering::ids::BdewCode`), and half of the scope a version is comparable within. | `version_scope` |

Neither determines the other: a supplier takes deliveries from every grid
operator it has customers behind. The tenant joins the merge key and the operator
must not — it makes two versions comparable rather than identifying the reading,
and in the key it would turn a corrected reading into two readings.

## The constraints that stop a wrong number

The merge key plus `version` is a primary key, and it is not the whole guard: two
rows for one channel at one version must differ in `from`, and two ranges that
differ in `from` can still *overlap*. A delivery carrying one hour as
`00:00–01:00` **and** the quarter-hours inside it leaves five rows standing where
four belong, and every aggregate over them double-counts.

Each hot partition therefore carries two `EXCLUDE USING gist` constraints:

1. **No overlapping intervals within one version.** Scoped to a version, because a
   correction *is* a higher version covering the same span: comparing across
   versions would refuse the one write the model is built around. The equality
   columns are read from the parent's actual primary key, so a tenant-extended key
   produces a tenant-*scoped* exclusion rather than one that rejects another
   tenant's reading.

   Rows at *different* versions may overlap. A **partial** re-grid leaves two
   winners covering one span, which nothing at the write can see; it surfaces as
   `surplus` in [completeness](@/docs/completeness.md). So does a span that
   reaches past its archival window and overlaps a row of the next: the rule
   holds within a window, in either tier.
2. **One operator per reading.** Two operators for one reading give two
   incomparable scopes, resolution picks a winner in each, and **both** survive
   into the resolved view. The realistic cause is a caller passing a forwarding
   party's MP-ID where the version's sender belongs.

Iceberg cannot carry a constraint, and `append` routes a below-watermark interval
straight there, so `append` checks both rules itself before the cold write. It
reads only the windows being written, so the cost is proportional to the
correction rather than to the history.

Both need `btree_gist`, which ships in contrib and is created on demand.
`PostgresHot::integrity_constraints(false)` turns them off; do that with a
measurement in hand, because what is left is *detection* rather than refusal:

- An **overlap** shows up as `surplus` in [completeness](@/docs/completeness.md),
  and typed reads that fold intervals refuse it.
- A **duplicated scope** reaches the typed reads, which refuse to fold two values
  at one instant and raise `InvariantViolated`.
- Neither covers a `SUM` written in SQL. That will simply be twice the truth.

## Cold-tier layout

```text
warehouse/<namespace>/readings_versions/
  metadata/
  data/tenant=9900000000003/from_month=2026-03/data-<random>-0.parquet
```

| Choice | Value | Why |
|---|---|---|
| Partition spec | `identity(<identity columns>)`, then `month(from)` | An identity column is by definition something every query filters on, so leading with it eliminates other tenants' files at the *manifest*, before a footer is opened |
| Sort order | `(malo_id, from)` | "One meter, one year" becomes a contiguous scan of a few row groups. Declared in the Parquet footer, so a reader may rely on it |
| Row group | 256k rows | Bounds the per-writer buffer, which the fanout writer multiplies by open partitions — and sharpens row-group `malo_id` statistics |
| Bloom filters | `malo_id`, `obis_code` | For other engines; MeterStore's own reader prunes on statistics |
| Compression | ZSTD(3), page-level statistics | Best ratio/CPU balance for already well-encoded columns |

`month`, not `day`: archival runs one window per day, and a day transform would
give ~3 650 partitions per decade per tenant. No `bucket(malo_id)`: the sort order
already answers the single-meter read. Iceberg's
**hidden partitioning** means queries never mention `tenant=` or `from_month=`.
