//! Encoding `metering` types into Arrow, and back.
//!
//! This module is the whole of MeterStore's contribution to the data itself:
//! `metering` says what a measurement *is*, and this says how it is *stored*.
//! Everything here must round-trip exactly — a lost decimal
//! place or a flattened quality flag is a wrong bill.

pub mod schema;

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::arrow::array::{
    Array, ArrayRef, Decimal128Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use crate::arrow::datatypes::Field;
use crate::delivery::{MeasurementSeries, MeasurementSource, ProvenanceEntry};
use datafusion::common::ScalarValue;
use jiff::Timestamp;
use metering::Resolution;
use metering::ids::obis::ObisCode;
use metering::ids::{MaloId, MeloId};
use metering::series::interval::{MeterInterval, Sparte, Unit};
use rust_decimal::Decimal;

use crate::error::{Error, Result};
use crate::version::{ScopedVersion, Version, VersionScope};

use schema::{VALUE_PRECISION, VALUE_SCALE, VERSION_PRECISION, VERSION_SCALE, col};

/// A series plus the storage metadata that tiering adds.
#[derive(Debug, Clone)]
pub struct StoredSeries {
    /// The domain payload, owned by `metering`.
    pub series: MeasurementSeries,
    /// The commodity this series measures.
    ///
    /// [`MeasurementSeries`] does not carry it — a `metering` series is a channel
    /// of numbers, and the commodity is a property of the measuring point. Storage
    /// needs it anyway: it is what makes [`unit`](Self::unit) checkable, and what
    /// lets a query separate the m³ from the kWh.
    pub sparte: Sparte,
    /// The dimension of every value in the series.
    ///
    /// Must be one of the two units the Sparte admits — its
    /// [`measured_unit`](Sparte::measured_unit) or its
    /// [`billing_unit`](Sparte::billing_unit), which coincide for every Sparte
    /// but gas. Defaults to the billing unit; anything else is rejected when the
    /// series is encoded.
    pub unit: Unit,
    /// MSCONS correction version and the scope it is comparable within.
    pub version: ScopedVersion,
    /// Transaction time — when this delivery was recorded.
    pub recorded_at: Timestamp,
    /// Values for the deployment's declared extra columns, keyed by name.
    ///
    /// Non-nullable columns must be present — an identity column that is missing
    /// would silently merge readings that are not the same reading. A nullable
    /// column may be omitted and is stored as null.
    pub extra: BTreeMap<String, ScalarValue>,
}

impl StoredSeries {
    /// A series of the default commodity (electricity, kWh) with no
    /// deployment-specific columns.
    ///
    /// Gas and water are reached through [`of`](Self::of).
    pub fn new(series: MeasurementSeries, version: ScopedVersion, recorded_at: Timestamp) -> Self {
        Self::of(Sparte::Strom, series, version, recorded_at)
    }

    /// A series of a named commodity, in the unit its OBIS code names.
    ///
    /// kWh for active energy, kvarh for reactive, kW for a maximum, m³ for a gas
    /// volume. Gas converted to energy has a code of its own, `7-20:99.33.17` with
    /// the Abrechnungsbrennwert \[Codeliste 2.5c § 2.3\]; a write that labels a
    /// volume code kWh is refused. A code that names no unit, or a series with no
    /// code, gets the commodity's billing unit;
    /// [`in_unit`](Self::in_unit) states another.
    pub fn of(
        sparte: Sparte,
        series: MeasurementSeries,
        version: ScopedVersion,
        recorded_at: Timestamp,
    ) -> Self {
        let code = series
            .intervals
            .first()
            .and_then(MeterInterval::obis)
            .or(series.obis_code);
        Self {
            series,
            sparte,
            unit: default_unit(sparte, code.as_ref()),
            version,
            recorded_at,
            extra: BTreeMap::new(),
        }
    }

    /// Override the unit — for gas held as unconverted m³.
    pub fn in_unit(mut self, unit: Unit) -> Self {
        self.unit = unit;
        self
    }

    /// Set a deployment-specific column value.
    pub fn with_extra(mut self, name: impl Into<String>, value: ScalarValue) -> Self {
        self.extra.insert(name.into(), value);
        self
    }
}

/// A **Zählerstandsgang** plus the storage metadata that tiering adds.
///
/// The point-series counterpart of [`StoredSeries`]. Where that carries
/// `metering`'s [`MeterInterval`]s — energy
/// over `[from, to)` — this carries its
/// [`MeterReading`]s: a cumulative register value at an instant.
///
/// [`MeterInterval`]: metering::series::interval::MeterInterval
/// [`MeterReading`]: metering::series::reading::MeterReading
///
/// A separate type rather than a flag, because `value` means two different
/// things and no aggregate can tell them apart — summing Zählerstände gives a
/// number with no meaning that looks exactly like a consumption total. Different
/// Rust types keep a caller from passing one where the other belongs;
/// [`TimeModel`](crate::config::TimeModel) keeps them out of one Iceberg table.
///
/// Everything else is identical — the same identity, attribute and subject
/// columns, version scoping, watermark and partitioning — because all of that
/// reads the *start* timestamp, and a reading has one.
#[derive(Debug, Clone)]
pub struct StoredReadings {
    /// The measuring point.
    pub malo_id: MaloId,
    /// The measuring location, if known.
    pub melo_id: Option<MeloId>,
    /// The register these readings come from.
    ///
    /// Required, unlike a series' — a Zählerstandsgang *is* one register's
    /// history, and a reading with no register named is not attributable to one.
    pub obis_code: ObisCode,
    /// The register values, ascending.
    pub readings: Vec<metering::series::reading::MeterReading>,
    /// How often the register is read.
    ///
    /// `metering::series::reading::detect_reading_cadence` derives it from the
    /// timestamps. Stored in the same column an interval series' resolution is,
    /// and read the same way by completeness: "how many values a day should
    /// there be" is one question for both.
    pub cadence: Option<metering::Resolution>,
    /// Where the delivery came from.
    pub source: MeasurementSource,
    /// The delivery's audit trail.
    pub provenance: Vec<ProvenanceEntry>,
    /// The commodity this register meters.
    pub sparte: Sparte,
    /// The dimension of every value.
    pub unit: Unit,
    /// MSCONS correction version and the scope it is comparable within.
    pub version: ScopedVersion,
    /// Transaction time — when this delivery was recorded.
    pub recorded_at: Timestamp,
    /// Values for the deployment's declared extra columns, keyed by name.
    pub extra: BTreeMap<String, ScalarValue>,
}

impl StoredReadings {
    /// A Zählerstandsgang for one register of one measuring point.
    ///
    /// The unit defaults as [`StoredSeries::of`] describes.
    pub fn new(
        malo_id: MaloId,
        obis_code: ObisCode,
        sparte: Sparte,
        readings: Vec<metering::series::reading::MeterReading>,
        source: MeasurementSource,
        version: ScopedVersion,
        recorded_at: Timestamp,
    ) -> Self {
        Self {
            malo_id,
            melo_id: None,
            obis_code,
            readings,
            cadence: None,
            source,
            provenance: Vec::new(),
            sparte,
            unit: default_unit(sparte, Some(&obis_code)),
            version,
            recorded_at,
            extra: BTreeMap::new(),
        }
    }

    /// Name the measuring location.
    #[must_use]
    pub fn with_melo_id(mut self, melo_id: MeloId) -> Self {
        self.melo_id = Some(melo_id);
        self
    }

    /// Override the unit — for gas held as unconverted m³.
    #[must_use]
    pub fn in_unit(mut self, unit: Unit) -> Self {
        self.unit = unit;
        self
    }

    /// Declare how often the register is read.
    ///
    /// Pair with `metering::series::reading::detect_reading_cadence`, which derives it
    /// from the timestamps rather than assuming a quarter-hour.
    #[must_use]
    pub fn at_cadence(mut self, cadence: metering::Resolution) -> Self {
        self.cadence = Some(cadence);
        self
    }

    /// Set a deployment-specific column value.
    #[must_use]
    pub fn with_extra(mut self, name: impl Into<String>, value: ScalarValue) -> Self {
        self.extra.insert(name.into(), value);
        self
    }
}

/// The unit a delivery is in when the caller names none; see
/// [`StoredSeries::of`].
fn default_unit(sparte: Sparte, code: Option<&ObisCode>) -> Unit {
    code.and_then(ObisCode::unit)
        .unwrap_or_else(|| sparte.billing_unit())
}

/// Whether the commodity can be expressed in `unit`: what its register advances
/// in ([`Sparte::measured_unit`]) or what it settles in
/// ([`Sparte::billing_unit`]). They differ only for gas, metered in m³ and billed
/// in kWh.
fn sparte_admits(sparte: Sparte, unit: Unit) -> bool {
    unit == sparte.measured_unit() || unit == sparte.billing_unit()
}

/// Reject a commodity or a unit the values of `code` cannot be in.
///
/// Reactive energy is kvarh and a maximum is kW. Either labelled `KWH` sums
/// straight into an energy total, with nothing to notice it. So does a gas
/// volume labelled `KWH`: `metering` reads a value's unit from its code, and a
/// converted series has a code of its own, `7-20:99.33.17` with the
/// Abrechnungsbrennwert \[Codeliste 2.5c § 2.3\]. Both halves are checked
/// because neither is enough: electricity and heat share kWh, and gas is counted
/// in m³ and in kWh.
///
/// A code that names neither leaves it to the commodity. The rules themselves
/// live in `metering` — this only enforces them.
fn check_unit(sparte: Sparte, unit: Unit, malo_id: &MaloId, code: &ObisCode) -> Result<()> {
    if let Some(named) = code.sparte()
        && named != sparte
    {
        return Err(Error::encode(
            col::SPARTE,
            format!(
                "{malo_id}: {code} is a {named} code, so its values cannot be stored as {sparte}"
            ),
        ));
    }
    match code.unit() {
        Some(named) if named == unit => Ok(()),
        Some(named) => Err(Error::encode(
            col::UNIT,
            format!("{malo_id}: {code} holds {named}, so its values cannot be stored as {unit}"),
        )),
        None if sparte_admits(sparte, unit) => Ok(()),
        None => Err(Error::encode(
            col::UNIT,
            format!(
                "{malo_id}: {sparte} is measured in {} and billed in {}, so it cannot be \
                 stored as {unit}",
                sparte.measured_unit(),
                sparte.billing_unit(),
            ),
        )),
    }
}

/// The read side of [`check_unit`]: refuse a row neither its code nor its
/// commodity accounts for.
///
/// Wider than the write rule, because history is not rewritten: a row whose unit
/// fits its commodity or its code is handed back with the labels it carries.
fn check_stored_unit(sparte: Sparte, unit: Unit, malo_id: &MaloId, code: &ObisCode) -> Result<()> {
    if sparte_admits(sparte, unit) || code.unit() == Some(unit) {
        return Ok(());
    }
    check_unit(sparte, unit, malo_id, code)
}

/// Parse a stored `malo_id` back into the domain type.
///
/// The column is `Utf8` because Parquet, Arrow and PostgreSQL have no
/// eleven-digit-with-check-digit type — but the *value* is a [`MaloId`], and
/// reading it back without checking would let a row written by something other
/// than this crate (a bulk load, a hand-run `INSERT`, a corrupted file) enter the
/// typed path as a well-formed identifier it is not. The check digit exists
/// precisely to catch a transposition, and a decoder that skips it throws that
/// protection away at the last moment it could still be used.
///
/// This is a decode error rather than a filtered row: silently dropping readings
/// whose key looks wrong would understate a settlement, which is the failure
/// direction this crate refuses everywhere else.
fn decode_malo(raw: &str) -> Result<MaloId> {
    raw.parse::<MaloId>()
        .map_err(|e| Error::decode(col::MALO_ID, format!("{raw:?}: {e}")))
}

/// Parse a stored `melo_id` back into the domain type.
///
/// Structural only — a Zählpunktbezeichnung carries no check digit — but the
/// 33-character shape still rejects a truncated or padded value.
fn decode_melo(raw: &str) -> Result<MeloId> {
    raw.parse::<MeloId>()
        .map_err(|e| Error::decode(col::MELO_ID, format!("{raw:?}: {e}")))
}

/// Parse a coded column, refusing a spelling storage does not write.
///
/// `metering`'s [`FromStr`] is deliberately lenient: it trims, ignores case, and
/// accepts input aliases — `WÄRME` for `WAERME`, `kwh` for `KWH`. That is right
/// at an ingest boundary and wrong here, because **storage holds the canonical
/// form and only the canonical form**.
///
/// These columns are `GROUP BY` keys: completeness groups by three of them, so
/// two spellings of one commodity are two rows in a report an operator is meant
/// to be able to trust. The hot tier's `CHECK … IN (…)` is rendered from `CODES`
/// and refuses them already; Iceberg has no constraints, so this is the read-side
/// half. A decode error rather than a silent normalisation, for the reason
/// [`decode_malo`] gives.
///
/// **[`col::OBIS_CODE`] is checked the same way, and there the argument is
/// strongest**: it is in the merge key. `ObisCode`'s `FromStr` accepts leading
/// zeros, surrounding whitespace and both spellings of the storage group, all of
/// which `Display` collapses onto one canonical form — so a non-canonical code
/// read back as a well-formed one is a channel that a correction, keyed on the
/// canonical spelling, would never supersede. The hot tier refuses it with a
/// `CHECK`; this is the other tier's half.
///
/// Compared through [`Display`], which every one of these types implements as its
/// `as_str` — so the check is "what would we have written?" rather than a second
/// list of accepted codes.
fn decode_code<T>(column: &str, raw: &str) -> Result<T>
where
    T: std::str::FromStr + std::fmt::Display,
    T::Err: std::fmt::Display,
{
    let parsed: T = raw
        .parse()
        .map_err(|e| Error::decode(column, format!("{raw:?}: {e}")))?;
    let canonical = parsed.to_string();
    if canonical != raw {
        return Err(Error::decode(
            column,
            format!(
                "{raw:?} is an accepted input spelling but not the canonical one — storage \
                 holds {canonical:?} and only {canonical:?}, because this column is a \
                 grouping key and two spellings of one value are two rows. Rewrite the \
                 row, or write it through this crate"
            ),
        ));
    }
    Ok(parsed)
}

/// Parse a stored `resolution`, refusing a spelling storage does not write.
///
/// [`decode_code`]'s rule over an ISO 8601 duration rather than a code list.
/// `Resolution` normalises on the way in — `PT900S` and `PT60S` parse as
/// `PT15M` and `PT1M` — so without this one grid could sit in the column under
/// two spellings, and completeness, which groups by it, would report the meter
/// twice. A grid `Resolution` cannot represent (a step that does not divide the
/// hour, or one under a minute) does not parse at all.
fn decode_resolution(raw: &str) -> Result<Resolution> {
    decode_code(col::RESOLUTION, raw)
}

/// Scale a [`Decimal`] into the fixed-point representation of `value`.
///
/// Rejects values that do not fit rather than truncating: silently dropping a
/// decimal place is exactly the class of bug this crate exists to avoid.
fn to_scaled_i128(value: Decimal, value_scale: i8) -> Result<i128> {
    let scale = u32::try_from(value_scale).expect("validated table scale");
    let normalized = value.normalize();
    let digits = normalized.scale();
    let padding = scale.checked_sub(digits).ok_or_else(|| {
        Error::encode(
            col::VALUE,
            format!("{value} needs {digits} decimal places, storage holds {value_scale}"),
        )
    })?;
    let limit = 10i128.pow(u32::from(VALUE_PRECISION));
    normalized
        .mantissa()
        .checked_mul(10i128.pow(padding))
        .filter(|raw| (-limit < *raw) && (*raw < limit))
        .ok_or_else(|| {
            Error::encode(
                col::VALUE,
                format!("{value} exceeds Decimal128({VALUE_PRECISION},{value_scale})"),
            )
        })
}

/// Decode the fixed-point integer with the scale carried by its Arrow array.
pub(crate) fn decimal_at(values: &Decimal128Array, row: usize, name: &str) -> Result<Decimal> {
    let scale =
        u32::try_from(values.scale()).map_err(|_| Error::decode(name, "negative decimal scale"))?;
    Decimal::try_from_i128_with_scale(values.value(row), scale)
        .map_err(|e| Error::decode(name, e.to_string()))
}

/// Encode a source discriminant and its payload.
///
/// [`MeasurementSource`] is a data-carrying enum, so it needs two columns: a
/// stable discriminant that dictionary-encodes and filters cheaply, and a JSON
/// payload that preserves the variant's fields for exact round-tripping.
///
/// # The discriminant is read off the payload, not written out here
///
/// A hand-written `match` would be a second spelling of the vocabulary the
/// payload already spells. `MeasurementSource` is externally tagged and renamed
/// `SCREAMING_SNAKE_CASE`, so the payload in the very next column reads
/// `{"MSCONS": {…}}` — and an external engine filtering
/// `source_kind = 'MSCONS'`, the only spelling it can see, would find the two
/// columns disagreeing.
///
/// Taking the tag *from* the serialised form means a renamed variant moves both
/// columns together and an added one needs no edit here. The vocabulary has one
/// spelling, and it is the payload's.
fn encode_source(source: &MeasurementSource) -> Result<(String, String)> {
    if let MeasurementSource::EnergySharing {
        agreement_ref,
        agreement_version,
    } = source
    {
        for (field, value) in [
            ("agreement_ref", agreement_ref),
            ("agreement_version", agreement_version),
        ] {
            if value.trim().is_empty() {
                return Err(Error::encode(
                    col::SOURCE_DETAIL,
                    format!("{field} must have a value"),
                ));
            }
        }
    }
    let payload = serde_json::to_value(source)?;
    let kind = match &payload {
        // The ordinary case: an externally tagged data-carrying variant.
        serde_json::Value::Object(fields) if fields.len() == 1 => {
            fields.keys().next().expect("length checked").clone()
        }
        // A unit variant serialises to its bare tag. None exist today; handling
        // it costs a line and means one added later does not need one here.
        serde_json::Value::String(tag) => tag.clone(),
        other => {
            return Err(Error::encode(
                col::SOURCE_KIND,
                format!(
                    "{} does not serialise to a tagged form, so it has no \
                     discriminant to store: {other}",
                    std::any::type_name::<MeasurementSource>()
                ),
            ));
        }
    };
    Ok((kind, serde_json::to_string(&payload)?))
}

/// Encode a series' audit trail for the `provenance` column.
///
/// [`ProvenanceEntry`]'s own `serde`, like [`encode_source`], so the stored
/// vocabulary has one spelling. The instant lands as RFC 3339 because
/// [`delivery`](crate::delivery) formats it rather than leaving a decades-long
/// audit trail to a dependency's feature-gated impl.
fn encode_provenance(trail: &[ProvenanceEntry]) -> Result<String> {
    serde_json::to_string(trail).map_err(|e| Error::encode(col::PROVENANCE, e.to_string()))
}

/// The inverse of [`encode_provenance`].
///
/// Fallible where the encoder is total, for the reason every decoder here is:
/// the input is a string read back out of storage, which a file this crate did
/// not write may set to anything at all. The error names the column, so a
/// malformed audit trail reads as a storage fault rather than as a serde message
/// about a Rust type nobody outside this crate has heard of.
fn decode_provenance(raw: &str) -> Result<Vec<ProvenanceEntry>> {
    serde_json::from_str(raw).map_err(|e| Error::decode(col::PROVENANCE, format!("{raw:?}: {e}")))
}

/// Decode a source from its discriminant and payload.
///
/// The discriminant is authoritative for filtering; the payload is authoritative
/// for reconstruction. A mismatch means the row was written by an incompatible
/// writer, so it is an error rather than a silent preference for one column.
///
/// Both come from the same serialisation ([`encode_source`]), so the check can
/// only fire on a row this crate did not write — which is when it is worth
/// having.
fn decode_source(kind: &str, detail: Option<&str>) -> Result<MeasurementSource> {
    let detail = detail.ok_or_else(|| {
        Error::decode(
            col::SOURCE_DETAIL,
            format!("missing payload for kind {kind:?}"),
        )
    })?;
    let source: MeasurementSource = serde_json::from_str(detail)
        .map_err(|e| Error::decode(col::SOURCE_DETAIL, format!("{detail:?}: {e}")))?;
    let (round_tripped, _) =
        encode_source(&source).map_err(|e| Error::decode(col::SOURCE_DETAIL, e.to_string()))?;
    if round_tripped != kind {
        return Err(Error::decode(
            col::SOURCE_KIND,
            format!("discriminant {kind:?} disagrees with payload {round_tripped:?}"),
        ));
    }
    Ok(source)
}

/// The day a row is balanced on, or a write error naming the column.
///
/// `None` from the calendar means an instant outside the years it has rules
/// for. Storing a guessed day would put the row in a `GROUP BY` bucket nothing
/// can correct later, so the write refuses instead.
fn balancing_day(at: Timestamp, sparte: Sparte) -> Result<jiff::civil::Date> {
    crate::planner::balancing_day(at, sparte).ok_or_else(|| {
        Error::encode(
            col::BALANCING_DAY,
            format!(
                "{at} is outside the years the calendar covers, so it has no {sparte} balancing day"
            ),
        )
    })
}

/// Resolve the OBIS code for an interval.
///
/// The interval wins when present, since a series may carry mixed channels.
/// Both are `Option<ObisCode>`, so this is a choice between validated values
/// rather than a parse that could fail on data already accepted.
fn obis_for(series: &MeasurementSeries, interval: &MeterInterval) -> Result<ObisCode> {
    interval.obis().or(series.obis_code).ok_or_else(|| {
        Error::encode(
            col::OBIS_CODE,
            format!(
                "neither interval nor series {} carries an OBIS code",
                series.malo_id
            ),
        )
    })
}

/// Encode one or more [`StoredSeries`] into a single [`RecordBatch`].
///
/// Extra deployment columns are not populated here; they are appended by the
/// caller that owns their values.
pub fn to_record_batch(stored: &[StoredSeries]) -> Result<RecordBatch> {
    to_record_batch_with(stored, &[])
}

/// Encode with the deployment's declared extra columns.
///
/// A **non-nullable** declared column must have a value on every series: those
/// are the identity columns, and a missing one would merge readings that are not
/// the same reading. A nullable column may be absent and becomes null, which is
/// what nullable was declared to mean.
/// The column vectors every storage batch is built from.
///
/// Shared by the interval path and the point path, because the two differ in
/// exactly one column — a Zählerstand has no `to` — and everything else about a
/// row is identical. Two hand-maintained copies of a seventeen-column assembly
/// is how a column ends up in the wrong position on one of them.
#[derive(Default)]
struct RowColumns {
    malo: Vec<String>,
    melo: Vec<Option<String>>,
    obis: Vec<String>,
    sparte: Vec<&'static str>,
    from: Vec<i64>,
    /// `None` on a point row: an instant has no end.
    to: Vec<Option<i64>>,
    value: Vec<i128>,
    unit: Vec<&'static str>,
    quality: Vec<&'static str>,
    resolution: Vec<Option<String>>,
    source_kind: Vec<String>,
    source_detail: Vec<Option<String>>,
    provenance: Vec<Option<String>>,
    version: Vec<i128>,
    version_scope: Vec<String>,
    recorded_at: Vec<i64>,
    balancing_day: Vec<i32>,
    /// One vector per declared extra column, in `extra` order.
    extra: Vec<Vec<ScalarValue>>,
}

/// What every row of one delivery shares, resolved once rather than per row.
struct SeriesFields {
    malo: String,
    melo: Option<String>,
    sparte: &'static str,
    unit: &'static str,
    resolution: Option<String>,
    source_kind: String,
    source_detail: String,
    provenance: String,
    version: i128,
    version_scope: String,
    recorded_at: i64,
    extra: Vec<ScalarValue>,
}

impl RowColumns {
    fn with_extra(extra: &[Field]) -> Self {
        Self {
            extra: vec![Vec::new(); extra.len()],
            ..Default::default()
        }
    }

    /// Append one row.
    ///
    /// `to` is `None` for a point row. `obis` and `balancing_day` are per row
    /// rather than per delivery: a series may carry mixed channels, and it may
    /// span a midnight or a 06:00 Gastag boundary.
    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        fields: &SeriesFields,
        obis: String,
        from: i64,
        to: Option<i64>,
        value: i128,
        quality: &'static str,
        balancing_day: i32,
    ) {
        self.malo.push(fields.malo.clone());
        self.melo.push(fields.melo.clone());
        self.obis.push(obis);
        self.sparte.push(fields.sparte);
        self.from.push(from);
        self.to.push(to);
        self.value.push(value);
        self.unit.push(fields.unit);
        self.quality.push(quality);
        self.resolution.push(fields.resolution.clone());
        self.source_kind.push(fields.source_kind.clone());
        self.source_detail.push(Some(fields.source_detail.clone()));
        self.provenance.push(Some(fields.provenance.clone()));
        self.version.push(fields.version);
        self.version_scope.push(fields.version_scope.clone());
        self.recorded_at.push(fields.recorded_at);
        self.balancing_day.push(balancing_day);
        for (column, value) in self.extra.iter_mut().zip(&fields.extra) {
            column.push(value.clone());
        }
    }

    /// Assemble the batch.
    fn finish(
        self,
        extra: &[Field],
        value_scale: i8,
        replay_fields: &[crate::config::ReplayField],
    ) -> Result<RecordBatch> {
        let tz: Arc<str> = "UTC".into();
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(self.malo)),
            Arc::new(StringArray::from(self.melo)),
            Arc::new(StringArray::from(self.obis)),
            Arc::new(StringArray::from(self.sparte)),
            Arc::new(TimestampMicrosecondArray::from(self.from).with_timezone(tz.clone())),
            Arc::new(TimestampMicrosecondArray::from(self.to).with_timezone(tz.clone())),
            Arc::new(
                Decimal128Array::from(self.value)
                    .with_precision_and_scale(VALUE_PRECISION, value_scale)?,
            ),
            Arc::new(StringArray::from(self.unit)),
            Arc::new(StringArray::from(self.quality)),
            Arc::new(StringArray::from(self.resolution)),
            Arc::new(StringArray::from(self.source_kind)),
            Arc::new(StringArray::from(self.source_detail)),
            Arc::new(StringArray::from(self.provenance)),
            Arc::new(
                Decimal128Array::from(self.version)
                    .with_precision_and_scale(VERSION_PRECISION, VERSION_SCALE)?,
            ),
            Arc::new(StringArray::from(self.version_scope)),
            Arc::new(TimestampMicrosecondArray::from(self.recorded_at).with_timezone(tz)),
            Arc::new(crate::arrow::array::Date32Array::from(self.balancing_day)),
        ];

        for (field, values) in extra.iter().zip(self.extra) {
            // `iter_to_array` refuses an empty iterator, so a zero-row batch has
            // to build its extra columns another way. A zero-row batch is
            // ordinary — a delivery whose series carry no values — and it must
            // produce the same shape as any other, or a table with deployment
            // columns would fail on exactly the input a table without them
            // accepts.
            columns.push(match values.is_empty() {
                true => crate::arrow::array::new_empty_array(field.data_type()),
                false => ScalarValue::iter_to_array(values)?,
            });
        }

        Ok(RecordBatch::try_new(
            schema::storage_schema_at_scale(extra, value_scale, replay_fields),
            columns,
        )?)
    }
}

/// Resolve the deployment columns a delivery supplies, once for the whole
/// delivery.
///
/// A **non-nullable** declared column must have a value: those are the identity
/// columns, and a missing one would merge readings that are not the same
/// reading. A nullable column may be absent and becomes null, which is what
/// nullable was declared to mean.
fn resolve_extra(
    extra: &[Field],
    supplied: &BTreeMap<String, ScalarValue>,
) -> Result<Vec<ScalarValue>> {
    let mut out = Vec::with_capacity(extra.len());
    for field in extra {
        let value = match supplied.get(field.name()) {
            Some(value) => value.clone(),
            None if field.is_nullable() => ScalarValue::try_from(field.data_type())?,
            None => {
                return Err(Error::encode(
                    field.name(),
                    "declared column has no value on this delivery, and the \
                     column is not nullable"
                        .to_string(),
                ));
            }
        };
        if value.data_type() != *field.data_type() {
            return Err(Error::encode(
                field.name(),
                format!(
                    "declared as {:?} but value is {:?}",
                    field.data_type(),
                    value.data_type()
                ),
            ));
        }
        // An explicit null for a non-nullable column would otherwise fail deep
        // inside Arrow with a message that does not name the column.
        if value.is_null() && !field.is_nullable() {
            return Err(Error::encode(
                field.name(),
                "value is null but the column is not nullable".to_string(),
            ));
        }
        out.push(check_declared_value(field, value)?);
    }
    Ok(out)
}

/// Parse a declared column's value with the domain type it names, and store
/// that type's canonical spelling.
///
/// The write is the only place a check character is worth anything: a wrong one
/// found in a settlement run a month later names a row and nothing that could
/// correct it. See [`checked_column`](crate::config::checked_column).
///
/// Canonicalising rather than merely accepting, because a checked column may be
/// an identity column — one identifier in two spellings would be two merge keys,
/// the failure [`canonical_obis`](crate::canonical_obis) prevents for OBIS.
///
/// A [`coded_column`](crate::config::coded_column)'s vocabulary is enforced here
/// too. PostgreSQL's `CHECK` covers the hot tier only, and a delivery below the
/// watermark never reaches PostgreSQL.
pub(crate) fn check_declared_value(field: &Field, value: ScalarValue) -> Result<ScalarValue> {
    if let (Some(allowed), ScalarValue::Utf8(Some(text))) = (
        field.metadata().get(crate::config::CHECK_VALUES_KEY),
        &value,
    ) && !allowed.split(',').any(|code| code == text)
    {
        return Err(Error::encode(
            field.name(),
            format!("{text:?} is not one of the declared codes [{allowed}]"),
        ));
    }
    let Some(code) = crate::config::declared_value_check(field) else {
        return Ok(value);
    };
    // The declaration is validated before the value, and unconditionally. A
    // metadata value this build does not know is refused rather than ignored —
    // a column declared as checked and silently written unchecked is the one
    // outcome the declaration exists to rule out — and doing it here rather
    // than in the parse arm means a delivery that happens to leave the column
    // null does not slip past the same mistake.
    let Some(check) = crate::config::ValueCheck::from_code(code) else {
        return Err(Error::encode(
            field.name(),
            format!(
                "declares an unknown value check {code:?}; this build knows {:?}",
                crate::config::ValueCheck::known_codes()
            ),
        ));
    };
    // A null passed the nullability check above, so there is nothing to parse.
    let ScalarValue::Utf8(Some(text)) = &value else {
        return Ok(value);
    };
    // The whole refusal is composed by the scheme, which is what keeps the four
    // parts of it — the column, the value, what the scheme wanted and why the
    // check is at the write — from drifting apart across two layers.
    Ok(ScalarValue::Utf8(Some(
        check.canonicalise(field.name(), text)?,
    )))
}

/// The version scope check every write path makes, once per row.
///
/// A scope keyed to the delivery month rather than the interval's would leave
/// two versions of one reading unable to supersede each other, doubling any sum
/// over it. Nothing downstream can detect that, so it is rejected here.
///
/// The commodity is passed because the Bilanzierungsmonat is cut at 06:00 local
/// for gas: a value at 02:00 on 1 March belongs to February's gas scope, and
/// checking it against the calendar month refused the correctly-scoped delivery
/// and accepted the wrong one.
///
/// It also refuses [`Version::ABSENT`](crate::Version::ABSENT): version 0 names a
/// slot holding no row, so a row stored there would make a gap and a value
/// indistinguishable to a conditional write.
fn check_scope(version: &ScopedVersion, at: Timestamp, sparte: Sparte) -> Result<()> {
    if version.version().is_absent() {
        return Err(Error::encode(
            col::VERSION,
            format!(
                "value at {at} is stamped version 0, which names an empty slot and is \
                 never stored. A conditional write names it as a predecessor and stores \
                 its successor; a delivery without a version takes Version::arrival"
            ),
        ));
    }
    if version.scope().covers(at, sparte) {
        return Ok(());
    }
    Err(Error::encode(
        col::VERSION_SCOPE,
        format!(
            "value at {at} is not in scope {} for {sparte} — the scope must be \
             derived from the value's own Bilanzierungsmonat, not the delivery \
             month, and for gas that month is cut at 06:00 local rather than at \
             midnight. VersionScope::for_interval derives it",
            version.scope(),
        ),
    ))
}

/// Refuse an interval whose span is not the grid its series declares.
///
/// Completeness counts a series against its declared grid and a typed read builds
/// its `metering::Series` on it: a month stored as `PT15M` reports 2 879 missing
/// quarter-hours and cannot be read back. The grid is often not the caller's own
/// statement but the OBIS code's default, so the message says how to state it.
///
/// `P1D` and longer have no fixed length and are not checked.
fn check_span(series: &MeasurementSeries, interval: &MeterInterval) -> Result<()> {
    let Some(resolution) = series.resolution else {
        return Ok(());
    };
    let Some(seconds) = resolution.fixed_seconds() else {
        return Ok(());
    };
    let span = interval.to() - interval.from();
    if span == jiff::SignedDuration::from_secs(i64::from(seconds)) {
        return Ok(());
    }
    Err(Error::encode(
        col::RESOLUTION,
        format!(
            "{}: the value at {} covers {span}, and its series is on the {resolution} grid. \
             State the delivery's own grid with MeasurementSeries::with_resolution, or set \
             `resolution` to None for one that has none",
            series.malo_id,
            interval.from(),
        ),
    ))
}

/// Encode interval series with the deployment's declared extra columns.
///
/// A **non-nullable** declared column must have a value on every delivery: those
/// are the identity columns, and a missing one would merge readings that are not
/// the same reading. A nullable column may be absent and becomes null, which is
/// what nullable was declared to mean.
pub fn to_record_batch_with(stored: &[StoredSeries], extra: &[Field]) -> Result<RecordBatch> {
    to_record_batch_at_scale(stored, extra, VALUE_SCALE, &[])
}

/// Encode interval series using the table’s value scale and declared columns.
pub fn to_record_batch_for(
    stored: &[StoredSeries],
    config: &crate::ValidatedTableConfig,
) -> Result<RecordBatch> {
    to_record_batch_at_scale(
        stored,
        &config.extra_columns(),
        config.value_scale(),
        config.replay_fields(),
    )
}

fn to_record_batch_at_scale(
    stored: &[StoredSeries],
    extra: &[Field],
    value_scale: i8,
    replay_fields: &[crate::config::ReplayField],
) -> Result<RecordBatch> {
    let mut columns = RowColumns::with_extra(extra);

    for s in stored {
        let (kind, detail) = encode_source(&s.series.source)?;
        // A delivery with no values contributes no rows, so it has nothing to
        // label. Resolving the declared columns for it would fail a batch on a
        // column that would never have been written — and the row loop below
        // already contributes nothing, so the two have to agree.
        if s.series.intervals.is_empty() {
            continue;
        }
        let fields = SeriesFields {
            // Rendered once per delivery rather than once per row: the
            // identifiers are the same for every row, and a 96-row day would
            // otherwise format the same eleven digits ninety-six times.
            malo: s.series.malo_id.to_string(),
            melo: s.series.melo_id.as_ref().map(MeloId::to_string),
            sparte: s.sparte.as_str(),
            unit: s.unit.as_str(),
            resolution: s.series.resolution.map(|r| r.to_string()),
            source_kind: kind,
            source_detail: detail,
            provenance: encode_provenance(&s.series.provenance)?,
            version: s.version.version().to_i128(),
            version_scope: s.version.scope().as_str().to_string(),
            recorded_at: schema::micros(s.recorded_at),
            extra: resolve_extra(extra, &s.extra)?,
        };

        for interval in &s.series.intervals {
            check_scope(&s.version, interval.from(), s.sparte)?;
            let code = obis_for(&s.series, interval)?;
            check_unit(s.sparte, s.unit, &s.series.malo_id, &code)?;
            let from = schema::micros(interval.from());
            let to = schema::micros(interval.to());
            if to <= from {
                return Err(Error::encode(
                    col::TO,
                    "an interval must cover at least one stored microsecond",
                ));
            }
            check_span(&s.series, interval)?;

            columns.push(
                &fields,
                code.to_string(),
                from,
                Some(to),
                to_scaled_i128(interval.value(), value_scale)?,
                interval.quality().as_str(),
                // The one place the balancing day is derived. Asked of the
                // calendar per row rather than per delivery, because a delivery
                // may span the 06:00 Gastag boundary — or a midnight — and every
                // row of it does not share a day.
                schema::date32(balancing_day(interval.from(), s.sparte)?),
            );
        }
    }

    columns.finish(extra, value_scale, replay_fields)
}

/// Encode Zählerstandsgänge into a single [`RecordBatch`].
///
/// The point-series counterpart of [`to_record_batch`]. Every column is the same
/// and carries the same meaning except two, and both differences are the whole
/// of what a point series is:
///
/// * `to` is **null** — a register reading is an instant, not a span.
/// * `value` is the register's cumulative reading rather than energy over a
///   span. That is why it is a different table, not a flag on this one.
///
/// The `resolution` column carries the reading **cadence**, which is the same
/// question completeness asks of an interval series: how many values a day
/// should there be.
pub fn readings_to_record_batch(stored: &[StoredReadings]) -> Result<RecordBatch> {
    readings_to_record_batch_with(stored, &[])
}

/// [`readings_to_record_batch`] with the deployment's declared extra columns.
pub fn readings_to_record_batch_with(
    stored: &[StoredReadings],
    extra: &[Field],
) -> Result<RecordBatch> {
    readings_to_record_batch_at_scale(stored, extra, VALUE_SCALE, &[])
}

/// Encode point readings using the table’s value scale and declared columns.
pub fn readings_to_record_batch_for(
    stored: &[StoredReadings],
    config: &crate::ValidatedTableConfig,
) -> Result<RecordBatch> {
    readings_to_record_batch_at_scale(
        stored,
        &config.extra_columns(),
        config.value_scale(),
        config.replay_fields(),
    )
}

fn readings_to_record_batch_at_scale(
    stored: &[StoredReadings],
    extra: &[Field],
    value_scale: i8,
    replay_fields: &[crate::config::ReplayField],
) -> Result<RecordBatch> {
    let mut columns = RowColumns::with_extra(extra);

    for s in stored {
        let (kind, detail) = encode_source(&s.source)?;
        // A delivery with no values contributes no rows, so it has nothing to
        // label. Resolving the declared columns for it would fail a batch on a
        // column that would never have been written — and the row loop below
        // already contributes nothing, so the two have to agree.
        if s.readings.is_empty() {
            continue;
        }
        let obis = s.obis_code.to_string();
        let fields = SeriesFields {
            malo: s.malo_id.to_string(),
            melo: s.melo_id.as_ref().map(MeloId::to_string),
            sparte: s.sparte.as_str(),
            unit: s.unit.as_str(),
            resolution: s.cadence.map(|r| r.to_string()),
            source_kind: kind,
            source_detail: detail,
            provenance: encode_provenance(&s.provenance)?,
            version: s.version.version().to_i128(),
            version_scope: s.version.scope().as_str().to_string(),
            recorded_at: schema::micros(s.recorded_at),
            extra: resolve_extra(extra, &s.extra)?,
        };

        for reading in &s.readings {
            check_scope(&s.version, reading.at, s.sparte)?;
            let code = reading.obis_code.unwrap_or(s.obis_code);
            check_unit(s.sparte, s.unit, &s.malo_id, &code)?;
            columns.push(
                &fields,
                // A reading may name its own register; the delivery's is the
                // fallback, exactly as for an interval series.
                reading
                    .obis_code
                    .map_or_else(|| obis.clone(), |c| c.to_string()),
                schema::micros(reading.at),
                // The difference that makes this a point series.
                None,
                to_scaled_i128(reading.value, value_scale)?,
                reading.quality.as_str(),
                schema::date32(balancing_day(reading.at, s.sparte)?),
            );
        }
    }

    columns.finish(extra, value_scale, replay_fields)
}

/// Put a batch into the sort order the Parquet footer declares.
///
/// Every data file this crate writes declares `(malo_id, from)` as its sort order
/// ([`cold::parquet`]), and a reader is entitled to act on that: skip a row group
/// whose `malo_id` range cannot contain the meter it wants, stop early, merge
/// without re-sorting. A footer declaring an order the rows are not in is worse
/// than no declaration at all, because what it produces is a *silently missing*
/// row rather than a slow scan.
///
/// Archival satisfies it for free — the hot scan pages by a keyset cursor whose
/// prefix is exactly these columns
/// ([`ScanSpec::cursor_columns`](crate::tiering::store::ScanSpec::cursor_columns)).
/// A **late correction** is written straight from the delivery, in whatever order
/// it carried, so it sorts here first. That batch is in memory and proportional
/// to what changed rather than to the history, and the sort sharpens the file's
/// own row-group statistics as a side effect.
///
/// [`cold::parquet`]: crate::cold::parquet
pub fn sorted_for_storage(batch: &RecordBatch) -> Result<RecordBatch> {
    use crate::arrow::compute::{SortColumn, lexsort_to_indices, take};

    // One row is trivially sorted, and `lexsort_to_indices` on an empty batch
    // would be a round trip for nothing.
    if batch.num_rows() < 2 {
        return Ok(batch.clone());
    }

    let mut columns = Vec::with_capacity(schema::SORT_COLUMNS.len());
    for name in schema::SORT_COLUMNS {
        columns.push(SortColumn {
            values: batch
                .column_by_name(name)
                .ok_or_else(|| Error::encode(name, "declared a sort column but not in the batch"))?
                .clone(),
            // Ascending, nulls last — the order `sorting_columns` declares. Both
            // sort columns are non-nullable, so the null half never applies.
            options: None,
        });
    }

    let indices = lexsort_to_indices(&columns, None)?;
    let sorted = batch
        .columns()
        .iter()
        .map(|c| take(c, &indices, None))
        .collect::<std::result::Result<Vec<_>, _>>()?;

    Ok(RecordBatch::try_new(batch.schema(), sorted)?)
}

/// Distinct `malo_id` values across a set of batches.
///
/// Sizes the Parquet bloom filter on the highest-leverage column of the cold
/// one. Only usable where the rows are already in memory — a streaming write
/// cannot look ahead, and takes an estimate instead (`WriteHints`).
pub fn distinct_malo_ids(batches: &[RecordBatch]) -> u64 {
    let mut seen = std::collections::HashSet::new();
    for batch in batches {
        if let Some(column) = batch.column_by_name(col::MALO_ID)
            && let Some(values) = column.as_any().downcast_ref::<StringArray>()
        {
            for i in 0..values.len() {
                if !values.is_null(i) {
                    seen.insert(values.value(i).to_string());
                }
            }
        }
    }
    seen.len() as u64
}

/// Downcast a column, producing a decode error rather than panicking.
pub(crate) fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .ok_or_else(|| Error::decode(name, "column missing"))?
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| Error::decode(name, "unexpected array type"))
}

/// The columns that describe an individual reading rather than the delivery it
/// arrived in.
///
/// Everything *else* in the batch is series-level, and therefore what a decoded
/// run has to agree on — see [`from_record_batch`].
///
/// [`col::BALANCING_DAY`] belongs here because it is a function of `from`: a
/// delivery covering a whole day carries two of them (or, for gas, changes value
/// at 06:00 local), and treating it as series-level would cut one delivery into
/// a separate series per day.
pub const INTERVAL_COLUMNS: [&str; 5] = [
    col::FROM,
    col::TO,
    col::VALUE,
    col::QUALITY,
    col::BALANCING_DAY,
];

/// Decode a [`RecordBatch`] back into [`StoredSeries`], one per contiguous run of
/// rows agreeing on **every** series-level column.
///
/// Rows are grouped, not merged: version resolution is a query-planner concern,
/// not an encoding one.
///
/// # The run key is derived, not listed
///
/// A [`MeasurementSeries`] carries fields that describe the *delivery* — its
/// `source`, its `provenance`, its declared `resolution` — and those are read
/// once per run, from its first row. So a run must agree on them, or the decoded
/// series attributes one delivery's values to another delivery's source. That is
/// silent corruption of the audit trail this store exists to keep, and it is
/// invisible afterwards: the series looks perfectly well-formed.
///
/// A key listing those columns by hand is a key that forgets one: two deliveries
/// sharing a version and scope — one MSCONS, one SMGW — would fold into a single
/// series carrying the first one's origin for all of it.
///
/// So the key is everything that is not [`INTERVAL_COLUMNS`], which means a
/// column added to the schema joins it automatically rather than having to be
/// remembered. `obis_code` is in it deliberately: the MSCONS handbook defines a
/// time series as one channel, so a decoded series is one channel.
pub fn from_record_batch(batch: &RecordBatch) -> Result<Vec<StoredSeries>> {
    let core = schema::storage_schema(&[]);
    let extra_names: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .filter(|f| core.field_with_name(f.name()).is_err())
        .map(|f| f.name().clone())
        .collect();

    let malo = column::<StringArray>(batch, col::MALO_ID)?;
    let melo = column::<StringArray>(batch, col::MELO_ID)?;
    let obis = column::<StringArray>(batch, col::OBIS_CODE)?;
    let sparte = column::<StringArray>(batch, col::SPARTE)?;
    let from = column::<TimestampMicrosecondArray>(batch, col::FROM)?;
    let to = column::<TimestampMicrosecondArray>(batch, col::TO)?;
    let value = column::<Decimal128Array>(batch, col::VALUE)?;
    let unit = column::<StringArray>(batch, col::UNIT)?;
    let quality = column::<StringArray>(batch, col::QUALITY)?;
    let resolution = column::<StringArray>(batch, col::RESOLUTION)?;
    let source_kind = column::<StringArray>(batch, col::SOURCE_KIND)?;
    let source_detail = column::<StringArray>(batch, col::SOURCE_DETAIL)?;
    let provenance = column::<StringArray>(batch, col::PROVENANCE)?;
    let version = column::<Decimal128Array>(batch, col::VERSION)?;
    let version_scope = column::<StringArray>(batch, col::VERSION_SCOPE)?;
    let recorded_at = column::<TimestampMicrosecondArray>(batch, col::RECORDED_AT)?;

    // Contiguous runs over every series-level column, found by Arrow rather than
    // by a hand-rolled comparison: `partition` returns the ranges of consecutive
    // rows that agree on all of them, which is precisely the definition above.
    let key_columns: Vec<crate::arrow::array::ArrayRef> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !INTERVAL_COLUMNS.contains(&f.name().as_str()))
        .map(|(i, _)| batch.column(i).clone())
        .collect();
    let starts: std::collections::HashSet<usize> = if batch.num_rows() == 0 {
        Default::default()
    } else {
        crate::arrow::compute::partition(&key_columns)?
            .ranges()
            .iter()
            .map(|r| r.start)
            .collect()
    };

    let mut out: Vec<StoredSeries> = Vec::new();

    for i in 0..batch.num_rows() {
        if starts.contains(&i) {
            let source = decode_source(
                source_kind.value(i),
                (!source_detail.is_null(i)).then(|| source_detail.value(i)),
            )?;
            // `Resolution` normalises on parse — `PT900S` reads back as
            // `Resolution::QUARTER_HOUR`, which writes `PT15M` — so the canonical check is
            // what stops one grid being stored under two ISO 8601 spellings.
            let res = match resolution.is_null(i) {
                true => None,
                false => Some(decode_resolution(resolution.value(i))?),
            };

            let prov: Vec<ProvenanceEntry> = if provenance.is_null(i) {
                Vec::new()
            } else {
                decode_provenance(provenance.value(i))?
            };

            let mut extra = BTreeMap::new();
            for name in &extra_names {
                let column = batch
                    .column_by_name(name)
                    .ok_or_else(|| Error::decode(name, "column vanished"))?;
                extra.insert(name.clone(), ScalarValue::try_from_array(column, i)?);
            }

            let sparte: Sparte = decode_code(col::SPARTE, sparte.value(i))?;
            let unit: Unit = decode_code(col::UNIT, unit.value(i))?;
            let malo_id = decode_malo(malo.value(i))?;
            let melo_id = match melo.is_null(i) {
                true => None,
                false => Some(decode_melo(melo.value(i))?),
            };
            let code: ObisCode = decode_code(col::OBIS_CODE, obis.value(i))?;
            check_stored_unit(sparte, unit, &malo_id, &code)?;

            out.push(StoredSeries {
                extra,
                sparte,
                unit,
                series: MeasurementSeries {
                    malo_id,
                    melo_id,
                    // `Some`, always: the column is non-nullable and the decode
                    // below would have refused a code that does not parse. It
                    // was `.parse().ok()`, which turned a malformed key into a
                    // series carrying no channel at all — silently, and only on
                    // the half of the pair a reader is least likely to check.
                    obis_code: Some(code),
                    resolution: res,
                    source,
                    intervals: Vec::new(),
                    provenance: prov,
                },
                version: ScopedVersion::new(
                    VersionScope::parse(version_scope.value(i))?,
                    Version::from_i128(version.value(i))?,
                ),
                recorded_at: schema::instant(recorded_at.value(i))?,
            });
        }

        // A null `to` is a *point* row — a register reading at an instant, whose
        // `value` is a cumulative reading rather than energy over a span.
        // Reading `to` anyway would take the null's zero and produce an interval
        // ending at the Unix epoch, silently.
        if to.is_null(i) {
            return Err(Error::decode(
                col::TO,
                format!(
                    "row {i} has no span end, so it is a register reading rather than an \
                     interval and its value means something else. Use \
                     readings_from_record_batch for a point table"
                ),
            ));
        }

        let series = out.last_mut().expect("pushed above");
        // `MeterInterval::new` refuses an empty span. The writer refuses one too,
        // so a stored row that trips it was written by something else, and it is
        // a decode error naming the column rather than an interval of no length.
        let interval = MeterInterval::new(
            schema::instant(from.value(i))?,
            schema::instant(to.value(i))?,
            decimal_at(value, i, col::VALUE)?,
            decode_code(col::QUALITY, quality.value(i))?,
        )
        .map_err(|e| Error::decode(col::TO, format!("row {i}: {e}")))?
        .with_obis(decode_code(col::OBIS_CODE, obis.value(i))?);
        series.series.intervals.push(interval);
    }

    Ok(out)
}

/// Decode a [`RecordBatch`] of point rows back into [`StoredReadings`].
///
/// The point counterpart of [`from_record_batch`], and it groups the same way:
/// one delivery per contiguous run of rows agreeing on every series-level
/// column, which for a Zählerstandsgang means everything but `from`, `value`,
/// `quality` and `balancing_day`.
///
/// # It refuses a row with a `to`
///
/// A row carrying a span end is an *interval* row, and its `value` is energy
/// over that span rather than a register reading. Decoding it as a reading would
/// hand back a number that means something else entirely, so the shape is
/// checked rather than assumed — the same posture the unit check takes.
pub fn readings_from_record_batch(batch: &RecordBatch) -> Result<Vec<StoredReadings>> {
    let core = schema::storage_schema(&[]);
    let extra_names: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .filter(|f| core.field_with_name(f.name()).is_err())
        .map(|f| f.name().clone())
        .collect();

    let malo = column::<StringArray>(batch, col::MALO_ID)?;
    let melo = column::<StringArray>(batch, col::MELO_ID)?;
    let obis = column::<StringArray>(batch, col::OBIS_CODE)?;
    let sparte = column::<StringArray>(batch, col::SPARTE)?;
    let from = column::<TimestampMicrosecondArray>(batch, col::FROM)?;
    let to = column::<TimestampMicrosecondArray>(batch, col::TO)?;
    let value = column::<Decimal128Array>(batch, col::VALUE)?;
    let unit = column::<StringArray>(batch, col::UNIT)?;
    let quality = column::<StringArray>(batch, col::QUALITY)?;
    let resolution = column::<StringArray>(batch, col::RESOLUTION)?;
    let source_kind = column::<StringArray>(batch, col::SOURCE_KIND)?;
    let source_detail = column::<StringArray>(batch, col::SOURCE_DETAIL)?;
    let provenance = column::<StringArray>(batch, col::PROVENANCE)?;
    let version = column::<Decimal128Array>(batch, col::VERSION)?;
    let version_scope = column::<StringArray>(batch, col::VERSION_SCOPE)?;
    let recorded_at = column::<TimestampMicrosecondArray>(batch, col::RECORDED_AT)?;

    let key_columns: Vec<crate::arrow::array::ArrayRef> = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !INTERVAL_COLUMNS.contains(&f.name().as_str()))
        .map(|(i, _)| batch.column(i).clone())
        .collect();
    let starts: std::collections::HashSet<usize> = if batch.num_rows() == 0 {
        Default::default()
    } else {
        crate::arrow::compute::partition(&key_columns)?
            .ranges()
            .iter()
            .map(|r| r.start)
            .collect()
    };

    let mut out: Vec<StoredReadings> = Vec::new();
    for i in 0..batch.num_rows() {
        if !to.is_null(i) {
            return Err(Error::decode(
                col::TO,
                format!(
                    "row {i} carries a span end, so it is an interval and its value is \
                     energy over that span rather than a register reading. A point table \
                     stores no {:?}; use from_record_batch for an interval table",
                    col::TO
                ),
            ));
        }

        if starts.contains(&i) {
            let source = decode_source(
                source_kind.value(i),
                (!source_detail.is_null(i)).then(|| source_detail.value(i)),
            )?;
            let cadence = match resolution.is_null(i) {
                true => None,
                false => Some(decode_resolution(resolution.value(i))?),
            };
            let prov: Vec<ProvenanceEntry> = match provenance.is_null(i) {
                true => Vec::new(),
                false => decode_provenance(provenance.value(i))?,
            };
            let mut extra = BTreeMap::new();
            for name in &extra_names {
                let column = batch
                    .column_by_name(name)
                    .ok_or_else(|| Error::decode(name, "column vanished"))?;
                extra.insert(name.clone(), ScalarValue::try_from_array(column, i)?);
            }

            let sparte: Sparte = decode_code(col::SPARTE, sparte.value(i))?;
            let unit: Unit = decode_code(col::UNIT, unit.value(i))?;
            let malo_id = decode_malo(malo.value(i))?;
            let code: ObisCode = decode_code(col::OBIS_CODE, obis.value(i))?;
            check_stored_unit(sparte, unit, &malo_id, &code)?;

            out.push(StoredReadings {
                malo_id,
                melo_id: match melo.is_null(i) {
                    true => None,
                    false => Some(decode_melo(melo.value(i))?),
                },
                obis_code: code,
                readings: Vec::new(),
                cadence,
                source,
                provenance: prov,
                sparte,
                unit,
                version: ScopedVersion::new(
                    VersionScope::parse(version_scope.value(i))?,
                    Version::from_i128(version.value(i))?,
                ),
                recorded_at: schema::instant(recorded_at.value(i))?,
                extra,
            });
        }

        let delivery = out.last_mut().expect("pushed above");
        delivery
            .readings
            .push(metering::series::reading::MeterReading {
                at: schema::instant(from.value(i))?,
                value: decimal_at(value, i, col::VALUE)?,
                quality: decode_code(col::QUALITY, quality.value(i))?,
                obis_code: Some(decode_code(col::OBIS_CODE, obis.value(i))?),
            });
    }

    Ok(out)
}

/// Canonicalise an OBIS code for storage.
///
/// **Storage holds the canonical form, and only the canonical form.** The column
/// is part of the merge key, so two spellings of one channel would mean a
/// correction could not supersede the value it corrects.
///
/// Parses with [`ObisCode`]'s lenient `FromStr` and writes its `Display`, which
/// is the one canonical spelling. Kept because applications writing to the hot
/// tier directly need it and should not have to reach past this crate to find
/// it. The hot table also enforces the canonical shape with a constraint, so a
/// mistake fails at the write.
pub fn canonical_obis(code: &str) -> Result<String> {
    code.parse::<ObisCode>()
        .map(|c| c.to_string())
        .map_err(|e| Error::encode(col::OBIS_CODE, format!("{code:?}: {e}")))
}

/// Parse a caller-supplied MaLo-ID.
///
/// The counterpart of [`canonical_obis`] for the other half of the merge key,
/// and the reason read entry points take `impl TryInto<MaloId>` rather than a
/// string: a `MaloId` already parsed by the caller passes through at no cost
/// (its `TryInto` is infallible), while a raw eleven digits off a market message
/// is checked here — length, Vergabestelle and check digit — instead of silently
/// selecting a measuring point that does not exist.
pub fn parse_malo<M>(malo_id: M) -> Result<MaloId>
where
    M: TryInto<MaloId>,
    M::Error: std::fmt::Display,
{
    malo_id
        .try_into()
        .map_err(|e| Error::encode(col::MALO_ID, e.to_string()))
}

/// Parse a caller-supplied MeLo-ID.
///
/// [`parse_malo`] for the other identifier a read narrows by. A
/// Zählpunktbezeichnung has **no check digit**, so what this catches is a
/// truncation, a padding and a casing — and the last is the one that matters
/// most, because storage holds the uppercase canonical form and a lower-case
/// literal in a `WHERE` clause matches nothing at all. Silently. A read that
/// returns an empty series looks exactly like a meter that reported nothing.
///
/// Generic for the same reason [`parse_malo`] is: a `MeloId` the caller already
/// holds — which is what a read of this store hands back — passes through
/// without a re-parse, while a `&str` or a `String` off a market message is
/// checked here.
pub fn parse_melo<M>(melo_id: M) -> Result<MeloId>
where
    M: TryInto<MeloId>,
    M::Error: std::fmt::Display,
{
    melo_id
        .try_into()
        .map_err(|e| Error::encode(col::MELO_ID, e.to_string()))
}

/// Build the Arrow [`Field`]s for extra deployment columns.
pub fn extra_field(name: &str, ty: crate::arrow::datatypes::DataType) -> Field {
    Field::new(name, ty, true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// PostgreSQL's `CHECK` guards the hot tier only; a delivery below the
    /// watermark goes to Iceberg, where a code outside the set is permanent.
    #[test]
    fn a_coded_columns_vocabulary_is_checked_at_encode() {
        let field = crate::config::coded_column("ingest_source", &["MSCONS", "SMGW"], true);
        let text = |s: &str| ScalarValue::Utf8(Some(s.to_string()));
        assert_eq!(
            check_declared_value(&field, text("SMGW")).unwrap(),
            text("SMGW")
        );
        assert!(check_declared_value(&field, ScalarValue::Utf8(None)).is_ok());
        for wrong in ["BOGUS", "mscons", "MSCONS,SMGW", ""] {
            let err = check_declared_value(&field, text(wrong)).unwrap_err();
            assert!(err.to_string().contains("ingest_source"), "{err}");
        }
    }
    use crate::arrow::datatypes::DataType;
    use crate::config::ValueCheck;
    use crate::ts;
    use metering::QualityFlag;
    use metering::Resolution;

    /// A batch whose `malo_id` column carries the given values.
    fn batch_with_malos(ids: &[&str]) -> RecordBatch {
        let schema = schema::storage_schema(&[]);
        let n = ids.len();
        let columns: Vec<ArrayRef> = schema
            .fields()
            .iter()
            .map(|f| match f.data_type() {
                crate::arrow::datatypes::DataType::Utf8 => {
                    if f.name() == col::MALO_ID {
                        Arc::new(StringArray::from(ids.to_vec())) as _
                    } else {
                        Arc::new(StringArray::from(vec!["x"; n])) as _
                    }
                }
                crate::arrow::datatypes::DataType::Timestamp(_, _) => {
                    Arc::new(TimestampMicrosecondArray::from(vec![0i64; n]).with_timezone("UTC"))
                        as _
                }
                crate::arrow::datatypes::DataType::Date32 => {
                    Arc::new(crate::arrow::array::Date32Array::from(vec![0i32; n])) as _
                }
                crate::arrow::datatypes::DataType::Decimal128(p, s) => Arc::new(
                    Decimal128Array::from(vec![0i128; n])
                        .with_precision_and_scale(*p, *s)
                        .unwrap(),
                ) as _,
                other => panic!("unhandled {other:?}"),
            })
            .collect();
        RecordBatch::try_new(schema, columns).unwrap()
    }

    #[test]
    fn distinct_malo_ids_counts_uniques_not_rows() {
        // The bloom filter is sized by distinct values, not row count; sizing it
        // by rows would over-allocate by two orders of magnitude at 96 intervals
        // per meter per day.
        let b = batch_with_malos(&["a", "a", "b", "c", "c", "c"]);
        assert_eq!(distinct_malo_ids(&[b]), 3);
    }

    #[test]
    fn distinct_malo_ids_spans_batches() {
        let a = batch_with_malos(&["a", "b"]);
        let b = batch_with_malos(&["b", "c"]);
        assert_eq!(distinct_malo_ids(&[a, b]), 3);
    }

    #[test]
    fn sorting_for_storage_produces_the_order_the_footer_declares() {
        // Two meters interleaved and out of time order, which is exactly what a
        // late correction assembled from a delivery looks like.
        let batch = batch_with_malos(&["b", "a", "b", "a"]);
        let starts = TimestampMicrosecondArray::from(vec![20i64, 30, 10, 5]).with_timezone("UTC");
        let index = batch.schema().index_of(col::FROM).unwrap();
        let mut columns = batch.columns().to_vec();
        columns[index] = Arc::new(starts);
        let batch = RecordBatch::try_new(batch.schema(), columns).unwrap();

        let sorted = sorted_for_storage(&batch).unwrap();

        let malo = column::<StringArray>(&sorted, col::MALO_ID).unwrap();
        let from = column::<TimestampMicrosecondArray>(&sorted, col::FROM).unwrap();
        let observed: Vec<(&str, i64)> = (0..sorted.num_rows())
            .map(|i| (malo.value(i), from.value(i)))
            .collect();
        assert_eq!(observed, vec![("a", 5), ("a", 30), ("b", 10), ("b", 20)]);
        assert_eq!(sorted.schema(), batch.schema());
    }

    #[test]
    fn sorting_for_storage_leaves_a_trivial_batch_alone() {
        for ids in [vec![], vec!["a"]] {
            let batch = batch_with_malos(&ids);
            let sorted = sorted_for_storage(&batch).unwrap();
            assert_eq!(sorted.num_rows(), batch.num_rows());
            assert_eq!(sorted.schema(), batch.schema());
        }
    }

    #[test]
    fn distinct_malo_ids_of_nothing_is_zero() {
        assert_eq!(distinct_malo_ids(&[]), 0);
    }

    const INGESTED_AT: Timestamp = Timestamp::constant(1785132000, 0); // 2026-07-27T06:00Z

    /// The scope an interval belongs to — always derived, never guessed.
    fn scope_for(interval: Timestamp) -> VersionScope {
        VersionScope::for_interval("9900000000003", interval, Sparte::Strom).unwrap()
    }

    /// A MaLo-ID from its canonical spelling — the check digit is real, so the
    /// literals in these tests are the ones the Bildungsvorschrift admits.
    fn malo(s: &str) -> MaloId {
        s.parse().expect("test MaLo-ID is well-formed")
    }

    fn source() -> MeasurementSource {
        MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: Some("MSG-1".to_string()),
            sender_mp_id: "9900000000003".parse().expect("a valid Marktpartner-ID"),
        }
    }

    fn series(intervals: Vec<MeterInterval>) -> StoredSeries {
        let first_start = intervals.first().map(|i| i.from()).unwrap_or(INGESTED_AT);
        StoredSeries {
            extra: BTreeMap::new(),
            sparte: Sparte::Strom,
            unit: Unit::KiloWattHour,
            series: {
                let mut s = MeasurementSeries::new(
                    malo("12345678905"),
                    "1-0:1.8.0".parse().ok(),
                    intervals,
                    source(),
                    // Injected rather than read from the clock, so a series
                    // built twice from the same inputs is identical.
                    INGESTED_AT,
                )
                .with_melo_id("DE0001234567890123456789012345678".parse().unwrap());
                s.resolution = Some(Resolution::QUARTER_HOUR);
                s
            },
            version: ScopedVersion::new(
                scope_for(first_start),
                Version::new(20_260_727_000_001).unwrap(),
            ),
            recorded_at: ts("2026-07-27T10:00Z"),
        }
    }

    #[test]
    fn an_interval_off_its_declared_grid_is_refused() {
        // Stored, it would be counted as one quarter-hour of 2 880 and could not
        // be read back as a series.
        let june = MeterInterval::new(
            ts("2026-05-31T22:00Z"),
            ts("2026-06-30T22:00Z"),
            Decimal::new(310, 0),
            QualityFlag::Measured,
        )
        .unwrap();
        let mut month = series(vec![june]);
        let err = to_record_batch(&[month.clone()]).unwrap_err().to_string();
        assert!(
            err.contains("PT15M") && err.contains("with_resolution"),
            "{err}"
        );

        // A calendar grid has no fixed length, and a series may declare none.
        for grid in [Some(Resolution::Month), None] {
            month.series.resolution = grid;
            to_record_batch(&[month.clone()]).unwrap_or_else(|e| panic!("{grid:?}: {e}"));
        }
    }

    #[test]
    fn a_nullable_extra_column_may_be_absent() {
        // Nullable attribute columns may be absent: a Bilanzkreis not yet
        // assigned, or a measuring point with no known occupant, is an
        // ordinary state.
        use crate::arrow::array::Array;

        let s = series(vec![quarter(
            ts("2026-07-20T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )]);
        let field = Field::new("bilanzkreis", DataType::Utf8, true);

        let batch = to_record_batch_with(&[s], std::slice::from_ref(&field)).unwrap();
        let column = batch.column_by_name("bilanzkreis").unwrap();
        assert_eq!(column.null_count(), 1, "absent means null, not an error");
    }

    #[test]
    fn a_batch_with_no_rows_keeps_its_declared_shape() {
        // A delivery whose series carry no intervals is ordinary. Building the
        // extra columns through `iter_to_array`, which refuses an empty
        // iterator, made a table *with* deployment columns fail on exactly the
        // input a table without them accepts.
        let field = Field::new("tenant", DataType::Utf8, false);

        let empty = to_record_batch_with(&[], std::slice::from_ref(&field)).unwrap();
        assert_eq!(empty.num_rows(), 0);
        assert_eq!(
            empty.schema(),
            schema::storage_schema(std::slice::from_ref(&field))
        );

        let no_intervals = series(vec![]);
        let batch = to_record_batch_with(&[no_intervals], std::slice::from_ref(&field)).unwrap();
        assert_eq!(batch.num_rows(), 0);
    }

    #[test]
    fn a_non_nullable_extra_column_must_be_supplied() {
        // Identity columns are validated non-nullable precisely so a missing
        // tenant cannot silently become a null that groups with everyone else.
        let s = series(vec![quarter(
            ts("2026-07-20T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )]);
        let field = Field::new("tenant", DataType::Utf8, false);

        let err = to_record_batch_with(&[s], std::slice::from_ref(&field)).unwrap_err();
        assert!(err.to_string().contains("tenant"), "{err}");
    }

    #[test]
    fn an_explicit_null_in_a_non_nullable_column_is_named() {
        // Without the check this fails inside Arrow with a message that does not
        // say which column was at fault.
        let s = series(vec![quarter(
            ts("2026-07-20T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )])
        .with_extra("tenant", ScalarValue::Utf8(None));
        let field = Field::new("tenant", DataType::Utf8, false);

        let err = to_record_batch_with(&[s], std::slice::from_ref(&field)).unwrap_err();
        assert!(err.to_string().contains("tenant"), "{err}");
        assert!(err.to_string().contains("null"), "{err}");
    }

    #[test]
    fn a_checked_column_parses_its_value_and_stores_the_canonical_spelling() {
        // The write is where a check character is still worth something: the
        // delivery that carried the code is in hand, and a settlement run a
        // month later can only name the row.
        let s = series(vec![quarter(
            ts("2026-07-20T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )])
        // Lowercase and padded — a shape a CSV or a hand-edited mapping
        // produces, and one that would be a *second* merge key if the column
        // were an identity one.
        .with_extra(
            "bilanzkreis",
            ScalarValue::Utf8(Some("  11xbk0000000001a  ".to_string())),
        );
        let field = crate::config::checked_column("bilanzkreis", ValueCheck::Eic(None), true);

        let batch = to_record_batch_with(&[s], std::slice::from_ref(&field)).unwrap();
        let stored = batch
            .column_by_name("bilanzkreis")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(stored.value(0), "11XBK0000000001A");
    }

    #[test]
    fn a_transposed_check_character_is_refused_at_the_write() {
        // `11XBK0000000001A` is a valid EIC; `...1B` is the same sixteen
        // characters with the check character wrong, which is exactly what a
        // typo or a transposition upstream produces. A plain string column
        // would have stored it.
        let s = series(vec![quarter(
            ts("2026-07-20T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )])
        .with_extra(
            "bilanzkreis",
            ScalarValue::Utf8(Some("11XBK0000000001B".to_string())),
        );
        let field = crate::config::checked_column("bilanzkreis", ValueCheck::Eic(None), true);

        let err = to_record_batch_with(&[s], std::slice::from_ref(&field))
            .unwrap_err()
            .to_string();
        assert!(err.contains("bilanzkreis"), "{err}");
        assert!(err.contains("an EIC"), "{err}");
        // The refusal is three parts and each does a different job: the column,
        // the domain's own message about the shape it wanted, and why a producer
        // will not get another chance to fix it.
        assert!(err.contains("check character"), "{err}");
    }

    #[test]
    fn every_scheme_refuses_a_value_in_the_same_three_parts() {
        // A checked column is a promise made to whoever supplies the value, and
        // a refusal that only says "invalid" sends them to the code. Each names
        // the column, carries the domain's own message, and closes with why the
        // check is at the write rather than at the read.
        for (scheme, bad) in [
            (ValueCheck::Eic(None), "11XBK0000000001B"),
            (ValueCheck::Malo, "41373559214"),
            (ValueCheck::Melo, "DE000123456789"),
            (ValueCheck::Bdew, "99009876543"),
        ] {
            let s = series(vec![quarter(
                ts("2026-07-20T00:00Z"),
                "1.5",
                QualityFlag::Measured,
            )])
            .with_extra("declared", ScalarValue::Utf8(Some(bad.to_string())));
            let field = crate::config::checked_column("declared", scheme, true);

            let err = to_record_batch_with(&[s], std::slice::from_ref(&field))
                .unwrap_err()
                .to_string();
            assert!(err.contains("declared"), "{scheme}: {err}");
            assert!(err.contains(bad), "{scheme}: {err}");
            assert!(err.contains(scheme.noun()), "{scheme}: {err}");
            assert!(err.ends_with(scheme.why()), "{scheme}: {err}");
        }
    }

    #[test]
    fn a_null_in_a_nullable_checked_column_is_not_parsed() {
        // Nullable means "may be absent", and absent is not "the empty string is
        // not an EIC".
        let s = series(vec![quarter(
            ts("2026-07-20T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )]);
        let field = crate::config::checked_column("bilanzkreis", ValueCheck::Eic(None), true);
        let batch = to_record_batch_with(&[s], std::slice::from_ref(&field)).unwrap();
        assert!(batch.column_by_name("bilanzkreis").unwrap().is_null(0));
    }

    #[test]
    fn a_value_check_this_build_does_not_know_is_refused_rather_than_ignored() {
        // A column declared as checked and written unchecked is the one outcome
        // the declaration exists to rule out — so an unrecognised declaration
        // fails the write rather than degrading to a plain string column.
        let s = series(vec![quarter(
            ts("2026-07-20T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )])
        .with_extra("odd", ScalarValue::Utf8(Some("anything".to_string())));
        let field = Field::new("odd", DataType::Utf8, true).with_metadata(
            std::collections::HashMap::from([(
                crate::config::VALUE_CHECK_KEY.to_string(),
                "IBAN".to_string(),
            )]),
        );

        let err = to_record_batch_with(&[s], std::slice::from_ref(&field))
            .unwrap_err()
            .to_string();
        assert!(err.contains("odd"), "{err}");
        assert!(err.contains("IBAN"), "{err}");

        // And a delivery that leaves the column null must not slip past it: the
        // declaration is wrong whatever this particular row holds.
        let absent = series(vec![quarter(
            ts("2026-07-20T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )]);
        assert!(
            to_record_batch_with(&[absent], std::slice::from_ref(&field)).is_err(),
            "an unrecognised declaration is a configuration fault, not a row's"
        );
    }

    fn quarter(from: Timestamp, kwh: &str, q: QualityFlag) -> MeterInterval {
        MeterInterval::new(
            from,
            from + jiff::SignedDuration::from_mins(15),
            kwh.parse().unwrap(),
            q,
        )
        .expect("a non-empty interval")
        .with_obis("1-0:1.8.0".parse().unwrap())
    }

    #[test]
    fn interval_must_span_at_least_one_stored_microsecond() {
        let start = ts("2026-07-20T00:00Z");
        let interval = |end| {
            let mut s = series(vec![
                MeterInterval::new(start, end, Decimal::ONE, QualityFlag::Measured).unwrap(),
            ]);
            s.series.resolution = None;
            s
        };
        let error = to_record_batch(&[interval(start + jiff::SignedDuration::from_nanos(999))])
            .unwrap_err();
        assert!(matches!(error, Error::Encode { what, .. } if what == col::TO));
        let batch =
            to_record_batch(&[interval(start + jiff::SignedDuration::from_micros(1))]).unwrap();
        assert_eq!(
            from_record_batch(&batch).unwrap()[0].series.intervals[0].to(),
            start + jiff::SignedDuration::from_micros(1)
        );
    }

    #[test]
    fn round_trip_preserves_a_simple_series() {
        let base = ts("2026-03-01T00:00Z");
        let input = series(vec![
            quarter(base, "1.234567", QualityFlag::Measured),
            quarter(
                base + jiff::SignedDuration::from_mins(15),
                "0.5",
                QualityFlag::Estimated,
            ),
        ]);

        let batch = to_record_batch(std::slice::from_ref(&input)).unwrap();
        assert_eq!(batch.num_rows(), 2);

        let out = from_record_batch(&batch).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].series.malo_id, input.series.malo_id);
        assert_eq!(out[0].series.melo_id, input.series.melo_id);
        assert_eq!(out[0].series.resolution, input.series.resolution);
        assert_eq!(out[0].version, input.version);
        assert_eq!(out[0].recorded_at, input.recorded_at);
        assert_eq!(out[0].series.intervals.len(), 2);
    }

    /// The same batch with one column's values replaced — the shape a row that
    /// something other than this crate wrote arrives in.
    fn with_column(batch: &RecordBatch, name: &str, values: Vec<&str>) -> RecordBatch {
        let index = batch.schema().index_of(name).unwrap();
        let mut columns = batch.columns().to_vec();
        columns[index] = Arc::new(StringArray::from(values));
        RecordBatch::try_new(batch.schema(), columns).unwrap()
    }

    #[test]
    fn a_non_canonical_obis_code_is_refused_on_decode() {
        // `obis_code` is in the merge key, so this is where the canonical-form
        // rule matters most: `ObisCode`'s `FromStr` takes leading zeros,
        // surrounding whitespace and the redundant `*255` storage group, and
        // `Display` collapses all of them onto one spelling. Read back leniently,
        // a row stored under any of the others is a channel that a correction —
        // keyed on the canonical form — would never supersede. The hot tier's
        // `CHECK` refuses them; Iceberg has no constraints, so this is its half.
        let input = series(vec![quarter(
            ts("2026-03-01T00:00Z"),
            "1.5",
            QualityFlag::Measured,
        )]);
        let batch = to_record_batch(&[input]).unwrap();
        assert!(
            from_record_batch(&batch).is_ok(),
            "the canonical form decodes"
        );

        for spelling in ["1-0:1.8.0*255", "01-0:1.8.0", " 1-0:1.8.0"] {
            let err = from_record_batch(&with_column(&batch, col::OBIS_CODE, vec![spelling]))
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("canonical"),
                "{spelling:?} was accepted or refused for the wrong reason: {err}"
            );
        }
    }

    #[test]
    fn round_trip_preserves_decimal_precision_exactly() {
        // No f64 anywhere in the path.
        let base = ts("2026-03-01T00:00Z");
        for raw in ["0.000001", "123456789012.345678", "-0.000001", "0"] {
            let input = series(vec![quarter(base, raw, QualityFlag::Measured)]);
            let batch = to_record_batch(std::slice::from_ref(&input)).unwrap();
            let out = from_record_batch(&batch).unwrap();
            let got = out[0].series.intervals[0].value();
            assert_eq!(
                got,
                raw.parse::<Decimal>().unwrap(),
                "value {raw} did not round-trip exactly"
            );
        }
    }

    #[test]
    fn value_precision_bounds_apply_after_exact_rescaling() {
        let max = 999_999_999_999_999_999i128;
        for scale in [0, 7, 18] {
            for raw in [-max, 0, max] {
                let value = Decimal::from_i128_with_scale(raw, scale as u32);
                assert_eq!(to_scaled_i128(value, scale).unwrap(), raw);
            }
            for raw in [max + 1, -(max + 1)] {
                let value = Decimal::from_i128_with_scale(raw, scale as u32);
                assert!(
                    matches!(to_scaled_i128(value, scale), Err(Error::Encode { what, .. }) if what == col::VALUE)
                );
            }
        }
        assert!(to_scaled_i128(Decimal::MAX, 18).is_err());
        assert_eq!(to_scaled_i128(Decimal::new(10, 8), 7).unwrap(), 1);
    }

    #[test]
    fn encoding_rejects_values_needing_more_precision_than_it_can_hold() {
        // Truncating silently would be the worst possible failure here.
        let base = ts("2026-03-01T00:00Z");
        let input = series(vec![quarter(base, "0.0000001", QualityFlag::Measured)]);
        assert!(matches!(
            to_record_batch(&[input]),
            Err(Error::Encode { .. })
        ));
    }

    #[test]
    fn round_trip_preserves_every_quality_flag() {
        // Substitute must never become Measured.
        let base = ts("2026-03-01T00:00Z");
        let flags = [
            QualityFlag::Measured,
            QualityFlag::Estimated,
            QualityFlag::Substituted,
            QualityFlag::Calculated,
            QualityFlag::Corrected,
            QualityFlag::Preliminary,
            QualityFlag::Faulty,
            QualityFlag::Unknown,
        ];
        let intervals: Vec<_> = flags
            .iter()
            .enumerate()
            .map(|(i, &q)| {
                quarter(
                    base + jiff::SignedDuration::from_mins(15 * i as i64),
                    "1.0",
                    q,
                )
            })
            .collect();

        let batch = to_record_batch(&[series(intervals)]).unwrap();
        let out = from_record_batch(&batch).unwrap();

        let got: Vec<_> = out[0]
            .series
            .intervals
            .iter()
            .map(|i| i.quality())
            .collect();
        assert_eq!(got, flags);
    }

    #[test]
    fn round_trip_preserves_irregular_interval_boundaries() {
        // A 100-interval autumn day survives with its irregular
        // boundaries intact, because `to` is stored rather than recomputed as
        // `from + resolution`.
        let dst_back = ts("2026-10-25T00:00Z");
        // Deliberately not 15 minutes.
        let odd = MeterInterval::new(
            dst_back,
            dst_back + jiff::SignedDuration::from_mins(37),
            "2.5".parse().unwrap(),
            QualityFlag::Measured,
        )
        .expect("a non-empty interval")
        .with_obis("1-0:1.8.0".parse().unwrap());

        let mut irregular = series(vec![odd.clone()]);
        irregular.series.resolution = None;
        let batch = to_record_batch(&[irregular]).unwrap();
        let out = from_record_batch(&batch).unwrap();

        assert_eq!(out[0].series.intervals[0].from(), odd.from());
        assert_eq!(out[0].series.intervals[0].to(), odd.to());
        assert_eq!(
            out[0].series.intervals[0].to() - out[0].series.intervals[0].from(),
            jiff::SignedDuration::from_mins(37)
        );
    }

    #[test]
    fn encoding_rejects_a_scope_that_does_not_cover_the_interval() {
        // The failure this prevents is silent: two versions of one reading in
        // different scopes cannot resolve against each other, so both survive
        // and every sum over them is inflated.
        let january = ts("2026-01-15T00:00Z");
        let mut input = series(vec![quarter(january, "1.0", QualityFlag::Measured)]);

        // Force the mistake this guards against: a scope keyed to the month the
        // correction was *delivered* rather than the month it describes.
        input.version = ScopedVersion::new(
            VersionScope::new("9900000000003", 2026, 7).unwrap(),
            Version::new(20_260_715_000_002).unwrap(),
        );
        assert!(matches!(
            to_record_batch(std::slice::from_ref(&input)),
            Err(Error::Encode { .. })
        ));

        // Derived from the interval, it encodes.
        input.version = ScopedVersion::new(
            VersionScope::for_interval("9900000000003", january, Sparte::Strom).unwrap(),
            Version::new(20_260_115_000_001).unwrap(),
        );
        assert!(to_record_batch(&[input]).is_ok());
    }

    #[test]
    fn version_zero_is_never_stored() {
        // Version 0 names an empty slot. A row stored there would satisfy a
        // conditional write that expects the slot empty, so a substitute would
        // land over a value its author never saw.
        let january = ts("2026-01-15T00:00Z");
        let mut input = series(vec![quarter(january, "1.0", QualityFlag::Measured)]);
        let scope = VersionScope::for_interval("9900000000003", january, Sparte::Strom).unwrap();
        input.version = ScopedVersion::new(scope.clone(), Version::ABSENT);
        let err = to_record_batch(std::slice::from_ref(&input)).unwrap_err();
        assert!(err.to_string().contains("version 0"), "{err}");

        // Its successor, the lowest stored version, encodes.
        input.version = ScopedVersion::new(scope, Version::new(1).unwrap());
        assert!(to_record_batch(&[input]).is_ok());
    }

    #[test]
    fn a_correction_derives_the_same_scope_as_the_value_it_corrects() {
        // Delivered later, but scoped to the interval — so the two are
        // comparable and the correction can win.
        let interval = ts("2026-03-01T00:00Z");
        let scope = VersionScope::for_interval("9900000000003", interval, Sparte::Strom).unwrap();

        let original = ScopedVersion::new(scope.clone(), Version::new(20_260_301_000_001).unwrap());
        let correction = ScopedVersion::new(scope, Version::new(20_260_415_000_002).unwrap());

        assert!(correction.supersedes(&original).unwrap());
    }

    #[test]
    fn a_non_positive_interval_cannot_reach_the_encoder() {
        // The encoder has no check of its own: `MeterInterval::new` refuses an
        // empty or inverted span, so one cannot be built to hand it. Pinned here
        // because the encoder relies on it.
        let base = ts("2026-03-01T00:00Z");
        for to in [base, base - jiff::SignedDuration::from_mins(15)] {
            assert!(MeterInterval::new(base, to, Decimal::ONE, QualityFlag::Measured).is_err());
        }
    }

    #[test]
    fn round_trip_preserves_source_variant_payload() {
        let base = ts("2026-03-01T00:00Z");
        let mut input = series(vec![quarter(base, "1.0", QualityFlag::Measured)]);
        input.series.source = MeasurementSource::SmgwDirectPush {
            device_id: "SMGW-42".to_string(),
            session_id: "S-1".to_string(),
        };

        let batch = to_record_batch(std::slice::from_ref(&input)).unwrap();
        let out = from_record_batch(&batch).unwrap();

        match &out[0].series.source {
            MeasurementSource::SmgwDirectPush {
                device_id,
                session_id,
            } => {
                assert_eq!(device_id, "SMGW-42");
                assert_eq!(session_id, "S-1");
            }
            other => panic!("source variant lost: {other:?}"),
        }
    }

    #[test]
    fn two_deliveries_sharing_a_version_do_not_merge_into_one_source() {
        // The corruption a hand-listed run key produced. Two deliveries for one
        // measuring point that happen to agree on version and scope — one MSCONS,
        // one from the gateway — folded into a single series carrying whichever
        // source sorted first, for *all* the intervals. The numbers stayed right
        // and the audit trail lied, which is the harder failure to find.
        let base = ts("2026-03-01T00:00Z");

        let mut mscons = series(vec![quarter(base, "1.0", QualityFlag::Measured)]);
        mscons.series.source = MeasurementSource::Mscons {
            pid: 13_005,
            message_ref: None,
            sender_mp_id: "9900000000003".parse().expect("a valid Marktpartner-ID"),
        };

        let mut gateway = series(vec![quarter(
            base + jiff::SignedDuration::from_mins(15),
            "2.0",
            QualityFlag::Measured,
        )]);
        gateway.series.source = MeasurementSource::SmgwDirectPush {
            device_id: "SMGW-42".to_string(),
            session_id: "S-1".to_string(),
        };
        // Same version, same scope, same measuring point: everything the old key
        // looked at agrees.
        assert_eq!(mscons.version, gateway.version);

        let batch = to_record_batch(&[mscons, gateway]).unwrap();
        let out = from_record_batch(&batch).unwrap();

        assert_eq!(out.len(), 2, "two deliveries, two series");
        assert!(matches!(
            out[0].series.source,
            MeasurementSource::Mscons { .. }
        ));
        assert!(matches!(
            out[1].series.source,
            MeasurementSource::SmgwDirectPush { .. }
        ));
    }

    #[test]
    fn a_decoded_series_is_one_channel() {
        // The MSCONS handbook defines a time series as one named series per OBIS
        // code. A run spanning two channels would put both under one series-level
        // `obis_code`, which claims a channel for values that are not on it.
        let base = ts("2026-03-01T00:00Z");
        let mut a = series(vec![quarter(base, "1.0", QualityFlag::Measured)]);
        a.series.obis_code = "1-0:1.8.0".parse().ok();
        a.series.intervals[0] = a.series.intervals[0]
            .clone()
            .with_obis("1-0:1.8.0".parse().unwrap());

        let mut b = series(vec![quarter(base, "2.0", QualityFlag::Measured)]);
        b.series.obis_code = "1-0:2.8.0".parse().ok();
        b.series.intervals[0] = b.series.intervals[0]
            .clone()
            .with_obis("1-0:2.8.0".parse().unwrap());

        let batch = to_record_batch(&[a, b]).unwrap();
        let out = from_record_batch(&batch).unwrap();

        assert_eq!(out.len(), 2);
        for decoded in &out {
            let channel = decoded.series.obis_code.expect("a channel");
            assert!(
                decoded
                    .series
                    .intervals
                    .iter()
                    .all(|i| i.obis() == Some(channel)),
                "every interval must be on the channel the series names"
            );
        }
    }

    #[test]
    fn source_kind_column_is_the_payloads_own_tag() {
        // The two columns spell one discriminator, and the spelling is the
        // domain's. A hand-written `match` here produced "mscons" while the
        // payload in the next column said "MSCONS", so an external engine
        // filtering on the only spelling it could see matched nothing.
        let base = ts("2026-03-01T00:00Z");
        let input = series(vec![quarter(base, "1.0", QualityFlag::Measured)]);
        let batch = to_record_batch(&[input]).unwrap();

        let column = |name: &str| {
            batch
                .column_by_name(name)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0)
                .to_string()
        };

        let kind = column(col::SOURCE_KIND);
        assert_eq!(kind, "MSCONS", "the tag `metering` itself writes");

        let payload: serde_json::Value = serde_json::from_str(&column(col::SOURCE_DETAIL)).unwrap();
        assert_eq!(
            payload.as_object().unwrap().keys().collect::<Vec<_>>(),
            vec![&kind],
            "the discriminant column must be the payload's own key"
        );
    }

    #[test]
    fn the_stored_json_representation_is_pinned() {
        // `source_detail` and `provenance` are **stored** JSON — in the hot
        // table's TEXT columns and in the cold tier's Parquet, which external
        // engines are meant to read directly. So their shape is not a wire
        // format that can be renegotiated between two versions of this crate: it
        // is on disk, under a retention measured in decades, and a change to it
        // is a change to data already written.
        //
        // Nothing else here would catch that. Every other test round-trips
        // through the *current* serde impl, so a retagged or renamed variant —
        // here or in a nested `metering` code — or a date-time feature flipped on
        // by some unrelated crate in the graph would pass all of them and break every stored row. This is the
        // one that fails instead, here, with the reason attached.
        let (kind, detail) = encode_source(&source()).unwrap();
        assert_eq!(kind, "MSCONS");
        assert_eq!(
            detail,
            r#"{"MSCONS":{"message_ref":"MSG-1","pid":13005,"sender_mp_id":"9900000000003"}}"#,
            "the stored shape of MeasurementSource changed. Rows already in \
             source_detail are in the old shape and will not decode — this is a \
             stored-data break, not a serialisation detail"
        );

        // The variant that embeds a *second* vocabulary, which is the one this
        // test exists for. `MeasurementSource::VirtualMeter` carries a
        // `VirtualMeterKind`, so `PV_SELF_CONSUMPTION` is a tag stored inside a
        // payload inside this column — and if it is ever retagged, `source_kind`
        // stays `VIRTUAL_METER` and agrees with itself while the payload silently
        // stops decoding. The discriminant check in `decode_source` cannot see
        // that; only this can.
        let (kind, detail) = encode_source(&MeasurementSource::VirtualMeter {
            rule: crate::delivery::VirtualMeterKind::PvSelfConsumption,
            source_ids: vec!["12345678905".to_string()],
        })
        .unwrap();
        assert_eq!(kind, "VIRTUAL_METER");
        assert_eq!(
            detail,
            r#"{"VIRTUAL_METER":{"rule":"PV_SELF_CONSUMPTION","source_ids":["12345678905"]}}"#,
            "a nested vocabulary in source_detail changed. Rows written for \
             virtual-meter series are in the old shape and no longer decode — and \
             source_kind still reads VIRTUAL_METER, so nothing else reports it"
        );

        // The audit trail, and its timestamp above all: this pins `delivery`'s
        // own RFC 3339 spelling, which no dependency's serde impl decides.
        let entry = ProvenanceEntry {
            occurred_at: ts("2026-03-01T00:00Z"),
            event_type: crate::delivery::ProvenanceEventType::Ingested,
            actor: "MSCONS".to_string(),
            note: None,
        };
        assert_eq!(
            encode_provenance(std::slice::from_ref(&entry)).unwrap(),
            r#"[{"occurred_at":"2026-03-01T00:00:00Z","event_type":"INGESTED","actor":"MSCONS","note":null}]"#,
            "the stored shape of a provenance entry changed. Rows already in the \
             provenance column are in the old shape — this is a stored-data \
             break, and an audit trail is the one column that must stay readable. \
             An `occurred_at` that is not RFC 3339 means `delivery`'s formatter changed"
        );

        // And it decodes back, which is the half that matters on the read path.
        assert_eq!(
            decode_provenance(&encode_provenance(std::slice::from_ref(&entry)).unwrap()).unwrap(),
            vec![entry],
        );
    }

    #[test]
    fn a_provenance_trail_survives_every_event_type_and_a_note() {
        // Derived from the type's own list, so an added event type is covered
        // without an edit here — the same rule the source tags follow.
        use crate::delivery::ProvenanceEventType;

        let trail: Vec<ProvenanceEntry> = ProvenanceEventType::ALL
            .iter()
            .enumerate()
            .map(|(i, event_type)| ProvenanceEntry {
                occurred_at: ts("2026-03-01T00:00Z") + jiff::SignedDuration::from_secs(i as i64),
                event_type: *event_type,
                actor: format!("actor-{i}"),
                note: (i % 2 == 0).then(|| format!("note {i}")),
            })
            .collect();

        assert_eq!(
            decode_provenance(&encode_provenance(&trail).unwrap()).unwrap(),
            trail,
        );
        assert_eq!(encode_provenance(&[]).unwrap(), "[]");
        assert_eq!(decode_provenance("[]").unwrap(), Vec::new());
    }

    #[test]
    fn a_malformed_provenance_column_fails_rather_than_decoding_to_nothing() {
        // The input is a string read back out of storage, which a file this crate
        // did not write may set to anything. Each is a decode error naming the
        // column and what is wrong with it, not a serde error naming a Rust type.
        for bad in [
            r#"{"occurred_at":"2026-03-01T00:00:00Z"}"#,
            r#"[{"event_type":"INGESTED","actor":"a","note":null}]"#,
            r#"[{"occurred_at":"the first of March","event_type":"INGESTED","actor":"a","note":null}]"#,
            r#"[{"occurred_at":"2026-03-01T00:00:00Z","event_type":"ingested","actor":"a","note":null}]"#,
            r#"[{"occurred_at":"2026-03-01T00:00:00Z","event_type":"INGESTED","actor":7,"note":null}]"#,
        ] {
            let err = decode_provenance(bad).expect_err("{bad}");
            assert!(
                err.to_string().contains(col::PROVENANCE) || err.to_string().contains("json"),
                "{bad}: {err}"
            );
        }
    }

    /// One value of **every** [`MeasurementSource`] variant.
    ///
    /// `encode_source` needs no edit for an added variant — it reads the
    /// tag off the payload — and that is exactly why the *tests* need one: a
    /// variant nothing here constructs is a shape of `source_detail` this crate
    /// has never written down, in a column under a decades-long retention
    /// obligation.
    ///
    /// The `match` below is what keeps the list honest. `MeasurementSource` is
    /// not `#[non_exhaustive]`, so a variant added to it makes the match
    /// non-exhaustive and **fails to compile** — which is the difference between
    /// a list that is complete and one that was complete when it was written.
    fn every_source_variant() -> Vec<MeasurementSource> {
        use crate::delivery::VirtualMeterKind;
        use metering::vee::substitute::{Method, Procedure, SubstitutionReason};

        let all = vec![
            source(),
            MeasurementSource::SmgwDirectPush {
                device_id: "d".into(),
                session_id: "s".into(),
            },
            MeasurementSource::ManualEntry {
                operator_id: "op".into(),
                reason: "dispute".into(),
            },
            MeasurementSource::AutoSubstitute {
                method: Method::Interpolation,
                procedure: Some(Procedure::Interpolation),
                reason: SubstitutionReason::CommunicationFailure,
            },
            MeasurementSource::RetroactiveCorrection {
                correction_ref: "COR-42".into(),
                corrected_by: "clearing".into(),
            },
            MeasurementSource::VirtualMeter {
                rule: VirtualMeterKind::PvSelfConsumption,
                source_ids: vec!["12345678905".into()],
            },
            MeasurementSource::EnergySharing {
                agreement_ref: "pool-7".into(),
                agreement_version: "v2".into(),
            },
            MeasurementSource::RedispatchImport {
                pid: 13_020,
                activation_ref: Some("ACT-7".into()),
            },
            // The session-derived variants. Their `Option` fields are worth
            // exercising both ways, since a `None` that serialised to an absent
            // key rather than a null would be a stored-shape change.
            MeasurementSource::ChargeDetailRecord {
                cdr_id: "CDR-1".into(),
                evse_id: Some("DE*ABC*E1234*1".into()),
            },
            MeasurementSource::ClockAlignedMeterValue {
                transaction_id: "TX-9".into(),
                evse_id: None,
            },
            MeasurementSource::DeviceLog {
                device_id: "wallbox-7".into(),
                register: Some("1-0:1.8.0".into()),
            },
        ];

        // Never called. It exists so the compiler checks the list above against
        // the enum, and it is a `match` rather than a count because a count
        // would pass while two entries described the same variant.
        fn _every_variant_is_above(s: &MeasurementSource) {
            match s {
                MeasurementSource::Mscons { .. }
                | MeasurementSource::SmgwDirectPush { .. }
                | MeasurementSource::ManualEntry { .. }
                | MeasurementSource::AutoSubstitute { .. }
                | MeasurementSource::RetroactiveCorrection { .. }
                | MeasurementSource::VirtualMeter { .. }
                | MeasurementSource::EnergySharing { .. }
                | MeasurementSource::RedispatchImport { .. }
                | MeasurementSource::ChargeDetailRecord { .. }
                | MeasurementSource::ClockAlignedMeterValue { .. }
                | MeasurementSource::DeviceLog { .. } => {}
            }
        }
        all
    }

    #[test]
    fn energy_sharing_requires_both_agreement_fields() {
        for (reference, version, missing) in [
            (" ", "v2", "agreement_ref"),
            ("pool-7", "", "agreement_version"),
        ] {
            let source = MeasurementSource::EnergySharing {
                agreement_ref: reference.into(),
                agreement_version: version.into(),
            };
            let write = encode_source(&source).unwrap_err();
            assert!(matches!(write, Error::Encode { ref reason, .. } if reason.contains(missing)));
            let detail = serde_json::to_string(&source).unwrap();
            let read = decode_source("ENERGY_SHARING", Some(&detail)).unwrap_err();
            assert!(matches!(read, Error::Decode { ref reason, .. } if reason.contains(missing)));
        }
    }

    #[test]
    fn every_source_variant_stores_the_tag_its_payload_carries() {
        let mut tags = Vec::new();
        for source in every_source_variant() {
            let (kind, detail) = encode_source(&source).unwrap();
            let payload: serde_json::Value = serde_json::from_str(&detail).unwrap();
            assert_eq!(
                payload.as_object().unwrap().keys().next().unwrap(),
                &kind,
                "{source:?}"
            );
            assert_eq!(decode_source(&kind, Some(&detail)).unwrap(), source);
            tags.push(kind);
        }

        // The tags themselves, because `source_kind` is a `GROUP BY` key and a
        // `WHERE` literal in every external engine reading the warehouse — the
        // one column of the pair a reader outside this process can see. A retag
        // keeps both columns agreeing with each other and stops old
        // rows decoding, and every round-trip test above would still pass: they
        // all read and write through the *same* impl.
        assert_eq!(
            tags,
            [
                "MSCONS",
                "SMGW_DIRECT_PUSH",
                "MANUAL_ENTRY",
                "AUTO_SUBSTITUTE",
                "RETROACTIVE_CORRECTION",
                "VIRTUAL_METER",
                "ENERGY_SHARING",
                "REDISPATCH_IMPORT",
                "CHARGE_DETAIL_RECORD",
                "CLOCK_ALIGNED_METER_VALUE",
                "DEVICE_LOG",
            ],
            "a source tag changed. It is the discriminant already written into \
             source_kind on every stored row, and the string every external \
             engine filters on — this is a stored-data break"
        );
    }

    /// The **whole** stored payload, spelled out.
    ///
    /// The tag assertion above covers the one column an external engine reads,
    /// and stops there. `source_detail` holds *nested* vocabularies —
    /// `AutoSubstitute` carries `metering`'s `Method` and `SubstitutionReason`,
    /// `VirtualMeter` this crate's `VirtualMeterKind` — and a rename inside one
    /// keeps both columns agreeing
    /// with each other while stopping every stored row from decoding. Neither
    /// the round-trip tests nor the tag test can see that: the first read and
    /// write through the same impl, the second watches only the outer tag.
    ///
    /// So the literals are here, and a rename fails with a diff naming it.
    /// They pin what *this* build writes; what earlier releases wrote is the
    /// stored-form corpus's to hold.
    #[test]
    fn every_source_payload_has_the_shape_already_on_disk() {
        let stored: Vec<String> = every_source_variant()
            .iter()
            .map(|s| encode_source(s).expect("encode").1)
            .collect();

        assert_eq!(
            stored,
            [
                r#"{"MSCONS":{"message_ref":"MSG-1","pid":13005,"sender_mp_id":"9900000000003"}}"#,
                r#"{"SMGW_DIRECT_PUSH":{"device_id":"d","session_id":"s"}}"#,
                r#"{"MANUAL_ENTRY":{"operator_id":"op","reason":"dispute"}}"#,
                r#"{"AUTO_SUBSTITUTE":{"method":"INTERPOLATION","procedure":"MVE008","reason":"COMMUNICATION_FAILURE"}}"#,
                r#"{"RETROACTIVE_CORRECTION":{"corrected_by":"clearing","correction_ref":"COR-42"}}"#,
                r#"{"VIRTUAL_METER":{"rule":"PV_SELF_CONSUMPTION","source_ids":["12345678905"]}}"#,
                r#"{"ENERGY_SHARING":{"agreement_ref":"pool-7","agreement_version":"v2"}}"#,
                r#"{"REDISPATCH_IMPORT":{"activation_ref":"ACT-7","pid":13020}}"#,
                r#"{"CHARGE_DETAIL_RECORD":{"cdr_id":"CDR-1","evse_id":"DE*ABC*E1234*1"}}"#,
                r#"{"CLOCK_ALIGNED_METER_VALUE":{"evse_id":null,"transaction_id":"TX-9"}}"#,
                r#"{"DEVICE_LOG":{"device_id":"wallbox-7","register":"1-0:1.8.0"}}"#,
            ],
            "the stored shape of source_detail changed. Rows already written stop \
             decoding — this is a stored-data break, not a wire-format one"
        );
    }

    #[test]
    fn no_stored_json_column_holds_a_floating_point_number() {
        // `source_detail` and `provenance` are the two columns this crate writes
        // as JSON rather than as a typed Arrow column, so they are the two where
        // a *representation* decided elsewhere in the build graph reaches disk.
        //
        // A float is the one that would not be noticed. An exact decimal written
        // as `30.0` reads back as `30.000000000000004` on some other engine's
        // parser, and settlement is money — the reason this crate uses
        // `Decimal128` for `value` in the first place. `metering` states the
        // representation on each of its own `Decimal` fields; this is the
        // storage-side half of that, and holds for whatever a future upstream
        // field turns out to be — including one inside an enum variant, which is
        // the shape easiest to miss.
        fn floats(v: &serde_json::Value, path: &str, found: &mut Vec<String>) {
            match v {
                serde_json::Value::Number(n) if n.is_f64() => found.push(format!("{path} = {n}")),
                serde_json::Value::Array(items) => {
                    for (i, item) in items.iter().enumerate() {
                        floats(item, &format!("{path}[{i}]"), found);
                    }
                }
                serde_json::Value::Object(fields) => {
                    for (k, item) in fields {
                        floats(item, &format!("{path}.{k}"), found);
                    }
                }
                _ => {}
            }
        }

        let mut found = Vec::new();
        for source in every_source_variant() {
            let (_, detail) = encode_source(&source).unwrap();
            floats(
                &serde_json::from_str(&detail).unwrap(),
                col::SOURCE_DETAIL,
                &mut found,
            );
        }
        let trail: Vec<ProvenanceEntry> = crate::delivery::ProvenanceEventType::ALL
            .iter()
            .map(|event_type| ProvenanceEntry {
                occurred_at: ts("2026-03-01T00:00Z"),
                event_type: *event_type,
                actor: "a".to_string(),
                note: Some("n".to_string()),
            })
            .collect();
        floats(
            &serde_json::from_str(&encode_provenance(&trail).unwrap()).unwrap(),
            col::PROVENANCE,
            &mut found,
        );

        assert!(
            found.is_empty(),
            "a stored JSON column carries a floating-point number: {found:?}. \
             Whatever it is, it is on disk under a retention measured in decades \
             and it does not round-trip exactly through every reader"
        );
    }

    #[test]
    fn a_non_canonical_code_is_refused_rather_than_normalised() {
        // `FromStr` is lenient on purpose — it trims, ignores case, and takes
        // `WÄRME` for `WAERME`. Right at an ingest boundary, wrong for storage:
        // these columns are `GROUP BY` keys, so two spellings of one commodity
        // are two rows in a completeness report. The hot tier's CHECK refuses
        // them; Iceberg has no constraints, so this is the read-side half.
        use metering::series::interval::Sparte;

        assert_eq!(
            decode_code::<Sparte>(col::SPARTE, "WAERME").unwrap(),
            Sparte::Waerme
        );
        for accepted_but_not_written in ["WÄRME", "waerme", " WAERME ", "Waerme"] {
            let err = decode_code::<Sparte>(col::SPARTE, accepted_but_not_written)
                .expect_err(accepted_but_not_written)
                .to_string();
            assert!(err.contains("WAERME"), "{err}");
            assert!(err.contains("canonical"), "{err}");
        }

        // The same for the other two coded columns.
        assert!(decode_code::<Unit>(col::UNIT, "KWH").is_ok());
        assert!(decode_code::<Unit>(col::UNIT, "kwh").is_err());
        assert!(decode_code::<QualityFlag>(col::QUALITY, "MEASURED").is_ok());
        assert!(decode_code::<QualityFlag>(col::QUALITY, "measured").is_err());

        // And an unknown code is still a plain parse failure.
        assert!(decode_code::<Sparte>(col::SPARTE, "FERNKAELTE").is_err());
    }

    #[test]
    fn every_code_this_crate_writes_decodes_back() {
        // The other half: the guard must not refuse anything the encoder emits.
        // Driven from `CODES` so a variant added upstream is covered without an
        // edit here.
        use metering::series::interval::Sparte;

        for code in Sparte::CODES {
            assert!(decode_code::<Sparte>(col::SPARTE, code).is_ok(), "{code}");
        }
        for code in Unit::CODES {
            assert!(decode_code::<Unit>(col::UNIT, code).is_ok(), "{code}");
        }
        for code in QualityFlag::CODES {
            assert!(
                decode_code::<QualityFlag>(col::QUALITY, code).is_ok(),
                "{code}"
            );
        }
    }

    #[test]
    fn a_resolution_is_stored_under_one_iso8601_spelling() {
        use metering::Resolution;

        // `PT900S` and `PT15M` are the same grid, and `Resolution`
        // normalises the first to the second on parse — so without the check a
        // foreign writer could split one meter across two completeness rows.
        assert_eq!(
            decode_resolution("PT15M").unwrap(),
            Resolution::QUARTER_HOUR
        );
        let err = decode_resolution("PT900S").unwrap_err().to_string();
        assert!(err.contains("PT15M"), "{err}");

        // Everything the encoder writes reads back.
        for r in [
            Resolution::QUARTER_HOUR,
            Resolution::Hour,
            Resolution::Day,
            Resolution::Month,
            Resolution::from_seconds(60).unwrap(),
        ] {
            assert_eq!(decode_resolution(&r.to_string()).unwrap(), r, "{r:?}");
        }

        // A grid is spelled in minutes. The seconds spelling is not a second name
        // for it, and a grid finer than a minute is not a grid storage holds.
        assert!(decode_resolution("PT60S").is_err());
        assert!(decode_resolution("PT1S").is_err());
    }

    /// Every VDE FNN procedure, spelled as the `MVE` id `source_detail` holds.
    ///
    /// The ids are literals, not `Procedure::as_str`: a test that asked the
    /// type how it spells itself would follow an upstream rename, and the rows
    /// already written would stop decoding with this test still green.
    #[test]
    fn every_procedure_is_stored_as_its_mve_id() {
        use metering::vee::substitute::{Method, Procedure, SubstitutionReason};

        let stored: Vec<serde_json::Value> = Procedure::ALL
            .into_iter()
            .map(Some)
            .chain([None])
            .map(|procedure| {
                let source = MeasurementSource::AutoSubstitute {
                    method: Method::Zero,
                    procedure,
                    reason: SubstitutionReason::CommunicationFailure,
                };
                let (_, detail) = encode_source(&source).unwrap();
                assert_eq!(
                    decode_source("AUTO_SUBSTITUTE", Some(&detail)).unwrap(),
                    source
                );
                serde_json::from_str::<serde_json::Value>(&detail).unwrap()["AUTO_SUBSTITUTE"]
                    ["procedure"]
                    .clone()
            })
            .collect();

        assert_eq!(
            stored,
            [
                "MVE001", "MVE002", "MVE003", "MVE004", "MVE005", "MVE006", "MVE007", "MVE008",
                "MVE009", "MVE010", "MVE011", "MVE012", "MVE013", "MVE014", "MVE015", "MVE016",
                "MVE017", "MVE018", "MVE019", "MVE020", "MVE021", "MVE022", "MVE023", "MVE024",
                "MVE025", "MVE026", "MVE027", "MVE028", "MVE029", "MVE030", "MVE031", "MVE032",
                "MVE033", "MVE034", "MVE035", "MVE036", "MVE037", "MVE038", "MVE039", "MVE040",
            ]
            .map(serde_json::Value::from)
            .into_iter()
            .chain([serde_json::Value::Null]) // absent: indexing a missing key yields Null
            .collect::<Vec<_>>(),
            "the stored spelling of a VDE FNN procedure changed — rows already \
             written stop decoding"
        );
    }

    /// Every substitution method, spelled as the code `source_detail` holds.
    /// Literals for the same reason as the procedure ids above.
    #[test]
    fn every_method_is_stored_as_its_code() {
        use metering::vee::substitute::{Method, SubstitutionReason};

        let stored: Vec<String> = Method::ALL
            .into_iter()
            .map(|method| {
                let source = MeasurementSource::AutoSubstitute {
                    method,
                    procedure: None,
                    reason: SubstitutionReason::CommunicationFailure,
                };
                let (_, detail) = encode_source(&source).unwrap();
                assert_eq!(
                    decode_source("AUTO_SUBSTITUTE", Some(&detail)).unwrap(),
                    source
                );
                serde_json::from_str::<serde_json::Value>(&detail).unwrap()["AUTO_SUBSTITUTE"]
                    ["method"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();

        assert_eq!(
            stored,
            [
                "INTERPOLATION",
                "VERGLEICHSWERT",
                "HOLD",
                "ZERO",
                "CALCULATED"
            ],
            "the stored spelling of a substitution method changed — rows already \
             written stop decoding"
        );
    }

    /// A substitute without a procedure is written exactly as the rows written
    /// before the field existed, and they read back as no procedure; an id
    /// `metering` does not define is refused
    /// rather than dropped, because a dropped id is a provenance that silently
    /// says less than what was written.
    #[test]
    fn a_substitute_without_a_procedure_keeps_the_spelling_rows_already_have_and_an_unknown_id_is_refused()
     {
        use metering::vee::substitute::{Method, SubstitutionReason};

        let before = r#"{"AUTO_SUBSTITUTE":{"method":"ZERO","reason":"COMMUNICATION_FAILURE"}}"#;
        let none = MeasurementSource::AutoSubstitute {
            method: Method::Zero,
            procedure: None,
            reason: SubstitutionReason::CommunicationFailure,
        };
        assert_eq!(
            decode_source("AUTO_SUBSTITUTE", Some(before)).unwrap(),
            none
        );
        assert_eq!(
            encode_source(&none).unwrap().1,
            before,
            "no procedure is spelled as the rows written before the field: one value, one spelling"
        );

        let unknown = r#"{"AUTO_SUBSTITUTE":{"method":"ZERO","procedure":"MVE999","reason":"COMMUNICATION_FAILURE"}}"#;
        let err = decode_source("AUTO_SUBSTITUTE", Some(unknown)).unwrap_err();
        assert!(
            matches!(err, Error::Decode { ref what, ref reason } if what == col::SOURCE_DETAIL && reason.contains("MVE999")),
            "{err:?}"
        );
    }

    #[test]
    fn decoding_rejects_discriminant_payload_mismatch() {
        assert!(
            decode_source(
                "MANUAL_ENTRY",
                Some(&serde_json::to_string(&source()).unwrap())
            )
            .is_err()
        );
        // A lowercase discriminant is a mismatch, not a silent accept.
        assert!(decode_source("mscons", Some(&serde_json::to_string(&source()).unwrap())).is_err());
    }

    #[test]
    fn multiple_series_group_back_correctly() {
        let base = ts("2026-03-01T00:00Z");
        let mut a = series(vec![quarter(base, "1.0", QualityFlag::Measured)]);
        a.series.malo_id = malo("11111111115");
        let mut b = series(vec![
            quarter(base, "2.0", QualityFlag::Measured),
            quarter(
                base + jiff::SignedDuration::from_mins(15),
                "3.0",
                QualityFlag::Measured,
            ),
        ]);
        b.series.malo_id = malo("22222222220");

        let batch = to_record_batch(&[a, b]).unwrap();
        assert_eq!(batch.num_rows(), 3);

        let out = from_record_batch(&batch).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].series.malo_id, malo("11111111115"));
        assert_eq!(out[0].series.intervals.len(), 1);
        assert_eq!(out[1].series.malo_id, malo("22222222220"));
        assert_eq!(out[1].series.intervals.len(), 2);
    }

    #[test]
    fn corrections_stay_separate_rows_rather_than_being_merged() {
        // Encoding must not resolve versions — that is the planner's job.
        let base = ts("2026-03-01T00:00Z");
        let mut v1 = series(vec![quarter(base, "1.0", QualityFlag::Measured)]);
        v1.version = ScopedVersion::new(scope_for(base), Version::new(20_260_701_000_001).unwrap());
        let mut v2 = series(vec![quarter(base, "9.0", QualityFlag::Corrected)]);
        v2.version = ScopedVersion::new(scope_for(base), Version::new(20_260_715_000_002).unwrap());

        let batch = to_record_batch(&[v1, v2]).unwrap();
        assert_eq!(
            batch.num_rows(),
            2,
            "correction must not overwrite the original"
        );

        let out = from_record_batch(&batch).unwrap();
        assert_eq!(out.len(), 2);
        assert!(out[1].version.supersedes(&out[0].version).unwrap());
    }

    #[test]
    fn round_trip_preserves_provenance() {
        // Provenance is not derivable, so dropping it would be silent data loss
        // in a store that claims regulatory audit value.
        use crate::delivery::ProvenanceEventType;

        let base = ts("2026-03-01T00:00Z");
        let mut input = series(vec![quarter(base, "1.0", QualityFlag::Measured)]);
        input
            .series
            .record_event(ProvenanceEventType::Ingested, "test-actor", INGESTED_AT);
        let expected = input.series.provenance.len();
        assert!(expected > 0);

        let batch = to_record_batch(std::slice::from_ref(&input)).unwrap();
        let out = from_record_batch(&batch).unwrap();

        assert_eq!(out[0].series.provenance.len(), expected);
        let last = out[0].series.provenance.last().unwrap();
        assert_eq!(last.actor, "test-actor");
    }

    #[test]
    fn worst_quality_is_derived_not_stored() {
        // `metering` computes this from the intervals on demand. Persisting it
        // would create a second source of truth that can disagree with them.
        let base = ts("2026-03-01T00:00Z");
        let input = series(vec![
            quarter(base, "1.0", QualityFlag::Measured),
            quarter(
                base + jiff::SignedDuration::from_mins(15),
                "1.0",
                QualityFlag::Faulty,
            ),
        ]);

        let batch = to_record_batch(std::slice::from_ref(&input)).unwrap();
        assert!(
            batch.column_by_name("worst_quality").is_none(),
            "derived field must not be a column"
        );

        let out = from_record_batch(&batch).unwrap();
        assert_eq!(out[0].series.worst_quality(), input.series.worst_quality());
    }

    #[test]
    fn obis_canonicalisation_is_idempotent() {
        // The property storage depends on: canonicalising twice changes nothing,
        // so a value read back and rewritten keeps the same merge key.
        let once = canonical_obis("1-0:1.8.0").unwrap();
        assert_eq!(canonical_obis(&once).unwrap(), once);
    }

    #[test]
    fn obis_short_and_canonical_spellings_converge() {
        // These are the same channel and must produce the same stored value, or
        // a correction written one way cannot supersede a value written the
        // other way.
        assert_eq!(
            canonical_obis("1-0:1.8.0").unwrap(),
            canonical_obis("1-0:1.8.0*255").unwrap()
        );
    }

    #[test]
    fn obis_canonicalisation_rejects_nonsense() {
        assert!(canonical_obis("not-an-obis-code").is_err());
        assert!(canonical_obis("").is_err());
    }

    #[test]
    fn the_encoder_always_writes_the_canonical_form() {
        let base = ts("2026-03-01T00:00Z");
        let input = series(vec![quarter(base, "1.0", QualityFlag::Measured)]);
        let batch = to_record_batch(&[input]).unwrap();

        let stored = batch
            .column_by_name(col::OBIS_CODE)
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0);
        assert_eq!(stored, canonical_obis("1-0:1.8.0").unwrap());
    }

    /// The `balancing_day` column of a batch, as dates.
    fn stored_days(batch: &RecordBatch) -> Vec<jiff::civil::Date> {
        let column = batch
            .column_by_name(col::BALANCING_DAY)
            .unwrap()
            .as_any()
            .downcast_ref::<crate::arrow::array::Date32Array>()
            .expect("date32 column");
        (0..column.len())
            .map(|i| schema::date_of(column.value(i)).expect("a stored day is in range"))
            .collect()
    }

    /// Make a series one of `sparte`, in its billing unit and under a code of it.
    fn relabel(stored: &mut StoredSeries, sparte: Sparte) {
        let code: ObisCode = match sparte {
            Sparte::Gas => "7-20:99.33.17",
            Sparte::Waerme => "6-0:1.0.0",
            Sparte::Wasser => "8-0:1.0.0",
            _ => "1-0:1.8.0",
        }
        .parse()
        .unwrap();
        stored.sparte = sparte;
        stored.unit = sparte.billing_unit();
        stored.series.obis_code = Some(code);
        for interval in &mut stored.series.intervals {
            *interval = interval.clone().with_obis(code);
        }
    }

    #[test]
    fn the_stored_balancing_day_is_the_calendars_answer_for_every_row() {
        // The answer to the one real objection to storing a derived value: it
        // can drift from what it was derived from. It cannot drift here as long
        // as this holds, so the property is asserted rather than argued —
        // against `metering`'s calendar, over every commodity, across a whole
        // DST weekend at quarter-hour grain.
        let mut at = ts("2026-10-24T00:00Z");
        let mut intervals = Vec::new();
        while at < ts("2026-10-26T00:00Z") {
            intervals.push(quarter(at, "1.0", QualityFlag::Measured));
            at += jiff::SignedDuration::from_mins(15);
        }

        for sparte in [Sparte::Strom, Sparte::Gas, Sparte::Waerme, Sparte::Wasser] {
            let mut s = series(intervals.clone());
            relabel(&mut s, sparte);
            // October, so the scope the encoder demands is October's.
            s.version = ScopedVersion::new(
                scope_for(intervals[0].from()),
                Version::new(20_261_024_000_001).unwrap(),
            );

            let batch = to_record_batch(&[s]).unwrap();
            let got = stored_days(&batch);
            assert_eq!(got.len(), intervals.len());
            for (interval, day) in intervals.iter().zip(got) {
                assert_eq!(
                    day,
                    crate::planner::balancing_day(interval.from(), sparte).unwrap(),
                    "{sparte} at {}",
                    interval.from()
                );
            }
        }
    }

    #[test]
    fn a_gas_series_crossing_0600_local_stores_two_different_days() {
        // The column is per row, not per series — which is why it belongs to the
        // interval columns. A gas delivery spanning the 06:00 boundary carries
        // two Gastage, and a series-level value would book half of it wrongly.
        let before = ts("2026-07-15T03:45Z"); // 05:45 local
        let after = ts("2026-07-15T04:00Z"); // 06:00 local

        let mut s = series(vec![
            quarter(before, "1.0", QualityFlag::Measured),
            quarter(after, "2.0", QualityFlag::Measured),
        ]);
        relabel(&mut s, Sparte::Gas);

        let batch = to_record_batch(&[s]).unwrap();
        assert_eq!(
            stored_days(&batch),
            vec![
                jiff::civil::date(2026, 7, 14),
                jiff::civil::date(2026, 7, 15)
            ],
            "the Gastag turns over at 06:00 local, mid-series"
        );

        // And the two rows still decode as **one** delivery: the day varies per
        // row, so it must not split the run.
        assert_eq!(from_record_batch(&batch).unwrap().len(), 1);
    }

    #[test]
    fn empty_input_produces_an_empty_batch_with_the_right_schema() {
        let batch = to_record_batch(&[]).unwrap();
        assert_eq!(batch.num_rows(), 0);
        assert_eq!(batch.schema(), schema::storage_schema(&[]));
        assert!(from_record_batch(&batch).unwrap().is_empty());
    }

    /// The OBIS code says what a register counts. kvarh or kW stored as `KWH`
    /// sums into an energy total, and no later check can tell.
    #[test]
    fn a_unit_the_code_does_not_name_is_refused() {
        let malo = "11111111115".parse().unwrap();
        let admits = |sparte, unit, code: &str| {
            let code: ObisCode = code.parse().unwrap();
            check_unit(sparte, unit, &malo, &code).is_ok()
        };
        for (sparte, unit, code) in [
            (Sparte::Strom, Unit::KiloWattHour, "1-0:1.8.0"),
            (Sparte::Strom, Unit::KiloVarHour, "1-0:3.8.0"),
            (Sparte::Strom, Unit::KiloWatt, "1-0:1.6.0"),
            // A gas volume, and the hourly energy converted from one.
            (Sparte::Gas, Unit::CubicMetre, "7-0:3.0.0"),
            (Sparte::Gas, Unit::KiloWattHour, "7-20:99.33.17"),
        ] {
            assert!(admits(sparte, unit, code), "{code} in {unit}");
        }
        for (sparte, unit, code) in [
            (Sparte::Strom, Unit::KiloWattHour, "1-0:3.8.0"),
            (Sparte::Strom, Unit::KiloWattHour, "1-0:1.6.0"),
            (Sparte::Strom, Unit::KiloVarHour, "1-0:1.8.0"),
            (Sparte::Wasser, Unit::KiloWattHour, "8-0:1.0.0"),
            (Sparte::Gas, Unit::KiloWattHour, "7-0:3.0.0"),
            (Sparte::Gas, Unit::CubicMetre, "7-20:99.33.17"),
            // The unit is the code's, the commodity is not.
            (Sparte::Gas, Unit::KiloVarHour, "1-0:3.8.0"),
            (Sparte::Waerme, Unit::KiloWattHour, "1-0:1.29.0"),
        ] {
            assert!(!admits(sparte, unit, code), "{code} in {unit}");
        }
        // Unnamed, the unit is the code's own.
        let reactive: ObisCode = "1-0:3.8.0".parse().unwrap();
        assert_eq!(
            default_unit(Sparte::Strom, Some(&reactive)),
            Unit::KiloVarHour
        );
        let volume: ObisCode = "7-0:3.0.0".parse().unwrap();
        assert_eq!(default_unit(Sparte::Gas, Some(&volume)), Unit::CubicMetre);
        // A stored row keeps the labels it was written with.
        for (sparte, unit, code) in [
            (Sparte::Strom, Unit::KiloWattHour, reactive),
            (Sparte::Gas, Unit::KiloWattHour, volume),
            (Sparte::Gas, Unit::KiloVarHour, reactive),
        ] {
            check_stored_unit(sparte, unit, &malo, &code).unwrap();
        }
    }
}
