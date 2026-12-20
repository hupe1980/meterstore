//! What a delivery is, beyond its values: where it came from and what happened
//! to it.
//!
//! `metering` describes a measurement — its interval, value, quality, unit and
//! calendar. The **origin** of a delivery and its **audit trail** are process
//! state rather than quantities, so they are this crate's: the store is what has
//! to answer, years later, which MSCONS a value arrived in.
//!
//! # These types are a stored form
//!
//! [`MeasurementSource`] is the `source_kind` and `source_detail` columns, and a
//! [`ProvenanceEntry`] trail is the `provenance` column, in PostgreSQL and in
//! every Parquet file under a retention measured in decades. Their `serde`
//! output is therefore not a wire format that two versions can renegotiate: a
//! renamed variant or field is a row that no longer decodes. Every derive here
//! states its spelling explicitly, the encoder pins each one byte for byte, and
//! the stored-form corpus holds every release to decoding what earlier ones
//! wrote.
//!
//! Where a payload nests a vocabulary the domain publishes —
//! [`Method`], [`SubstitutionReason`] and [`Procedure`] — the domain's own
//! strings are stored. [`VirtualMeterKind`] has no upstream
//! home, so it is owned here with its spelling frozen.

use jiff::Timestamp;
use metering::ids::BdewCode;
use metering::vee::substitute::{
    Method, Procedure, ReadingSubstitute, Substitute, SubstitutionReason,
};
use metering::{MaloId, MeloId, MeterInterval, ObisCode, QualityFlag, Resolution};
use serde::{Deserialize, Serialize};

/// How a delivery entered the system.
///
/// Externally tagged with `SCREAMING_SNAKE_CASE` tags, so a payload reads
/// `{"MSCONS": {…}}` and the encoder takes `source_kind` from that tag rather
/// than from a second spelling. An `Option` field serialises as `null`, never as
/// an absent key — except `AutoSubstitute::procedure`, whose field doc says why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MeasurementSource {
    /// An EDIFACT MSCONS message — the standard market-communication path.
    Mscons {
        /// The MSCONS Prüfidentifikator, e.g. 13005.
        pid: u32,
        /// The EDIFACT message reference.
        message_ref: Option<String>,
        /// The Marktpartner-ID of the sending network or metering operator.
        sender_mp_id: BdewCode,
    },
    /// Pushed by a smart-meter gateway directly, outside EDIFACT.
    SmgwDirectPush {
        /// The gateway's device ID.
        device_id: String,
        /// The session ID, for idempotency.
        session_id: String,
    },
    /// Entered by an operator.
    ManualEntry {
        /// Who entered it.
        operator_id: String,
        /// Why.
        reason: String,
    },
    /// A substitute value formed by `metering::vee::substitute`.
    ///
    /// Build it from the slot with [`From<&Substitute>`](#impl-From%3C%26Substitute%3E-for-MeasurementSource),
    /// which carries all three fields, rather than restating them.
    AutoSubstitute {
        /// The method that formed it.
        method: Method,
        /// The VDE FNN procedure, stored as its `MVE` id: what
        /// [`Procedure`] names, with its meaning and clause. `None` where
        /// `metering` gives none — outside the Strom chain and for an outage.
        ///
        /// The one `Option` written as an **absent key** rather than `null`:
        /// a substitute without a procedure is then spelled exactly as every
        /// substitute row written before the field existed, so one stored
        /// value keeps one spelling and the stored-form corpus holds those rows
        /// byte for byte. A JSON path reads an absent key and `null` alike.
        #[serde(skip_serializing_if = "Option::is_none")]
        procedure: Option<Procedure>,
        /// Why a substitute was needed.
        reason: SubstitutionReason,
    },
    /// A correction applied after an earlier value was found wrong.
    RetroactiveCorrection {
        /// The correction's reference.
        correction_ref: String,
        /// Who corrected it.
        corrected_by: String,
    },
    /// Computed from other meters' series.
    VirtualMeter {
        /// How the inputs were combined.
        rule: VirtualMeterKind,
        /// The MaLo-IDs it was computed from.
        source_ids: Vec<String>,
    },
    /// A share computed with [`metering::allocation::sharing::allocate`].
    /// The reference and revision identify the application's immutable agreement
    /// record, including the plant order and the participating meters.
    EnergySharing {
        /// Nonblank, opaque identifier of the allocation agreement.
        agreement_ref: String,
        /// Nonblank revision of the agreement applied to these intervals.
        agreement_version: String,
    },
    /// Imported from Redispatch 2.0.
    RedispatchImport {
        /// The Prüfidentifikator of the carrying message.
        pid: u32,
        /// The activation's reference, if any.
        activation_ref: Option<String>,
    },
    /// An e-mobility charge detail record.
    ChargeDetailRecord {
        /// The CDR's ID.
        cdr_id: String,
        /// The EVSE, if known.
        evse_id: Option<String>,
    },
    /// A clock-aligned meter value from a charging station.
    ClockAlignedMeterValue {
        /// The charging transaction.
        transaction_id: String,
        /// The EVSE, if known.
        evse_id: Option<String>,
    },
    /// Read from a device's own log.
    DeviceLog {
        /// The device.
        device_id: String,
        /// The register read, if named.
        register: Option<String>,
    },
}

impl MeasurementSource {
    /// A human-readable name for the origin — the `actor` of the `INGESTED`
    /// entry [`MeasurementSeries::new`] records.
    #[must_use]
    pub fn label(&self) -> &'static str {
        match self {
            Self::Mscons { .. } => "MSCONS",
            Self::SmgwDirectPush { .. } => "SMGW-Direktpush",
            Self::ManualEntry { .. } => "Manuelle Eingabe",
            Self::AutoSubstitute { .. } => "Automatischer Ersatzwert",
            Self::RetroactiveCorrection { .. } => "Nachträgliche Korrektur",
            Self::VirtualMeter { .. } => "Virtueller Zähler",
            Self::EnergySharing { .. } => "Energy Sharing",
            Self::RedispatchImport { .. } => "Redispatch 2.0",
            Self::ChargeDetailRecord { .. } => "Ladevorgang (CDR)",
            Self::ClockAlignedMeterValue { .. } => "Ladepunkt-Zählwert",
            Self::DeviceLog { .. } => "Gerätelog",
        }
    }
}

/// The stored origin of one substitute slot: its method, reason and procedure.
///
/// ```
/// use metering::prelude::*;
/// use metering::vee::substitute::{Procedure, SubstitutionReason};
/// use meterstore::delivery::MeasurementSource;
///
/// let day = DayBoundary::Strom.day(date(2026, 6, 1)).unwrap();
/// let slots = day
///     .intervals(Resolution::QUARTER_HOUR)
///     .enumerate()
///     .filter(|(i, _)| !(40..44).contains(i)) // one hour missing
///     .map(|(_, slot)| MeterInterval::quarter_hour(slot.start(), dec!(1), QualityFlag::Measured))
///     .collect::<Result<Vec<_>, _>>()?;
/// let series = Series::new(Resolution::QUARTER_HOUR, DayBoundary::Strom, slots)?;
/// let report = validate(&series, &Rules::strom(day, "2026-07-01T00:00Z".parse()?, None));
/// let policy = Policy::strom(Fristenkalender::default(), SubstitutionReason::CommunicationFailure);
/// let filled = substitute(&series, &report, &policy)?;
///
/// let source = MeasurementSource::from(&filled.substitutes[0]);
/// assert!(matches!(
///     source,
///     MeasurementSource::AutoSubstitute { procedure: Some(Procedure::Interpolation), .. }
/// ));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
impl From<&Substitute> for MeasurementSource {
    fn from(slot: &Substitute) -> Self {
        Self::AutoSubstitute {
            method: slot.method,
            procedure: slot.procedure,
            reason: slot.reason,
        }
    }
}

/// The stored provenance of a register reading `metering` formed after the
/// Zählerstand chain (MVE016–MVE029, or the held value MVE031): the procedure
/// always, and the method it implies, so neither is restated by hand.
///
/// ```
/// use metering::prelude::*;
/// use metering::series::reading::MeterReading;
/// use metering::vee::substitute::{
///     Method, Procedure, ReadingPolicy, SubstitutionReason, substitute_readings,
/// };
/// use meterstore::delivery::MeasurementSource;
///
/// // The Hinweis's example for MVE024: three months between two readings.
/// let readings = [
///     MeterReading::measured("2025-09-30T22:00Z".parse()?, dec!(1203.802)),
///     MeterReading::measured("2026-01-31T23:00Z".parse()?, dec!(11219.422)),
/// ];
/// let needed = ["2025-10-31T23:00Z".parse()?];
/// let policy = ReadingPolicy::strom(SubstitutionReason::CommunicationFailure);
/// let filled = substitute_readings(&readings, &needed, &policy)?;
///
/// assert_eq!(
///     MeasurementSource::from(&filled.substitutes[0]),
///     MeasurementSource::AutoSubstitute {
///         method: Method::Interpolation,
///         procedure: Some(Procedure::ReadingInterpolation),
///         reason: SubstitutionReason::CommunicationFailure,
///     }
/// );
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
impl From<&ReadingSubstitute> for MeasurementSource {
    fn from(reading: &ReadingSubstitute) -> Self {
        Self::AutoSubstitute {
            method: reading.procedure.method(),
            procedure: Some(reading.procedure),
            reason: reading.reason,
        }
    }
}

/// How a virtual meter combined its inputs.
///
/// Owned here because the domain does not model virtual meters, and a
/// `VIRTUAL_METER` row must still say what it was. Frozen: a variant may be
/// added, never renamed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VirtualMeterKind {
    /// The sum of the inputs.
    Sum,
    /// One input minus the others.
    Residual,
    /// PV self-consumption: generation minus feed-in.
    PvSelfConsumption,
    /// GGV allocation by a constant key.
    GgvConstantAllocation,
    /// GGV allocation in proportion to consumption.
    GgvProportionalAllocation,
}

impl VirtualMeterKind {
    /// Every kind, in declaration order.
    pub const ALL: [Self; 5] = [
        Self::Sum,
        Self::Residual,
        Self::PvSelfConsumption,
        Self::GgvConstantAllocation,
        Self::GgvProportionalAllocation,
    ];
}

/// One event in a delivery's audit trail.
///
/// Fields serialise in declaration order, and `occurred_at` as RFC 3339 —
/// formatted here rather than by `jiff`'s own impl, which exists only where
/// some crate in the graph enables `jiff/serde` and spells the instant as
/// `jiff` chooses. The on-disk shape of an audit trail is this crate's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProvenanceEntry {
    /// When it happened.
    #[serde(with = "rfc3339")]
    pub occurred_at: Timestamp,
    /// What happened.
    pub event_type: ProvenanceEventType,
    /// Who or what did it.
    pub actor: String,
    /// A free-text note.
    pub note: Option<String>,
}

/// What a [`ProvenanceEntry`] records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProvenanceEventType {
    /// The delivery was received.
    Ingested,
    /// Its quality was assessed.
    QualityAssessed,
    /// A substitute was formed for it.
    SubstituteGenerated,
    /// It was corrected.
    Corrected,
    /// It was archived.
    Archived,
    /// Its subject was pseudonymised.
    Anonymised,
}

impl ProvenanceEventType {
    /// Every event type, in declaration order.
    pub const ALL: [Self; 6] = [
        Self::Ingested,
        Self::QualityAssessed,
        Self::SubstituteGenerated,
        Self::Corrected,
        Self::Archived,
        Self::Anonymised,
    ];
}

/// One delivery of interval values for one measuring point.
///
/// The values are `metering`'s [`MeterInterval`]s; everything around them —
/// the identifiers, the declared grid, the origin and the trail — is what the
/// store keeps alongside.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasurementSeries {
    /// The Marktlokation.
    pub malo_id: MaloId,
    /// The Messlokation, if known.
    pub melo_id: Option<MeloId>,
    /// The channel, where every interval shares one.
    pub obis_code: Option<ObisCode>,
    /// The declared grid. Defaults to the channel's own.
    pub resolution: Option<Resolution>,
    /// How the delivery entered the system.
    pub source: MeasurementSource,
    /// The values, ascending by start.
    pub intervals: Vec<MeterInterval>,
    /// The audit trail, oldest first.
    pub provenance: Vec<ProvenanceEntry>,
}

impl MeasurementSeries {
    /// A delivery, with an `INGESTED` entry stamped `ingested_at`.
    ///
    /// The instant is a parameter rather than a clock read, so two series built
    /// from equal inputs are equal — which is what makes a stored round trip
    /// testable by equality.
    #[must_use]
    pub fn new(
        malo_id: MaloId,
        obis_code: Option<ObisCode>,
        intervals: Vec<MeterInterval>,
        source: MeasurementSource,
        ingested_at: Timestamp,
    ) -> Self {
        let actor = source.label().to_owned();
        Self {
            malo_id,
            melo_id: None,
            obis_code,
            resolution: obis_code.and_then(|o| o.default_resolution()),
            source,
            intervals,
            provenance: vec![ProvenanceEntry {
                occurred_at: ingested_at,
                event_type: ProvenanceEventType::Ingested,
                actor,
                note: None,
            }],
        }
    }

    /// Name the Messlokation.
    #[must_use]
    pub fn with_melo_id(mut self, melo_id: MeloId) -> Self {
        self.melo_id = Some(melo_id);
        self
    }

    /// Declare the grid, overriding the channel's default.
    #[must_use]
    pub const fn with_resolution(mut self, resolution: Resolution) -> Self {
        self.resolution = Some(resolution);
        self
    }

    /// The worst quality across the values, or `UNKNOWN` for none.
    ///
    /// Derived on demand rather than stored: a stored copy is a second source of
    /// truth that any edit to `intervals` invalidates.
    #[must_use]
    pub fn worst_quality(&self) -> QualityFlag {
        QualityFlag::worst_of(self.intervals.iter().map(MeterInterval::quality))
    }

    /// Append an event to the trail.
    pub fn record_event(
        &mut self,
        event_type: ProvenanceEventType,
        actor: impl Into<String>,
        occurred_at: Timestamp,
    ) {
        self.provenance.push(ProvenanceEntry {
            occurred_at,
            event_type,
            actor: actor.into(),
            note: None,
        });
    }
}

/// An instant as RFC 3339, in a human-readable format and a binary one alike.
///
/// Stated on the field rather than left to `jiff`'s own `serde` impl, which is
/// feature-gated: the stored spelling of an audit trail must not depend on what
/// else in the build graph turned a feature on. This column is only ever JSON,
/// and a second representation would be a second thing to keep stable.
mod rfc3339 {
    use jiff::Timestamp;
    use serde::{Deserialize, Deserializer, Serializer, de};

    pub(super) fn serialize<S: Serializer>(
        value: &Timestamp,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Timestamp, D::Error> {
        let text = <std::borrow::Cow<'_, str>>::deserialize(deserializer)?;
        text.parse::<Timestamp>().map_err(de::Error::custom)
    }
}
