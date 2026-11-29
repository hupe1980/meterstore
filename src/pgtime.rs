//! PostgreSQL's `timestamptz` and `date`, encoded from `jiff` directly.
//!
//! The driver has no `jiff` support, and borrowing another date-time crate's
//! would put a second stack in the build and a conversion on every decoded cell.
//! The wire form is small and fixed: `timestamptz` is microseconds since
//! 2000-01-01T00:00:00Z as an `i64`, `date` is days since 2000-01-01 as an
//! `i32`, and `±infinity` is the type's extreme value. Both newtypes are private
//! — no published signature names them, as none names a `sqlx` type.
//!
//! Encoding floors to the microsecond, the rule `encode::schema` applies to the
//! Arrow column, so a value reaches both tiers as the same instant. That rule is
//! why this is not `jiff-sqlx`: its encoder truncates toward 2000-01-01, which
//! rounds a sub-microsecond instant before that epoch *up*, into a different
//! microsecond than the cold tier stores.

use jiff::Timestamp;
use jiff::civil::Date;
use sqlx::encode::IsNull;
use sqlx::error::BoxDynError;
use sqlx::postgres::{
    PgArgumentBuffer, PgHasArrayType, PgTypeInfo, PgValueFormat, PgValueRef, Postgres,
};
use sqlx::{Decode, Encode, Type};

/// 2000-01-01T00:00:00Z as Unix microseconds.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;
/// 2000-01-01, the `date` epoch.
const PG_EPOCH_DATE: Date = jiff::civil::date(2000, 1, 1);

/// An instant bound to or decoded from a `timestamptz` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PgTimestamp(pub(crate) Timestamp);

/// A calendar date bound to or decoded from a `date` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PgDate(pub(crate) Date);

/// Microseconds since the PostgreSQL epoch, floored as [`micros`] floors.
///
/// [`micros`]: crate::encode::schema::micros
pub(crate) fn to_pg_micros(ts: Timestamp) -> i64 {
    // Every `jiff::Timestamp` fits: its range is ±9999 years, about 2^58 µs.
    crate::encode::schema::micros(ts) - PG_EPOCH_MICROS
}

/// The instant `micros` after the PostgreSQL epoch, or an error naming why not.
pub(crate) fn from_pg_micros(micros: i64) -> Result<Timestamp, String> {
    match micros {
        i64::MAX => Err("timestamptz 'infinity' has no instant".into()),
        i64::MIN => Err("timestamptz '-infinity' has no instant".into()),
        _ => micros
            .checked_add(PG_EPOCH_MICROS)
            .ok_or_else(|| format!("timestamptz {micros} µs is out of range"))
            .and_then(|unix| {
                Timestamp::from_microsecond(unix)
                    .map_err(|e| format!("timestamptz {micros} µs is out of range: {e}"))
            }),
    }
}

/// Days since the PostgreSQL `date` epoch.
pub(crate) fn to_pg_days(date: Date) -> i32 {
    // ±9999 years is about 3.7 million days: always an `i32`.
    (date.duration_since(PG_EPOCH_DATE).as_secs() / 86_400) as i32
}

/// The date `days` after the PostgreSQL epoch, or an error naming why not.
pub(crate) fn from_pg_days(days: i32) -> Result<Date, String> {
    match days {
        i32::MAX => Err("date 'infinity' has no calendar day".into()),
        i32::MIN => Err("date '-infinity' has no calendar day".into()),
        _ => PG_EPOCH_DATE
            .checked_add(jiff::SignedDuration::from_hours(24 * i64::from(days)))
            .map_err(|e| format!("date {days} days is out of range: {e}")),
    }
}

impl Type<Postgres> for PgTimestamp {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_name("timestamptz")
    }
}

impl PgHasArrayType for PgTimestamp {
    fn array_type_info() -> PgTypeInfo {
        PgTypeInfo::with_name("_timestamptz")
    }
}

impl Encode<'_, Postgres> for PgTimestamp {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        Encode::<Postgres>::encode(to_pg_micros(self.0), buf)
    }

    fn size_hint(&self) -> usize {
        size_of::<i64>()
    }
}

impl<'r> Decode<'r, Postgres> for PgTimestamp {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        match value.format() {
            PgValueFormat::Binary => {
                let micros = <i64 as Decode<Postgres>>::decode(value)?;
                Ok(Self(from_pg_micros(micros)?))
            }
            // Only a simple-protocol query answers in text; PostgreSQL prints
            // `2026-07-20 00:00:00+00` in the session's zone, which `jiff`
            // reads with its offset.
            PgValueFormat::Text => {
                let text = value.as_str()?;
                Ok(Self(text.parse::<Timestamp>().map_err(|e| {
                    format!("timestamptz {text:?} is not an instant: {e}")
                })?))
            }
        }
    }
}

impl Type<Postgres> for PgDate {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_name("date")
    }
}

impl PgHasArrayType for PgDate {
    fn array_type_info() -> PgTypeInfo {
        PgTypeInfo::with_name("_date")
    }
}

impl Encode<'_, Postgres> for PgDate {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        Encode::<Postgres>::encode(to_pg_days(self.0), buf)
    }

    fn size_hint(&self) -> usize {
        size_of::<i32>()
    }
}

impl<'r> Decode<'r, Postgres> for PgDate {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        match value.format() {
            PgValueFormat::Binary => {
                let days = <i32 as Decode<Postgres>>::decode(value)?;
                Ok(Self(from_pg_days(days)?))
            }
            PgValueFormat::Text => {
                let text = value.as_str()?;
                Ok(Self(text.parse::<Date>().map_err(|e| {
                    format!("date {text:?} is not a calendar day: {e}")
                })?))
            }
        }
    }
}

/// A stored value the driver could not decode, as the crate's
/// [`Decode`](crate::Error::Decode).
///
/// Not [`Storage`](crate::Error::Storage): that one is retryable, and a value
/// that does not decode — `'infinity'` in a `timestamptz`, a date past the
/// type's range — decodes no better on the next attempt.
pub(crate) fn decode_failure(e: &sqlx::Error) -> Option<crate::Error> {
    match e {
        sqlx::Error::ColumnDecode { index, source } => Some(crate::Error::decode(
            format!("column {index}"),
            source.to_string(),
        )),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ts(s: &str) -> Timestamp {
        s.parse().unwrap()
    }

    #[test]
    fn the_postgres_epoch_is_zero_on_both_types() {
        assert_eq!(to_pg_micros(ts("2000-01-01T00:00:00Z")), 0);
        assert_eq!(to_pg_days(jiff::civil::date(2000, 1, 1)), 0);
        assert_eq!(from_pg_micros(0).unwrap(), ts("2000-01-01T00:00:00Z"));
        assert_eq!(from_pg_days(0).unwrap(), jiff::civil::date(2000, 1, 1));
    }

    #[test]
    fn instants_either_side_of_both_epochs_round_trip() {
        for s in [
            "1969-12-31T23:59:59.999999Z",
            "1970-01-01T00:00:00Z",
            "1999-12-31T23:59:59.999999Z",
            "2026-03-29T01:00:00Z",
            "2026-10-25T00:45:00Z",
        ] {
            let t = ts(s);
            assert_eq!(from_pg_micros(to_pg_micros(t)).unwrap(), t, "{s}");
        }
        // Both ends of the type, floored to the microsecond a column stores.
        for edge in [Timestamp::MIN, Timestamp::MAX] {
            let stored = Timestamp::from_microsecond(edge.as_microsecond()).unwrap();
            assert_eq!(
                from_pg_micros(to_pg_micros(stored)).unwrap(),
                stored,
                "{edge}"
            );
        }
        assert_eq!(to_pg_micros(ts("1999-12-31T23:59:59.999999Z")), -1);
        assert_eq!(to_pg_days(jiff::civil::date(1999, 12, 31)), -1);
        assert_eq!(to_pg_days(jiff::civil::date(2026, 7, 20)), 9697);
    }

    #[test]
    fn a_sub_microsecond_instant_floors_on_both_sides_of_1970() {
        // The same floor `encode::schema` applies: truncation toward zero would
        // round the pre-1970 instant up into the next microsecond.
        assert_eq!(
            to_pg_micros(ts("2026-07-20T00:00:00.000000999Z")),
            to_pg_micros(ts("2026-07-20T00:00:00Z"))
        );
        assert_eq!(
            to_pg_micros(ts("1969-12-31T23:59:59.999999001Z")),
            to_pg_micros(ts("1969-12-31T23:59:59.999999Z"))
        );
        assert_eq!(
            to_pg_micros(ts("1969-12-31T23:59:59.999999999Z")),
            to_pg_micros(ts("1969-12-31T23:59:59.999999Z"))
        );
        // And on both sides of PostgreSQL's own epoch: truncating the offset
        // from 2000-01-01 instead would put this instant at 0, not -1.
        assert_eq!(to_pg_micros(ts("1999-12-31T23:59:59.9999995Z")), -1);
    }

    #[test]
    fn an_undecodable_column_is_a_decode_error_and_not_retried() {
        let e = sqlx::Error::ColumnDecode {
            index: "\"recorded_at\"".into(),
            source: from_pg_micros(i64::MAX).unwrap_err().into(),
        };
        let mapped = decode_failure(&e).expect("a column decode failure");
        assert!(matches!(mapped, crate::Error::Decode { .. }), "{mapped:?}");
        assert!(!mapped.is_retryable());
        let text = mapped.to_string();
        assert!(
            text.contains("recorded_at") && text.contains("'infinity'"),
            "{text}"
        );
        assert!(decode_failure(&sqlx::Error::PoolTimedOut).is_none());
    }

    #[test]
    fn infinity_and_out_of_range_are_errors_not_panics() {
        assert!(from_pg_micros(i64::MAX).unwrap_err().contains("'infinity'"));
        assert!(
            from_pg_micros(i64::MIN)
                .unwrap_err()
                .contains("'-infinity'")
        );
        assert!(from_pg_micros(i64::MAX - 1).is_err());
        assert!(from_pg_micros(i64::MIN + 1).is_err());
        assert!(from_pg_days(i32::MAX).unwrap_err().contains("'infinity'"));
        assert!(from_pg_days(i32::MIN).unwrap_err().contains("'-infinity'"));
        assert!(from_pg_days(i32::MAX - 1).is_err());
    }
}
