//! The deployment's own SQL, run inside a transaction the store owns.
//!
//! Two kinds reach PostgreSQL this way: an [`ApplicationStatement`] committed
//! with a write — the audit row of a correction, a row of the application's own
//! table — and an [`ErasureCascade`](crate::erasure::ErasureCascade) run by the
//! erasure that destroys a mapping. Both are text the deployment wrote, trusted
//! like a migration; what the store checks is their **shape**, and it binds
//! every value. A caller never holds the transaction, so the store's pool, its
//! TLS rule and its lock discipline stay the store's.
//!
//! Both kinds go through one private `execute`, the only place the crate hands statement
//! text it did not build to `sqlx`.

use std::collections::BTreeSet;

use jiff::Timestamp;
use rust_decimal::Decimal;

use crate::error::{Error, Result};
use crate::pgtime::PgTimestamp;

/// A value bound to a statement placeholder.
///
/// The five types a row beside a reading needs, and an array of each. A column
/// of another type takes a cast in the statement: `$1::uuid`, `$2::jsonb`. Every
/// scalar is nullable — `Option<T>` converts to the variant with `None` — so a
/// NULL still has a type PostgreSQL can check against the column; so is every
/// array element.
///
/// An array binds one value per slot, so one statement writes one row per slot
/// with `unnest`, in one round trip:
///
/// ```
/// use meterstore::{ApplicationStatement, SqlValue};
///
/// let log = ApplicationStatement::new(
///     "INSERT INTO substitute_log (malo_id, reason)
///      SELECT * FROM unnest($1::text[], $2::text[])",
/// )?
/// .bind(vec!["41373559241", "41373559241"])
/// .bind(vec![Some("meter fault"), None]);
/// assert_eq!(log.values()[1].sql_type(), "text[]");
/// # Ok::<(), meterstore::Error>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub enum SqlValue {
    /// `text`.
    Text(Option<String>),
    /// `bigint`.
    Integer(Option<i64>),
    /// `numeric`, exactly.
    Decimal(Option<Decimal>),
    /// `boolean`.
    Boolean(Option<bool>),
    /// `timestamptz`.
    Timestamp(Option<Timestamp>),
    /// `text[]`.
    TextArray(Vec<Option<String>>),
    /// `bigint[]`.
    IntegerArray(Vec<Option<i64>>),
    /// `numeric[]`.
    DecimalArray(Vec<Option<Decimal>>),
    /// `boolean[]`.
    BooleanArray(Vec<Option<bool>>),
    /// `timestamptz[]`.
    TimestampArray(Vec<Option<Timestamp>>),
}

impl SqlValue {
    /// The PostgreSQL type the value is sent as.
    #[must_use]
    pub const fn sql_type(&self) -> &'static str {
        match self {
            Self::Text(_) => "text",
            Self::Integer(_) => "bigint",
            Self::Decimal(_) => "numeric",
            Self::Boolean(_) => "boolean",
            Self::Timestamp(_) => "timestamptz",
            Self::TextArray(_) => "text[]",
            Self::IntegerArray(_) => "bigint[]",
            Self::DecimalArray(_) => "numeric[]",
            Self::BooleanArray(_) => "boolean[]",
            Self::TimestampArray(_) => "timestamptz[]",
        }
    }

    /// The value as JSON, tagged with its type, for an intent a cold write
    /// records before its commit.
    fn to_json(&self) -> serde_json::Value {
        use serde_json::Value as J;
        fn each<T>(v: &[Option<T>], f: impl Fn(&T) -> J) -> J {
            J::Array(v.iter().map(|x| x.as_ref().map_or(J::Null, &f)).collect())
        }
        let text = |v: &String| J::String(v.clone());
        let decimal = |v: &Decimal| J::String(v.to_string());
        let timestamp = |v: &Timestamp| J::String(v.to_string());
        let value = match self {
            Self::Text(v) => v.as_ref().map_or(J::Null, text),
            Self::Integer(v) => v.map_or(J::Null, J::from),
            Self::Decimal(v) => v.as_ref().map_or(J::Null, decimal),
            Self::Boolean(v) => v.map_or(J::Null, J::Bool),
            Self::Timestamp(v) => v.as_ref().map_or(J::Null, timestamp),
            Self::TextArray(v) => each(v, text),
            Self::IntegerArray(v) => each(v, |x| J::from(*x)),
            Self::DecimalArray(v) => each(v, decimal),
            Self::BooleanArray(v) => each(v, |x| J::Bool(*x)),
            Self::TimestampArray(v) => each(v, timestamp),
        };
        serde_json::json!({ "type": self.sql_type(), "value": value })
    }

    /// The inverse of [`to_json`](Self::to_json).
    fn from_json(json: &serde_json::Value) -> Result<Self> {
        use serde_json::Value as J;
        let bad = || Error::decode("statements", format!("not a bound value: {json}"));
        let value = json.get("value").ok_or_else(bad)?;
        let text = |v: &J| v.as_str().map(str::to_owned).ok_or_else(bad);
        let integer = |v: &J| v.as_i64().ok_or_else(bad);
        let decimal = |v: &J| text(v)?.parse::<Decimal>().map_err(|_| bad());
        let boolean = |v: &J| v.as_bool().ok_or_else(bad);
        let timestamp = |v: &J| text(v)?.parse::<Timestamp>().map_err(|_| bad());
        fn one<T>(v: &J, f: impl Fn(&J) -> Result<T>) -> Result<Option<T>> {
            if v.is_null() {
                Ok(None)
            } else {
                f(v).map(Some)
            }
        }
        fn many<T>(
            v: &J,
            f: impl Fn(&J) -> Result<T>,
            bad: impl Fn() -> Error,
        ) -> Result<Vec<Option<T>>> {
            v.as_array()
                .ok_or_else(&bad)?
                .iter()
                .map(|x| one(x, &f))
                .collect()
        }
        Ok(
            match json.get("type").and_then(J::as_str).ok_or_else(bad)? {
                "text" => Self::Text(one(value, text)?),
                "bigint" => Self::Integer(one(value, integer)?),
                "numeric" => Self::Decimal(one(value, decimal)?),
                "boolean" => Self::Boolean(one(value, boolean)?),
                "timestamptz" => Self::Timestamp(one(value, timestamp)?),
                "text[]" => Self::TextArray(many(value, text, bad)?),
                "bigint[]" => Self::IntegerArray(many(value, integer, bad)?),
                "numeric[]" => Self::DecimalArray(many(value, decimal, bad)?),
                "boolean[]" => Self::BooleanArray(many(value, boolean, bad)?),
                "timestamptz[]" => Self::TimestampArray(many(value, timestamp, bad)?),
                _ => return Err(bad()),
            },
        )
    }
}

/// Redacted: a bound value is often an identifier or a person's name, and a
/// statement is a natural thing to put in a tracing field.
impl std::fmt::Debug for SqlValue {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "<{}>", self.sql_type())
    }
}

macro_rules! sql_value_from {
    ($variant:ident, $($t:ty => $conv:expr),+ $(,)?) => {$(
        impl From<$t> for SqlValue {
            fn from(v: $t) -> Self {
                Self::$variant(Some($conv(v)))
            }
        }
        impl From<Option<$t>> for SqlValue {
            fn from(v: Option<$t>) -> Self {
                Self::$variant(v.map($conv))
            }
        }
    )+};
}

sql_value_from!(Text, String => |v| v, &str => |v: &str| v.to_owned(), &String => |v: &String| v.clone());
sql_value_from!(Integer, i64 => |v| v, i32 => i64::from, u32 => i64::from);
sql_value_from!(Decimal, Decimal => |v| v);
sql_value_from!(Boolean, bool => |v| v);
sql_value_from!(Timestamp, Timestamp => |v| v);

macro_rules! sql_array_from {
    ($variant:ident, $($t:ty => $conv:expr),+ $(,)?) => {$(
        impl From<Vec<$t>> for SqlValue {
            fn from(v: Vec<$t>) -> Self {
                Self::$variant(v.into_iter().map(|x| Some($conv(x))).collect())
            }
        }
        impl From<Vec<Option<$t>>> for SqlValue {
            fn from(v: Vec<Option<$t>>) -> Self {
                Self::$variant(v.into_iter().map(|x| x.map($conv)).collect())
            }
        }
    )+};
}

sql_array_from!(TextArray, String => |v| v, &str => |v: &str| v.to_owned(), &String => |v: &String| v.clone());
sql_array_from!(IntegerArray, i64 => |v| v, i32 => i64::from, u32 => i64::from);
sql_array_from!(DecimalArray, Decimal => |v| v);
sql_array_from!(BooleanArray, bool => |v| v);
sql_array_from!(TimestampArray, Timestamp => |v| v);

/// A statement of the deployment's, committed in the store's write transaction.
///
/// The row an application writes **because** of a write — the audit record of
/// a correction, a booking derived from it — has to commit with the readings
/// or not at all. A second transaction after the store's leaves a window where
/// one is durable and the other is not, and the caller cannot close it: the
/// store owns its connection. So the store runs the statement, on that
/// connection, after the readings and before the commit. A statement that fails
/// fails the write.
///
/// The text is the deployment's, trusted like a migration. Data goes in only as
/// bound values: one statement, placeholders exactly `$1..$n` for the `n`
/// values bound, checked before the transaction opens. [`Debug`] prints the
/// statement and the types of its values, never the values.
///
/// ```
/// use meterstore::ApplicationStatement;
/// use rust_decimal::Decimal;
///
/// let audit = ApplicationStatement::new(
///     "INSERT INTO meter_read_corrections (correction_id, malo_id, original_kwh, reason)
///      VALUES ($1::uuid, $2, $3, $4)",
/// )?
/// .bind("0b8f0d3a-6c1e-4f53-9d55-2a0f6b5f1c42")
/// .bind("41373559241")
/// .bind(Decimal::new(1234, 3))
/// .bind("meter exchange");
/// assert!(audit.check().is_ok());
/// assert!(!format!("{audit:?}").contains("41373559241"));
/// # Ok::<(), meterstore::Error>(())
/// ```
///
/// A statement reads what its write did from [`OUTCOME_RELATION`],
/// `meterstore_written`: one row per displacement, with its effect, the written
/// value and the value it superseded.
///
/// Accepted by [`MeterStore::append_with`](crate::MeterStore::append_with),
/// [`MeterStore::append_readings_with`](crate::MeterStore::append_readings_with)
/// and [`MeterStore::correct_if_current_with`](crate::MeterStore::correct_if_current_with),
/// the last on either tier.
#[derive(Clone, PartialEq, Eq)]
pub struct ApplicationStatement {
    statement: String,
    values: Vec<SqlValue>,
}

impl ApplicationStatement {
    /// A statement over `statement`, with no values bound yet.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for an empty statement or more than one.
    pub fn new(statement: impl Into<String>) -> Result<Self> {
        let statement = statement.into();
        let body = single_statement(&statement, "application statement")?;
        Ok(Self {
            statement: body,
            values: Vec::new(),
        })
    }

    /// Bind the next placeholder: the first call is `$1`.
    #[must_use]
    pub fn bind(mut self, value: impl Into<SqlValue>) -> Self {
        self.values.push(value.into());
        self
    }

    /// The statement as it will run.
    #[must_use]
    pub fn statement(&self) -> &str {
        &self.statement
    }

    /// The bound values, in placeholder order.
    #[must_use]
    pub fn values(&self) -> &[SqlValue] {
        &self.values
    }

    /// Whether every placeholder has a value and every value a placeholder.
    ///
    /// The writes that take statements call this before they open a
    /// transaction, so a mismatch costs no round trip.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] naming the statement and what is unmatched.
    pub fn check(&self) -> Result<()> {
        let used = placeholders(&self.statement);
        let bound: BTreeSet<usize> = (1..=self.values.len()).collect();
        if used == bound {
            return Ok(());
        }
        let missing: Vec<String> = used.difference(&bound).map(|n| format!("${n}")).collect();
        let unused: Vec<String> = bound.difference(&used).map(|n| format!("${n}")).collect();
        Err(Error::config(format!(
            "application statement {:?} binds {} value(s): placeholders without a value [{}], \
             values without a placeholder [{}]",
            self.statement,
            self.values.len(),
            missing.join(", "),
            unused.join(", "),
        )))
    }
}

impl std::fmt::Debug for ApplicationStatement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApplicationStatement")
            .field("statement", &self.statement)
            .field("values", &self.values)
            .finish()
    }
}

impl ApplicationStatement {
    /// The statement as JSON, for an intent a cold write records before its
    /// commit and recovery runs after a crash.
    pub(crate) fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "sql": self.statement,
            "values": self.values.iter().map(SqlValue::to_json).collect::<Vec<_>>(),
        })
    }

    /// The inverse of [`to_json`](Self::to_json), checked again.
    pub(crate) fn from_json(json: &serde_json::Value) -> Result<Self> {
        let sql = json
            .get("sql")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| Error::decode("statements", "an intent statement has no text"))?;
        let values = json
            .get("values")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| Error::decode("statements", "an intent statement has no values"))?
            .iter()
            .map(SqlValue::from_json)
            .collect::<Result<Vec<_>>>()?;
        let statement = Self {
            statement: single_statement(sql, "application statement")?,
            values,
        };
        statement.check()?;
        Ok(statement)
    }
}

/// The relation an application statement reads to see what its write did.
///
/// One row per displacement, filled on the write's own connection inside its
/// transaction, and emptied when that transaction ends — `ON COMMIT DELETE
/// ROWS`, and a rollback discards the rows with everything else — so a pooled
/// connection never shows one write's outcome to the next write's statements.
pub const OUTCOME_RELATION: &str = "meterstore_written";

const OUTCOME_DDL: &str = r#"CREATE TEMP TABLE IF NOT EXISTS meterstore_written (
    malo_id text NOT NULL,
    obis_code text NOT NULL,
    "from" timestamptz NOT NULL,
    "to" timestamptz,
    identity jsonb NOT NULL,
    effect text NOT NULL,
    value numeric NOT NULL,
    unit text NOT NULL,
    quality text NOT NULL,
    version numeric NOT NULL,
    version_scope text NOT NULL,
    recorded_at timestamptz NOT NULL,
    prior_value numeric,
    prior_unit text,
    prior_quality text,
    prior_version numeric
) ON COMMIT DELETE ROWS"#;

/// The displacements as the JSON rows `meterstore_written` is filled from.
pub(crate) fn outcome_json(displacements: &[crate::session::Displacement]) -> serde_json::Value {
    use crate::session::Effect;
    let rows = displacements.iter().map(|d| {
        let prior = d.superseded.as_ref();
        serde_json::json!({
            "malo_id": d.malo_id,
            "obis_code": d.obis_code,
            "from": d.from.to_string(),
            "to": d.to.map(|t| t.to_string()),
            "identity": d
                .identity
                .iter()
                .map(|(k, v)| (k.clone(), serde_json::Value::String(v.clone())))
                .collect::<serde_json::Map<_, _>>(),
            "effect": match d.effect {
                Effect::Inserted => "INSERTED",
                Effect::Superseded => "SUPERSEDED",
                Effect::Shadowed => "SHADOWED",
                Effect::Duplicate => "DUPLICATE",
            },
            "value": d.written.value.to_string(),
            "unit": d.written.unit.as_str(),
            "quality": d.written.quality.as_str(),
            "version": d.written.version.version().to_string(),
            "version_scope": d.written.version.scope().to_string(),
            "recorded_at": d.written.recorded_at.to_string(),
            "prior_value": prior.map(|p| p.value.to_string()),
            "prior_unit": prior.map(|p| p.unit.as_str()),
            "prior_quality": prior.map(|p| p.quality.as_str()),
            "prior_version": prior.map(|p| p.version.version().to_string()),
        })
    });
    serde_json::Value::Array(rows.collect())
}

/// Fill `meterstore_written` from `outcome` and run `statements`, on `conn`
/// inside its open transaction. Nothing runs for an empty list.
pub(crate) async fn run_with_outcome(
    conn: &mut sqlx::PgConnection,
    statements: &[ApplicationStatement],
    outcome: &serde_json::Value,
) -> crate::Result<()> {
    if statements.is_empty() {
        return Ok(());
    }
    let fill = async {
        sqlx::query(OUTCOME_DDL).execute(&mut *conn).await?;
        sqlx::query(
            "INSERT INTO meterstore_written \
             SELECT * FROM jsonb_populate_recordset(NULL::meterstore_written, $1::text::jsonb)",
        )
        .bind(outcome.to_string())
        .execute(&mut *conn)
        .await
    };
    fill.await.map_err(|e| {
        crate::Error::Storage(format!(
            "could not publish the write's outcome to its statements, so nothing was written: {e}"
        ))
    })?;
    run_all(conn, statements).await
}

/// The rows an application commits in the store's write transaction, and the
/// people they are about.
///
/// The readings of the write name their subjects by reference, and the rows
/// beside them are about the same people. A backend holds those references
/// against erasure until the transaction ends: an erasure then either waits and
/// its cascade removes the rows, or has already destroyed the mapping and the
/// write is refused.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApplicationRows<'a> {
    /// The statements that write them, in order.
    pub statements: &'a [ApplicationStatement],
    /// The registry namespace the references belong to.
    pub namespace: &'a str,
    /// The subject references the write's readings carry.
    pub subjects: &'a [String],
}

/// Check every statement before a transaction opens.
pub(crate) fn check_all(statements: &[ApplicationStatement]) -> Result<()> {
    statements.iter().try_for_each(ApplicationStatement::check)
}

/// `statement` trimmed of a trailing `;`, refused if empty or several.
pub(crate) fn single_statement(statement: &str, kind: &str) -> Result<String> {
    let body = statement.trim().trim_end_matches(';').trim_end();
    let refuse = |why: &str| Err(Error::config(format!("{kind} {statement:?} {why}")));
    if body.is_empty() {
        return refuse("is empty");
    }
    if body.contains(';') {
        return refuse("holds more than one statement");
    }
    Ok(body.to_string())
}

/// The positional placeholders `statement` uses: `$1` is 1.
pub(crate) fn placeholders(statement: &str) -> BTreeSet<usize> {
    statement
        .match_indices('$')
        .filter_map(|(i, _)| {
            let rest = &statement[i + 1..];
            let digits = rest
                .find(|c: char| !c.is_ascii_digit())
                .map_or(rest, |end| &rest[..end]);
            digits.parse().ok()
        })
        .collect()
}

/// Run each application statement on `conn`, in order, inside the caller's
/// open transaction: the store's rows and the application's are then durable
/// together or not at all.
///
/// Nothing is written on any failure, because the caller's transaction rolls
/// back; the variant says whether repeating the write can succeed. A
/// serialization failure or deadlock is the retryable
/// [`ConcurrentWrite`](crate::Error::ConcurrentWrite) and a declined lock
/// [`LockTimeout`](crate::Error::LockTimeout); any other database error is the
/// statement's own refusal, [`StatementFailed`](crate::Error::StatementFailed),
/// which no retry changes. A failure that never reached the database — a lost
/// connection — is [`Storage`](crate::Error::Storage).
pub(crate) async fn run_all(
    conn: &mut sqlx::PgConnection,
    statements: &[ApplicationStatement],
) -> crate::Result<()> {
    for statement in statements {
        if let Err(e) = execute(&mut *conn, statement.statement(), statement.values()).await {
            return Err(statement_failure(statement.statement(), e));
        }
    }
    if statements.is_empty() {
        return Ok(());
    }
    check_deferred(conn).await
}

/// Check the constraints PostgreSQL would otherwise check at `COMMIT`.
///
/// A correction below the watermark is published before its statements commit,
/// so a constraint that waits for the commit refuses the application's rows
/// when the correction can no longer be withheld.
pub(crate) async fn check_deferred(conn: &mut sqlx::PgConnection) -> crate::Result<()> {
    const CHECK: &str = "SET CONSTRAINTS ALL IMMEDIATE";
    sqlx::query(CHECK)
        .execute(conn)
        .await
        .map(drop)
        .map_err(|e| statement_failure(CHECK, e))
}

/// Classify one application statement's failure; see [`run_all`].
pub(crate) fn statement_failure(statement: &str, e: sqlx::Error) -> crate::Error {
    let Some(db) = e.as_database_error() else {
        return crate::Error::Storage(format!(
            "application statement {statement:?} failed, so nothing was written: {e}"
        ));
    };
    match db.code().as_deref() {
        Some("40001" | "40P01") => crate::Error::ConcurrentWrite,
        Some("55P03") => crate::Error::LockTimeout {
            relation: db.table().unwrap_or("<unknown>").to_string(),
            operation: format!("application statement {statement:?}"),
            waited_ms: None,
        },
        // The server went away or ran out of something: connection exceptions,
        // insufficient resources, an administrator's shutdown, system errors.
        // The statement is not at fault and may well pass on a repeat.
        Some(code)
            if ["08", "53", "57P", "58"]
                .iter()
                .any(|class| code.starts_with(class)) =>
        {
            crate::Error::Storage(format!(
                "application statement {statement:?} failed ({code}), so nothing was written: {}",
                db.message()
            ))
        }
        // The primary message only: PostgreSQL's `DETAIL` for a constraint
        // violation prints the failing row, which is the application's data.
        code => crate::Error::StatementFailed {
            statement: statement.to_string(),
            sqlstate: code.map(|c| c.to_string()),
            message: db.message().to_string(),
        },
    }
}

/// Bind `values` as `$1..$n` and run `statement` on `conn`.
///
/// The one place deployment SQL reaches `sqlx`; its shape was checked by the
/// constructor of whichever kind is running it. One of the two
/// `AssertSqlSafe`s in this crate's library code
/// (`only_checked_statements_reach_sqlx`).
pub(crate) async fn execute(
    conn: &mut sqlx::PgConnection,
    statement: &str,
    values: &[SqlValue],
) -> std::result::Result<u64, sqlx::Error> {
    let mut query = sqlx::query(sqlx::AssertSqlSafe(statement.to_owned()));
    for value in values {
        query = match value {
            SqlValue::Text(v) => query.bind(v.clone()),
            SqlValue::Integer(v) => query.bind(*v),
            SqlValue::Decimal(v) => query.bind(*v),
            SqlValue::Boolean(v) => query.bind(*v),
            SqlValue::Timestamp(v) => query.bind(v.map(PgTimestamp)),
            SqlValue::TextArray(v) => query.bind(v.clone()),
            SqlValue::IntegerArray(v) => query.bind(v.clone()),
            SqlValue::DecimalArray(v) => query.bind(v.clone()),
            SqlValue::BooleanArray(v) => query.bind(v.clone()),
            SqlValue::TimestampArray(v) => {
                query.bind(v.iter().map(|t| t.map(PgTimestamp)).collect::<Vec<_>>())
            }
        };
    }
    query.execute(conn).await.map(|done| done.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_never_prints_an_array_element() {
        let statement = ApplicationStatement::new("SELECT $1::text[], $2::bigint[]")
            .unwrap()
            .bind(vec!["41373559241", "Anna Beispiel"])
            .bind(vec![Some(7_i64), None]);
        let printed = format!("{statement:?}");
        assert!(!printed.contains("41373559241"), "{printed}");
        assert!(!printed.contains("Anna"), "{printed}");
        assert!(printed.contains("text[]"), "{printed}");
    }

    #[test]
    fn a_statement_survives_its_intent_unchanged() {
        // An intent stores the statement until recovery runs it, perhaps in
        // another process: every type, NULLs and array NULLs included, must
        // come back as itself.
        let at: Timestamp = "2026-07-20T00:15:00.123456Z".parse().unwrap();
        let statement =
            ApplicationStatement::new("SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11")
                .unwrap()
                .bind("x")
                .bind(None::<i64>)
                .bind(Decimal::new(-12_345, 3))
                .bind(true)
                .bind(at)
                .bind(vec![Some("a"), None])
                .bind(vec![1_i64, i64::MAX])
                .bind(vec![Decimal::new(1, 9)])
                .bind(vec![Some(false), None])
                .bind(vec![at])
                .bind(Vec::<i64>::new());
        let back = ApplicationStatement::from_json(&statement.to_json()).unwrap();
        assert_eq!(back, statement);
    }

    #[test]
    fn placeholders_are_read_as_numbers() {
        assert_eq!(
            placeholders("SELECT $1, $10, $2::uuid, '$' || $3"),
            BTreeSet::from([1, 2, 3, 10])
        );
        assert!(placeholders("SELECT 1").is_empty());
    }

    #[test]
    fn a_statement_is_one_statement() {
        assert!(ApplicationStatement::new("  ").is_err());
        let two = ApplicationStatement::new("DELETE FROM a; DELETE FROM b").unwrap_err();
        assert!(two.to_string().contains("more than one"), "{two}");
        assert_eq!(
            ApplicationStatement::new("DELETE FROM a WHERE id = $1;")
                .unwrap()
                .statement(),
            "DELETE FROM a WHERE id = $1"
        );
    }

    #[test]
    fn every_placeholder_has_a_value_and_every_value_a_placeholder() {
        let statement = || ApplicationStatement::new("INSERT INTO a VALUES ($1, $2)").unwrap();
        assert!(statement().bind(1).bind("x").check().is_ok());

        let short = statement().bind(1).check().unwrap_err().to_string();
        assert!(short.contains("without a value [$2]"), "{short}");

        let long = statement()
            .bind(1)
            .bind(2)
            .bind(3)
            .check()
            .unwrap_err()
            .to_string();
        assert!(long.contains("without a placeholder [$3]"), "{long}");

        // A gap is a value nothing reads.
        let gap = ApplicationStatement::new("INSERT INTO a VALUES ($1, $3)")
            .unwrap()
            .bind(1)
            .bind(2)
            .bind(3)
            .check()
            .unwrap_err()
            .to_string();
        assert!(gap.contains("without a placeholder [$2]"), "{gap}");
    }

    #[test]
    fn debug_names_the_types_and_never_a_value() {
        let statement = ApplicationStatement::new("INSERT INTO a VALUES ($1, $2, $3)")
            .unwrap()
            .bind("Erika Mustermann")
            .bind(Some(Decimal::new(42, 0)))
            .bind(None::<Timestamp>);
        let shown = format!("{statement:?}");
        assert!(!shown.contains("Erika"), "{shown}");
        assert!(!shown.contains("42"), "{shown}");
        assert!(
            shown.contains("<text>") && shown.contains("<numeric>"),
            "{shown}"
        );
        assert!(shown.contains("<timestamptz>"), "{shown}");
    }
}
