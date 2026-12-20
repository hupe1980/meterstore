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
/// The five types a row beside a reading needs. A column of another type takes
/// a cast in the statement: `$1::uuid`, `$2::jsonb`. Every variant is nullable —
/// `Option<T>` converts to the variant with `None` — so a NULL still has a type
/// PostgreSQL can check against the column.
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
        }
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
/// Accepted by [`MeterStore::append_with`](crate::MeterStore::append_with) and
/// [`MeterStore::correct_if_current_with`](crate::MeterStore::correct_if_current_with),
/// the two writes that commit in one PostgreSQL transaction.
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
/// A serialization failure or deadlock stays the retryable
/// [`Error::ConcurrentWrite`]; any other failure names the statement and says
/// that nothing was written, because the caller's transaction rolls back.
pub(crate) async fn run_all(
    conn: &mut sqlx::PgConnection,
    statements: &[ApplicationStatement],
) -> crate::Result<()> {
    for statement in statements {
        if let Err(e) = execute(&mut *conn, statement.statement(), statement.values()).await {
            let code = e
                .as_database_error()
                .and_then(|db| db.code().map(|c| c.into_owned()));
            return Err(match code.as_deref() {
                Some("40001" | "40P01") => crate::Error::ConcurrentWrite,
                _ => crate::Error::Storage(format!(
                    "application statement {:?} failed, so nothing was written: {e}",
                    statement.statement()
                )),
            });
        }
    }
    Ok(())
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
        };
    }
    query.execute(conn).await.map(|done| done.rows_affected())
}

#[cfg(test)]
mod tests {
    use super::*;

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
