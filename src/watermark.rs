//! The tiering watermark — the boundary between hot and cold storage.
//!
//! One timestamp per table:
//!
//! ```text
//!   │◀──── Iceberg (cold, settled) ────▶│◀── Postgres (hot) ──▶│
//!   epoch                       tiering_watermark            now
//! ```
//!
//! The invariant is that a row's `from` alone decides its tier. This type
//! exists so that decision is made in one place and can be asserted, rather than
//! being re-derived by every caller that builds a predicate.

use std::fmt;

use jiff::Timestamp;

use crate::error::{Error, Result};

/// The Iceberg snapshot summary property the watermark is stored in.
///
/// Storing it *inside* the snapshot is what makes the advance atomic with the
/// data it describes: the Iceberg commit is a compare-and-swap, so there
/// is no state in which the rows are durable but the watermark is not.
pub const WATERMARK_PROPERTY: &str = "meterstore.tiering_watermark";

/// The snapshot summary property recording the archived interval range.
pub const ARCHIVED_RANGE_PROPERTY: &str = "meterstore.archived_range";

/// The snapshot summary property recording the **archival step** the window was
/// cut on, in whole seconds.
///
/// The watermark is a point on a grid and this is the grid's spacing, so storing
/// one without the other describes half a boundary. Every window must correspond
/// to exactly one hot partition, and partitions are created on `align_to_step`
/// boundaries — so a step that changes under a table that has already archived
/// produces windows naming relations nothing ever created, or windows spanning
/// several.
///
/// `next_window` refuses a watermark that is not on the *configured* grid, which
/// catches most of it and not all: doubling a daily step lands on an even
/// epoch-day about half the time, and the watermark then looks perfectly aligned
/// while the window it cuts covers two partitions and archives one. The second
/// partition's rows end up below the advanced boundary, still in PostgreSQL, in a
/// relation no plan will scan again.
///
/// Recorded so the archiver can compare rather than infer.
pub const ARCHIVAL_STEP_PROPERTY: &str = "meterstore.archival_step";

/// Render an archival step for [`ARCHIVAL_STEP_PROPERTY`].
///
/// Whole seconds: a step is a partition width, and sub-second widths are refused
/// long before this.
pub fn step_to_property(step: jiff::SignedDuration) -> String {
    step.as_secs().to_string()
}

/// Parse an archival step from [`ARCHIVAL_STEP_PROPERTY`].
pub fn step_from_property(value: &str) -> Result<jiff::SignedDuration> {
    let seconds: i64 = value
        .parse()
        .map_err(|_| Error::decode(ARCHIVAL_STEP_PROPERTY, format!("{value:?}")))?;
    if seconds <= 0 {
        return Err(Error::decode(
            ARCHIVAL_STEP_PROPERTY,
            format!("{value:?}: an archival step must be positive"),
        ));
    }
    Ok(jiff::SignedDuration::from_secs(seconds))
}

/// The snapshot summary property recording the archived row count.
pub const ROW_COUNT_PROPERTY: &str = "meterstore.row_count";

/// The snapshot summary property recording **when this crate committed** the
/// window, from the clock the caller supplied.
///
/// Not Iceberg's own `timestamp-ms`, which is written by whatever process
/// commits and is therefore a second clock. The reader grace is a statement
/// about *this* deployment's readers, so it is measured on the same clock every
/// other archival decision is measured on — the `now` passed in — and a test
/// that drives months in milliseconds drives the grace with them.
pub const ARCHIVED_AT_PROPERTY: &str = "meterstore.archived_at";

/// The snapshot summary property naming **the commit that wrote the snapshot**,
/// the same on every attempt of it (a UUIDv7).
///
/// How an ambiguous outcome is resolved: after a timeout, a reset connection or
/// a conflict, the commit looks for its own id on `main` back to the base it
/// was derived from, and a commit that already landed is reported as landed
/// rather than retried into a second copy or discarded with its files.
///
/// Found only while its snapshot is on `main`: the lookup runs right after the
/// commit, long before any retention could expire it, and a snapshot expired by
/// then would be one the commit itself had already been superseded past.
pub const COMMIT_ID_PROPERTY: &str = "meterstore.commit_id";

/// Which tier a given interval belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Tier {
    /// Iceberg. `from < watermark`.
    Cold,
    /// PostgreSQL. `from >= watermark`.
    Hot,
}

/// The hot/cold boundary for one table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct TieringWatermark(Timestamp);

impl TieringWatermark {
    /// A watermark at the Unix epoch — nothing has been archived yet.
    pub const fn empty() -> Self {
        Self(Timestamp::UNIX_EPOCH)
    }

    /// Construct a watermark at the given instant.
    pub const fn new(at: Timestamp) -> Self {
        Self(at)
    }

    /// The boundary instant.
    pub const fn get(self) -> Timestamp {
        self.0
    }

    /// Which tier an interval starting at `from` belongs to.
    ///
    /// This is the entire routing rule, and the only place it is written.
    pub fn tier_for(self, from: Timestamp) -> Tier {
        if from < self.0 { Tier::Cold } else { Tier::Hot }
    }

    /// Whether advancing to `next` is legal.
    ///
    /// The watermark is monotonic: moving it backwards would place
    /// already-archived intervals back in the hot tier, where they do not exist.
    ///
    /// **Equality passes**, because republishing the boundary unchanged is what a
    /// correction append does. An archival commit needs more than this — a window
    /// already at the boundary was committed by somebody, and appending it again
    /// duplicates its rows in the cold tier with nothing downstream to report it —
    /// so `Summary::Advance` requires a *strict* advance on top of this check.
    pub fn can_advance_to(self, next: Self) -> bool {
        next.0 >= self.0
    }

    /// Advance the watermark, rejecting a backwards move.
    ///
    /// `table` names the table in the error, because this raises
    /// [`InvariantViolated`](Error::InvariantViolated) — the variant an operator
    /// is paged for — and an alert that cannot say which table it is about is an
    /// alert nobody can act on.
    pub fn advance_to(self, table: &str, next: Self) -> Result<Self> {
        if !self.can_advance_to(next) {
            return Err(Error::InvariantViolated {
                table: table.to_string(),
                detail: format!("watermark would move backwards: {self} -> {next}"),
            });
        }
        Ok(next)
    }

    /// Serialize for the Iceberg snapshot summary, as RFC 3339.
    #[must_use]
    pub fn to_property(self) -> String {
        self.0.to_string()
    }

    /// Parse from the Iceberg snapshot summary.
    pub fn from_property(value: &str) -> Result<Self> {
        value
            .parse::<Timestamp>()
            .map(Self)
            .map_err(|e| Error::decode(WATERMARK_PROPERTY, format!("{value:?}: {e}")))
    }
}

impl fmt::Display for TieringWatermark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// A half-open interval range `[from, to)` selected for archival.
///
/// Always a *closed* window: archival never runs up to `now()`, because late
/// data for the current window would land below the advanced watermark, where
/// no query would look for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArchivalWindow {
    from: Timestamp,
    to: Timestamp,
}

impl ArchivalWindow {
    /// Construct a window, rejecting empty or inverted ranges.
    pub fn new(from: Timestamp, to: Timestamp) -> Result<Self> {
        if to <= from {
            return Err(Error::config(format!(
                "archival window end {to} must be after start {from}"
            )));
        }
        Ok(Self { from, to })
    }

    /// Inclusive lower bound.
    pub const fn from(self) -> Timestamp {
        self.from
    }

    /// Exclusive upper bound.
    pub const fn to(self) -> Timestamp {
        self.to
    }

    /// The watermark this window advances to once committed.
    pub const fn resulting_watermark(self) -> TieringWatermark {
        TieringWatermark(self.to)
    }

    /// Whether an interval start falls inside this window.
    pub fn contains(self, from: Timestamp) -> bool {
        from >= self.from && from < self.to
    }

    /// Format for the `archived_range` snapshot property.
    #[must_use]
    pub fn to_property(self) -> String {
        format!("{}/{}", self.from, self.to)
    }
}

/// Truncate an instant down to a multiple of `step`, measured from the Unix epoch.
///
/// Hot partition bounds and archival windows are aligned the same way, which is
/// what makes a window correspond to exactly one partition. Written once
/// here rather than per tier, because two implementations that rounded
/// differently would produce windows no partition holds — and the symptom would
/// be an empty archival run, not an error.
///
/// `rem_euclid`, not `%`: a pre-epoch instant would otherwise round *up*.
///
/// An instant so far from the epoch that the aligned value is not representable
/// is an error rather than the input returned unchanged. Returning it would hand
/// back something that is *not* on the grid from a function whose entire job is
/// to put it there, and the symptom — a window naming a partition nothing
/// creates — surfaces nowhere near here.
pub fn align_to_step(ts: Timestamp, step: jiff::SignedDuration) -> Result<Timestamp> {
    let secs = ts.as_second();
    let step_s = step.as_secs().max(1);
    Timestamp::from_second(secs - secs.rem_euclid(step_s)).map_err(|e| {
        Error::config(format!(
            "cannot align {ts} to a step of {step_s} seconds: {e}"
        ))
    })
}

/// The windows holding these instants: their starts, ascending, each once.
///
/// Only those that hold one. A batch carrying a day of last year and a day of
/// today reaches two windows, not the year between them.
pub(crate) fn windows_of(
    instants: impl IntoIterator<Item = Timestamp>,
    step: jiff::SignedDuration,
) -> Result<std::collections::BTreeSet<Timestamp>> {
    instants
        .into_iter()
        .map(|at| align_to_step(at, step))
        .collect()
}

/// Select the next archival window.
///
/// Returns `None` when the horizon has not yet advanced past the watermark by a
/// full step — the common steady-state case, where the job should do nothing
/// rather than archive a partial window.
///
/// * `watermark` — where cold currently ends.
/// * `now` — wall clock.
/// * `settlement_lag` — how far behind wall clock archival stays, so that late
///   corrections still land in the hot tier.
/// * `step` — window size, which must equal the hot table's partition step.
pub fn next_window(
    watermark: TieringWatermark,
    now: Timestamp,
    settlement_lag: jiff::SignedDuration,
    step: jiff::SignedDuration,
) -> Result<Option<ArchivalWindow>> {
    if step <= jiff::SignedDuration::ZERO {
        return Err(Error::config("archival step must be positive"));
    }
    if settlement_lag < jiff::SignedDuration::ZERO {
        return Err(Error::config("settlement lag must not be negative"));
    }

    let from = watermark.get();

    // A window must correspond to exactly one hot partition, and
    // partitions are created on `align_to_step` boundaries. A watermark that is
    // not on one produces windows whose `PartitionId` names a relation nothing
    // ever creates — so every window looks empty, the watermark walks straight
    // past rows that are still in PostgreSQL, and they are stranded below it
    // with nothing but `invariant_violations` to say so.
    //
    // The only way to get there is to change `archival_step` on a table that
    // has already archived. That is a migration, not a setting, and it fails
    // here rather than in the data.
    if align_to_step(from, step)? != from {
        return Err(Error::config(format!(
            "watermark {from} is not aligned to an archival step of {} seconds, so an \
             archival window would not correspond to a hot partition. The step of a \
             table that has already archived cannot be changed in place: create a new \
             table at the new step",
            step.as_secs(),
        )));
    }

    let horizon = now - settlement_lag;
    let to = from + step;

    if to > horizon {
        return Ok(None);
    }
    Ok(Some(ArchivalWindow::new(from, to)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ts;
    use jiff::SignedDuration;

    const DAY: SignedDuration = SignedDuration::from_hours(24);

    fn wm(s: &str) -> TieringWatermark {
        TieringWatermark::from_property(s).unwrap()
    }

    #[test]
    fn tier_boundary_is_half_open() {
        // `from < watermark` is cold; `from >= watermark` is hot. The boundary
        // instant itself must be hot, or a row could belong to neither tier.
        let w = TieringWatermark::new(ts("2026-07-20T00:00Z"));

        assert_eq!(w.tier_for(ts("2026-07-19T23:59:59Z")), Tier::Cold);
        assert_eq!(w.tier_for(ts("2026-07-20T00:00Z")), Tier::Hot);
        assert_eq!(w.tier_for(ts("2026-07-20T00:00:01Z")), Tier::Hot);
    }

    #[test]
    fn empty_watermark_puts_everything_in_the_hot_tier() {
        let w = TieringWatermark::empty();
        assert_eq!(w.tier_for(ts("1970-01-01T00:00Z")), Tier::Hot);
        assert_eq!(w.tier_for(ts("2026-07-20T00:00Z")), Tier::Hot);
    }

    #[test]
    fn watermark_is_monotonic() {
        let w = TieringWatermark::new(ts("2026-07-20T00:00Z"));
        let back = TieringWatermark::new(ts("2026-07-19T00:00Z"));
        let fwd = TieringWatermark::new(ts("2026-07-21T00:00Z"));

        assert!(!w.can_advance_to(back));
        assert!(w.can_advance_to(fwd));
        // Legal *here*, and deliberately: a `Preserve` summary republishes the
        // boundary it found, so the general helper must admit equality. An
        // **archival** commit is stricter — `Summary::Advance` refuses a window
        // already at the boundary, because equality there means another writer
        // committed it and appending would duplicate the rows.
        assert!(w.can_advance_to(w), "idempotent re-advance is legal");

        let err = w.advance_to("readings_versions", back).unwrap_err();
        assert!(
            err.to_string().contains("readings_versions"),
            "an invariant violation must name its table: {err}"
        );
        assert_eq!(w.advance_to("readings_versions", fwd).unwrap(), fwd);
    }

    #[test]
    fn watermark_round_trips_through_the_snapshot_property() {
        let w = TieringWatermark::new(ts("2026-07-20T12:34:56Z"));
        assert_eq!(wm(&w.to_property()), w);
    }

    #[test]
    fn watermark_rejects_malformed_property() {
        assert!(TieringWatermark::from_property("not-a-timestamp").is_err());
        assert!(TieringWatermark::from_property("").is_err());
    }

    #[test]
    fn window_rejects_empty_and_inverted_ranges() {
        let t = ts("2026-07-20T00:00Z");
        assert!(ArchivalWindow::new(t, t).is_err());
        assert!(ArchivalWindow::new(t, t - DAY).is_err());
        assert!(ArchivalWindow::new(t, t + DAY).is_ok());
    }

    #[test]
    fn window_containment_is_half_open() {
        let w = ArchivalWindow::new(ts("2026-07-20T00:00Z"), ts("2026-07-21T00:00Z")).unwrap();

        assert!(w.contains(ts("2026-07-20T00:00Z")));
        assert!(w.contains(ts("2026-07-20T23:59:59Z")));
        assert!(!w.contains(ts("2026-07-21T00:00Z")));
        assert!(!w.contains(ts("2026-07-19T23:59:59Z")));
    }

    #[test]
    fn window_resulting_watermark_is_its_exclusive_end() {
        // Guarantees the tiers stay disjoint and gapless across an advance.
        let w = ArchivalWindow::new(ts("2026-07-20T00:00Z"), ts("2026-07-21T00:00Z")).unwrap();
        let next = w.resulting_watermark();

        assert_eq!(next.get(), w.to());
        assert_eq!(next.tier_for(ts("2026-07-20T12:00Z")), Tier::Cold);
        assert_eq!(next.tier_for(ts("2026-07-21T00:00Z")), Tier::Hot);
    }

    #[test]
    fn next_window_waits_until_a_full_step_is_below_the_horizon() {
        let w = TieringWatermark::new(ts("2026-07-01T00:00Z"));
        let lag = SignedDuration::from_hours(24 * 7);

        // Horizon is 2026-07-01: the window [07-01, 07-02) ends after it.
        let now = ts("2026-07-08T00:00Z");
        assert!(next_window(w, now, lag, DAY).unwrap().is_none());

        // Horizon is 2026-07-02: the window now closes exactly at the horizon.
        let now = ts("2026-07-09T00:00Z");
        let got = next_window(w, now, lag, DAY).unwrap().unwrap();
        assert_eq!(got.from(), ts("2026-07-01T00:00Z"));
        assert_eq!(got.to(), ts("2026-07-02T00:00Z"));
    }

    #[test]
    fn next_window_never_reaches_into_the_settlement_lag() {
        // The whole point of the lag: late corrections must still find their
        // interval in the hot tier.
        let w = TieringWatermark::new(ts("2026-07-01T00:00Z"));
        let now = ts("2026-07-09T12:00Z");
        let lag = SignedDuration::from_hours(24 * 7);

        let win = next_window(w, now, lag, DAY).unwrap().unwrap();
        assert!(
            win.to() <= now - lag,
            "window must close at or before the horizon"
        );
    }

    #[test]
    fn next_window_advances_one_step_at_a_time() {
        let lag = SignedDuration::ZERO;
        let now = ts("2026-07-10T00:00Z");
        let mut w = TieringWatermark::new(ts("2026-07-01T00:00Z"));

        let mut windows = Vec::new();
        while let Some(win) = next_window(w, now, lag, DAY).unwrap() {
            windows.push(win);
            w = win.resulting_watermark();
        }

        assert_eq!(windows.len(), 9);
        // Gapless and non-overlapping: each window starts where the last ended.
        for pair in windows.windows(2) {
            assert_eq!(pair[0].to(), pair[1].from());
        }
        assert_eq!(w.get(), now);
    }

    #[test]
    fn alignment_matches_the_hot_tier_partition_bounds() {
        assert_eq!(
            align_to_step(ts("2026-07-20T13:47:03Z"), DAY).unwrap(),
            ts("2026-07-20T00:00Z")
        );
        assert_eq!(
            align_to_step(ts("2026-07-20T00:00Z"), DAY).unwrap(),
            ts("2026-07-20T00:00Z")
        );
        assert_eq!(
            align_to_step(ts("2026-07-20T13:47Z"), SignedDuration::from_hours(6)).unwrap(),
            ts("2026-07-20T12:00Z")
        );
        // `rem_euclid`, not `%`: a pre-epoch instant must round down too.
        assert_eq!(
            align_to_step(ts("1969-12-31T13:00Z"), DAY).unwrap(),
            ts("1969-12-31T00:00Z")
        );
    }

    #[test]
    fn a_watermark_off_the_step_grid_is_refused_rather_than_walked_past() {
        // The only way here is changing `archival_step` on a table that has
        // already archived. Left to run, every window would name a partition
        // relation nothing creates, so each would look empty, the watermark
        // would advance over rows still in PostgreSQL, and they would be
        // stranded below it with nothing but `invariant_violations` to say so.
        let misaligned = TieringWatermark::new(ts("2026-07-20T06:00Z"));
        let now = ts("2026-08-01T00:00Z");

        let err = next_window(misaligned, now, SignedDuration::ZERO, DAY).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("aligned"), "{msg}");

        // The same instant is aligned to a six-hour step, and that still works.
        assert!(
            next_window(
                misaligned,
                now,
                SignedDuration::ZERO,
                SignedDuration::from_hours(6)
            )
            .unwrap()
            .is_some()
        );
    }

    #[test]
    fn next_window_rejects_nonsensical_configuration() {
        let w = TieringWatermark::empty();
        let now = ts("2026-07-10T00:00Z");

        assert!(next_window(w, now, SignedDuration::ZERO, SignedDuration::ZERO).is_err());
        assert!(next_window(w, now, -SignedDuration::from_hours(24), DAY).is_err());
    }
}
