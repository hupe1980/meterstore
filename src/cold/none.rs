//! A cold tier with nothing behind it: a deployment on PostgreSQL alone.

use async_trait::async_trait;
use jiff::{SignedDuration, Timestamp};

use crate::error::{Error, Result};
use crate::tiering::store::{BatchStream, ColdStore, CommitInfo, WriteHints};
use crate::watermark::{ArchivalWindow, TieringWatermark};

/// The cold tier of a store **without a warehouse**.
///
/// A deployment that has no object store yet — a test environment, a
/// single-node installation, the first weeks of a project — runs on
/// PostgreSQL alone. The watermark is the empty one, so every interval routes to
/// the hot tier, and reads, writes, SQL, completeness and status work as they
/// do anywhere else, with an empty cold half.
///
/// Nothing that would move data into Iceberg is pretended: archival, snapshot
/// expiry and a correction below the watermark are [`Error::Config`] naming the
/// missing warehouse, and archival refuses before it takes a lease or detaches
/// a partition ([`ColdStore::has_warehouse`]). There is no catalogue state to
/// clean up between runs, so adding a warehouse later is the ordinary first
/// archival.
///
/// Reached through [`MeterStoreBuilder::without_warehouse`](crate::MeterStoreBuilder::without_warehouse),
/// or a configuration file with no `[cold]` section.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoWarehouse;

impl NoWarehouse {
    fn refuse(table: &str, operation: &str) -> Error {
        Error::config(format!(
            "{table}: {operation} needs a warehouse, and this store runs on PostgreSQL \
             alone. Configure [cold] (or build the store with a cold tier) to archive"
        ))
    }
}

#[async_trait]
impl ColdStore for NoWarehouse {
    async fn create_tables(&self, _config: &crate::ValidatedTableConfig) -> Result<()> {
        Ok(())
    }

    async fn purge_table(&self, _table: &str) -> Result<()> {
        Ok(())
    }

    async fn watermark(&self, _table: &str) -> Result<TieringWatermark> {
        Ok(TieringWatermark::empty())
    }

    async fn append_and_commit(
        &self,
        table: &str,
        _batches: BatchStream,
        _hints: WriteHints,
        _window: ArchivalWindow,
        _step: SignedDuration,
        _now: Timestamp,
    ) -> Result<CommitInfo> {
        Err(Self::refuse(table, "archival"))
    }

    async fn expire_snapshots(
        &self,
        table: &str,
        _retain_for: SignedDuration,
        _retain_last: usize,
        _now: Timestamp,
    ) -> Result<usize> {
        Err(Self::refuse(table, "snapshot expiry"))
    }

    async fn append_only(
        &self,
        table: &str,
        _batches: BatchStream,
        _hints: WriteHints,
    ) -> Result<CommitInfo> {
        Err(Self::refuse(table, "a write below the watermark"))
    }

    fn has_warehouse(&self) -> bool {
        false
    }
}
