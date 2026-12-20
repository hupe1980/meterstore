//! The cold tier: settled history, in Apache Iceberg.

pub mod catalog;
mod conditional;
pub mod iceberg;
mod none;
pub mod parquet;

#[cfg(feature = "rest-catalog")]
pub use catalog::IcebergRestCatalog;
#[cfg(feature = "sql-catalog")]
pub use catalog::IcebergSqlCatalog;
#[cfg(feature = "s3tables")]
pub use catalog::S3TablesCatalog;
pub use catalog::{ColdTier, WarehouseAuth};
pub use iceberg::IcebergCold;
pub use none::NoWarehouse;
