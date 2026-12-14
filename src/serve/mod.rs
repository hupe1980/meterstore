//! Serving surfaces for engines that are not this process.
//!
//! Flight SQL serves the unified view. The optional read-only catalogue
//! façade serves committed Iceberg metadata to external readers.
#[cfg(feature = "catalog-facade")]
pub mod catalog;
#[cfg(feature = "flight")]
pub mod flight;

#[cfg(feature = "catalog-facade")]
pub use catalog::CatalogFacade;
#[cfg(feature = "flight")]
pub use flight::FlightSqlServer;
