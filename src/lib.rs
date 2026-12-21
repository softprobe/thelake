// Re-export key modules for testing
#[cfg(test)]
mod protocol_v1_tests;
#[cfg(test)]
mod test_support;

pub mod api;
pub mod async_jobs;
pub mod authn;
mod catalog_sessions;
pub mod compaction;
pub mod compat;
pub mod config;
pub use config::{CatalogConfig, WarehouseConfig};
pub mod control_plane;
pub mod grpc_otlp;
pub mod ingest;
pub(crate) mod metadata;
pub mod models;
pub mod payload_policy;
pub mod promotion;
pub mod promotion_recommendations;
pub mod query;
pub mod roles;
pub mod self_monitoring;
pub mod session_summary;
pub mod softprobe_assertion;
pub mod sql;
pub mod storage;
pub mod tag_index;
pub mod website;
pub mod workspace;
pub mod workspace_scope;
