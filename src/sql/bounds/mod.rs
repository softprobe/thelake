pub mod execute_gate;
pub(crate) mod lex;
pub mod read_only;
pub mod window;

pub(crate) use execute_gate::ensure_fact_scan_uses_timestamp_pruning;
#[cfg(test)]
pub(crate) use execute_gate::ensure_sql_has_bare_timestamp_predicate;
pub(crate) use execute_gate::{
    execute_batch_checked, execute_batch_for_parquet_ingest, execute_maintenance_script,
    prepare_checked, prepare_for_parquet_ingest,
};
pub(crate) use read_only::verify_read_only_with_duckdb;
pub use read_only::{validate_read_only_sql, ReadOnlySqlError, ValidatedReadOnlySql};
#[cfg(test)]
pub(crate) use window::assert_sql_has_otlp_time_predicates;
pub(crate) use window::{push_otlp_ns_window_predicates, score_idempotency_window};
pub use window::{
    push_otlp_time_predicates, query_window_from_exclusive_ns, timestamp_ns_max, timestamp_ns_min,
    QueryWindow, TimestampFilteredSql,
};
