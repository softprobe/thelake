//! thelake self-monitoring: OTel Meter API + standard OTLP metrics export.

mod export;
pub mod gauge_store;
mod ids;
mod instruments;
mod inventory;
mod labels;
mod size_bucket;

#[cfg(test)]
mod tests;

pub use ids::{instrument_customer_workspace, is_reserved_workspace_id, OPS_WORKSPACE_ID};
#[cfg(test)]
pub(crate) use instruments::global_diag_counter_test_lock;
pub use instruments::{
    ingest_evicted_non_canonical_events_total, ingest_mq_batch_metadata_anomaly_total,
    maintenance_step, promotion_soft_failures_total, query_stage, record_export_drop,
    record_ingest, record_ingest_commit, record_ingest_evicted_non_canonical_events,
    record_ingest_mq_batch_metadata_anomaly, record_job_duration, record_job_error,
    record_job_skip, record_lease_acquire, record_lease_heartbeat_failure, record_lease_steal,
    record_maintenance, record_maintenance_step, record_promotion_soft_failure, record_query,
    record_query_queue_wait, record_query_stage, record_sample_scan, record_session_detail_stage,
    record_session_summary_dirty_upsert, record_session_summary_dirty_upsert_error,
    record_session_summary_reduce_step, record_session_summary_reducer_lag,
    record_session_summary_sessions_reduced, record_slow_query, record_write, reduce_step,
    self_monitoring_export_drops, session_detail_stage, set_async_jobs_wake_ms,
    set_session_summary_dirty_depth,
};
pub use labels::{bound_app, classify_sql_kind, metrics_scope_label};

use crate::api::AppState;
use crate::config::Config;
use std::sync::Arc;
use tracing::info;

/// Best-effort: start OTel PeriodicReader → OTLP metrics exporter.
pub async fn bootstrap(state: AppState, config: Arc<Config>) {
    if !config.self_monitoring.enabled {
        return;
    }
    let interval_secs = config.self_monitoring.export_interval_seconds.max(1);
    info!(
        interval_secs,
        "self-monitoring bootstrap starting (OTLP export)"
    );
    if export::init_exporter(config) {
        inventory::run_inventory_loop(state, interval_secs).await;
    }
}
