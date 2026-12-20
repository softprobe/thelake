//! Soft coalesce ingest for one tenant-bound writer.
//!
//! OTLP enqueues into a per-signal coalesce buffer and ticks a background flush
//! worker (`flush_interval_seconds` / eager depth). Enqueue never writes the lake.

mod coalesce;
pub mod correlation;
pub mod normalize;
pub mod post_commit;

pub use post_commit::{CommitWrite, PostCommitHooks, SpanCommitHook};

use crate::catalog_sessions::CatalogSessions;
use crate::config::{
    resolve_max_concurrent_flushes, resolve_write_timeout_seconds, Config, IngestConfig,
};
use crate::models::{Log, Score, ScoreConfig, Span};
use crate::session_summary::SessionSummaryDirty;
use crate::storage::ducklake::{CatalogPool, DuckLakeWriter};
use crate::workspace::DuckLakeScopeResolver;
use crate::workspace_scope::{WorkspaceBinding, WorkspaceScopeMode, DEFAULT_WORKSPACE_ID};
use anyhow::{anyhow, Result};
use coalesce::CoalesceBuf;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Operational ingest surface for one authenticated workspace.
#[derive(Clone)]
pub struct IngestEngine {
    writer: Arc<DuckLakeWriter>,
    workspace_id: String,
    flush_interval_seconds: u64,
    logs: Arc<CoalesceBuf<Log>>,
    spans: Arc<CoalesceBuf<Span>>,
}

/// Bound a DuckLake write so a hung INSERT cannot stall the coalesce worker forever.
/// `timeout_secs == 0` disables the wall clock (tests / explicit opt-out).
pub(crate) async fn ducklake_write_with_timeout<T, F>(timeout_secs: u64, fut: F) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let secs = resolve_write_timeout_seconds(timeout_secs);
    if secs == 0 {
        return fut.await;
    }
    match tokio::time::timeout(Duration::from_secs(secs), fut).await {
        Ok(r) => r,
        Err(_) => Err(anyhow!("DuckLake ingest write timed out after {secs}s")),
    }
}

impl IngestEngine {
    /// Bind ingest to one workspace over a shared catalog pool, with coalesce
    /// flush workers that load promotion manifests before each write.
    pub(crate) fn bound(
        config: &Config,
        resolver: DuckLakeScopeResolver,
        binding: WorkspaceBinding,
        pool: Arc<CatalogPool>,
        extra_hooks: &[Arc<dyn SpanCommitHook>],
    ) -> Result<Arc<Self>> {
        let workspace_id = binding.workspace_id.clone();
        let writer = Arc::new(DuckLakeWriter::new(binding, pool)?);
        let post_commit = post_commit_hooks_for(
            config,
            &resolver,
            &workspace_id,
            writer.metadata_schema(),
            extra_hooks,
        );
        Ok(Arc::new(Self::from_writer(
            writer,
            resolver,
            workspace_id,
            &config.ingest,
            post_commit,
        )))
    }

    /// Test/default helper: connect the registry and bind [`DEFAULT_WORKSPACE_ID`].
    pub async fn bound_default(config: &Config) -> Result<Arc<Self>> {
        let resolver = DuckLakeScopeResolver::connect(config).await?;
        let scope = resolver.default_physical_scope().clone();
        let binding = WorkspaceBinding::new(
            DEFAULT_WORKSPACE_ID,
            scope.clone(),
            config.ducklake.workspace_scope_mode,
        )
        .map_err(|error| anyhow!(error))?;
        let pool = CatalogSessions::new(Arc::new(config.clone()), resolver.clone())
            .pool_for(&scope)
            .await?;
        Self::bound(config, resolver, binding, pool, &[])
    }

    fn from_writer(
        writer: Arc<DuckLakeWriter>,
        resolver: DuckLakeScopeResolver,
        workspace_id: impl Into<String>,
        ingest: &IngestConfig,
        post_commit: PostCommitHooks,
    ) -> Self {
        let workspace_id = workspace_id.into();
        let flush_interval_seconds = ingest.flush_interval_seconds;
        let (max_pending, eager_pending) = coalesce::resolve_byte_limits(ingest.buffer_size_mb);
        let write_timeout_seconds = resolve_write_timeout_seconds(ingest.write_timeout_seconds);
        let max_concurrent_flushes = resolve_max_concurrent_flushes(ingest.max_concurrent_flushes);
        let logs = {
            let writer = writer.clone();
            let resolver = resolver.clone();
            let tenant = workspace_id.clone();
            CoalesceBuf::with_limits_processor_and_concurrency(
                flush_interval_seconds,
                max_pending,
                eager_pending,
                Arc::new(move |batches| {
                    let w = writer.clone();
                    let resolver = resolver.clone();
                    let tenant = tenant.clone();
                    Box::pin(async move {
                        let rows: u64 = batches.iter().map(|b| b.len() as u64).sum();
                        let manifests = resolver
                            .load_active_telemetry_columns_manifests_for_scope(w.metadata_schema())
                            .await?;
                        let commit_started = std::time::Instant::now();
                        let r = ducklake_write_with_timeout(
                            write_timeout_seconds,
                            w.write_log_batches(&manifests, batches),
                        )
                        .await;
                        if r.is_ok() {
                            crate::self_monitoring::record_ingest_commit(
                                &tenant,
                                "logs",
                                rows,
                                true,
                                commit_started.elapsed(),
                            );
                        }
                        r
                    })
                }),
                None,
                max_concurrent_flushes,
            )
        };
        let spans = {
            let writer = writer.clone();
            let resolver = resolver.clone();
            let tenant = workspace_id.clone();
            CoalesceBuf::with_limits_processor_and_concurrency(
                flush_interval_seconds,
                max_pending,
                eager_pending,
                Arc::new(move |batches| {
                    let w = writer.clone();
                    let resolver = resolver.clone();
                    let tenant = tenant.clone();
                    let post_commit = post_commit.clone();
                    Box::pin(async move {
                        let mut batches = batches;
                        let rows: u64 = batches.iter().map(|b| b.len() as u64).sum();
                        let manifests = resolver
                            .load_active_telemetry_columns_manifests_for_scope(w.metadata_schema())
                            .await?;
                        // Step 5 BEFORE Step 7 (§4.1.A, P0-02): extract canonical promotions first
                        // so promoted replay evidence (`record_replay_id`, numeric `record_environment`)
                        // is visible to `isObservationVisible` inside `tag_index` & `session_summary_dirty`.
                        let columns =
                            crate::storage::ducklake::DuckLakeWriter::telemetry_columns_for_table(
                                &manifests,
                                crate::promotion::TelemetryTable::Traces,
                            );
                        for batch in &mut batches {
                            crate::storage::ducklake::DuckLakeWriter::apply_span_promotions(
                                batch, &columns,
                            )?;
                        }
                        let has_browser = batches
                            .iter()
                            .flatten()
                            .any(crate::storage::ducklake::DuckLakeWriter::is_browser_span);
                        if !has_browser {
                            // Step 7: prepare derived writes in memory ONLY (0 PG writes & 0 quota/throttle mutations before commit).
                            let pending_writes = post_commit.prepare(&batches);
                            let commit_started = std::time::Instant::now();
                            // Step 8: persist DuckLake Parquet, then invoke PostCommitHooks ONLY on commit success.
                            let r = ducklake_write_with_timeout(
                                write_timeout_seconds,
                                w.write_promoted_span_batches(&columns, batches),
                            )
                            .await;
                            maybe_after_traces_commit(
                                r.is_ok(),
                                &tenant,
                                rows,
                                true,
                                commit_started.elapsed(),
                                pending_writes,
                            )
                            .await;
                            return r;
                        }

                        // R11 P1-04: When browser spans are present, commit idempotent browser
                        // spans first and invoke PostCommitHooks strictly on the subset of browser
                        // rows actually newly persisted into DuckLake (excluding both within-batch
                        // duplicates and already-committed retries).
                        let (browser_spans, other_spans): (Vec<Span>, Vec<Span>) = batches
                            .into_iter()
                            .flatten()
                            .partition(crate::storage::ducklake::DuckLakeWriter::is_browser_span);
                        let browser_started = std::time::Instant::now();
                        let persisted_browser = ducklake_write_with_timeout(
                            write_timeout_seconds,
                            w.write_browser_spans_returning_persisted(&columns, browser_spans),
                        )
                        .await?;
                        if !persisted_browser.is_empty() {
                            let persisted_rows = persisted_browser.len() as u64;
                            let persisted_batches = vec![persisted_browser];
                            let pending_browser_writes = post_commit.prepare(&persisted_batches);
                            maybe_after_traces_commit(
                                true,
                                &tenant,
                                persisted_rows,
                                true,
                                browser_started.elapsed(),
                                pending_browser_writes,
                            )
                            .await;
                        }
                        if other_spans.is_empty() {
                            return Ok(());
                        }
                        let other_rows = other_spans.len() as u64;
                        let other_batches = vec![other_spans];
                        let pending_other_writes = post_commit.prepare(&other_batches);
                        let other_started = std::time::Instant::now();
                        let r = ducklake_write_with_timeout(
                            write_timeout_seconds,
                            w.write_non_browser_span_batches(&columns, other_batches),
                        )
                        .await;
                        maybe_after_traces_commit(
                            r.is_ok(),
                            &tenant,
                            other_rows,
                            true,
                            other_started.elapsed(),
                            pending_other_writes,
                        )
                        .await;
                        r
                    })
                }),
                Some(Box::new(correlation::TraceCorrelator::for_workspace())),
                max_concurrent_flushes,
            )
        };
        Self {
            writer,
            workspace_id,
            flush_interval_seconds,
            logs,
            spans,
        }
    }

    pub async fn add_spans(&self, mut items: Vec<Span>, request_size: usize) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        self.bind_spans_to_workspace(&mut items);
        self.spans.enqueue(items, request_size).await?;
        // Use flush_ready (not force_flush) so flush_interval_seconds == 0 does not bypass correlation hold windows.
        if self.flush_interval_seconds == 0 {
            self.spans.flush_ready().await?;
        }
        Ok(())
    }

    pub async fn add_logs(&self, items: Vec<Log>, request_size: usize) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let mut items = items;
        self.bind_logs_to_workspace(&mut items);
        self.logs.enqueue(items, request_size).await?;
        if self.flush_interval_seconds == 0 {
            self.logs.force_flush().await?;
        }
        Ok(())
    }

    pub async fn force_flush_spans(&self) -> Result<()> {
        self.spans.force_flush().await
    }

    pub async fn force_flush_logs(&self) -> Result<()> {
        self.logs.force_flush().await
    }

    pub fn flush_interval_seconds(&self) -> u64 {
        self.flush_interval_seconds
    }

    /// Add scores through the authenticated workspace write path.
    pub async fn add_scores(&self, items: Vec<Score>) -> Result<()> {
        let mut items = items;
        self.bind_scores_to_workspace(&mut items);
        self.writer.write_score_batches(vec![items]).await
    }

    /// Add score configurations through the authenticated workspace write path.
    pub async fn add_score_configs(&self, items: Vec<ScoreConfig>) -> Result<()> {
        let mut items = items;
        self.bind_score_configs_to_workspace(&mut items);
        self.writer.write_score_config_batches(vec![items]).await
    }

    fn bind_spans_to_workspace(&self, spans: &mut [Span]) {
        for span in spans {
            span.workspace_id = Some(self.workspace_id.clone());
        }
    }

    fn bind_logs_to_workspace(&self, logs: &mut [Log]) {
        for log in logs {
            log.workspace_id = Some(self.workspace_id.clone());
        }
    }

    fn bind_scores_to_workspace(&self, scores: &mut [Score]) {
        for score in scores {
            score.workspace_id = Some(self.workspace_id.clone());
        }
    }

    fn bind_score_configs_to_workspace(&self, configs: &mut [ScoreConfig]) {
        for config in configs {
            config.workspace_id = Some(self.workspace_id.clone());
        }
    }

    pub(crate) fn writer_handle(&self) -> &Arc<DuckLakeWriter> {
        &self.writer
    }
}

/// Apply traces commit side effects only when the lake write succeeded.
pub(crate) async fn maybe_after_traces_commit(
    write_ok: bool,
    tenant: &str,
    rows: u64,
    coalesced: bool,
    commit_elapsed: std::time::Duration,
    pending_writes: Vec<CommitWrite>,
) {
    if !write_ok {
        return;
    }
    crate::self_monitoring::record_ingest_commit(tenant, "traces", rows, coalesced, commit_elapsed);
    PostCommitHooks::apply_all(pending_writes).await;
}

#[cfg(test)]
mod after_commit_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn maybe_after_traces_commit_skips_when_write_failed() {
        let ran = Arc::new(AtomicUsize::new(0));
        let r = ran.clone();
        let write: CommitWrite = Box::pin(async move {
            r.fetch_add(1, Ordering::SeqCst);
        });
        maybe_after_traces_commit(false, "t", 1, true, std::time::Duration::ZERO, vec![write])
            .await;
        assert_eq!(ran.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn maybe_after_traces_commit_runs_writes_when_ok() {
        let ran = Arc::new(AtomicUsize::new(0));
        let r = ran.clone();
        let write: CommitWrite = Box::pin(async move {
            r.fetch_add(1, Ordering::SeqCst);
        });
        maybe_after_traces_commit(
            true,
            "t",
            1,
            true,
            std::time::Duration::from_millis(1),
            vec![write],
        )
        .await;
        assert_eq!(ran.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn maybe_after_traces_commit_ok_without_writes() {
        maybe_after_traces_commit(
            true,
            "t",
            1,
            true,
            std::time::Duration::from_millis(1),
            Vec::new(),
        )
        .await;
    }

    #[tokio::test]
    async fn ingest_rebinds_spans_to_its_workspace() {
        let (engine, _temp) = crate::test_support::sample_ingest()
            .await
            .expect("sample ingest");
        let mut spans = vec![crate::session_summary::test_span::span_at("s", 1)];
        spans[0].workspace_id = Some("spoofed-tenant".to_string());

        engine.bind_spans_to_workspace(&mut spans);

        assert_eq!(spans[0].workspace_id.as_deref(), Some(DEFAULT_WORKSPACE_ID));
    }
}

/// Build the post-commit read-model hooks for one tenant's traces writer.
pub(crate) fn post_commit_hooks_for(
    config: &Config,
    resolver: &DuckLakeScopeResolver,
    workspace_id: &str,
    metadata_schema: &str,
    extra_hooks: &[Arc<dyn SpanCommitHook>],
) -> PostCommitHooks {
    let workspace_scoped = config.ducklake.workspace_scope_mode == WorkspaceScopeMode::Shared;
    let dirty = SessionSummaryDirty::with_metadata(
        Arc::clone(resolver.metadata()),
        metadata_schema,
        workspace_id,
        workspace_scoped,
    );
    let mut hooks: Vec<Arc<dyn SpanCommitHook>> = vec![Arc::new(dirty)];
    if let Some(pool) = resolver.pg_pool() {
        let tag_index =
            crate::tag_index::TagIndexWriter::new(pool.clone(), metadata_schema, workspace_id);
        hooks.push(Arc::new(tag_index));
    }
    hooks.extend(extra_hooks.iter().cloned());
    PostCommitHooks::new(hooks)
}

#[cfg(test)]
mod write_timeout_tests {
    use super::ducklake_write_with_timeout;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    #[tokio::test]
    async fn write_timeout_disabled_waits_for_completion() {
        let done = Arc::new(AtomicUsize::new(0));
        let d = done.clone();
        ducklake_write_with_timeout(0, async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            d.store(1, Ordering::SeqCst);
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(done.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn write_timeout_fails_hung_write() {
        let err = ducklake_write_with_timeout(1, async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            Ok(())
        })
        .await;
        assert!(err.is_err(), "expected timeout error");
        let msg = format!("{:#}", err.unwrap_err());
        assert!(msg.contains("timed out"), "unexpected error message: {msg}");
    }

    #[tokio::test]
    async fn write_timeout_allows_fast_write() {
        ducklake_write_with_timeout(5, async { Ok(()) })
            .await
            .unwrap();
    }
}
