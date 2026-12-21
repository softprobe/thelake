//! Ephemeral fold of one flush batch → durable dirty UPSERT (process-stateless).

use crate::metadata::MetadataStore;
use crate::models::Span;
use crate::workspace::quote_pg_ident;
use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Utc};
use deadpool_postgres::Pool;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing::warn;

const DIRTY_UPSERT_SQL: &str = include_str!("../sql/session_summary/dirty_upsert.sql");
const WORKSPACE_DIRTY_UPSERT_SQL: &str =
    include_str!("../sql/session_summary/dirty_upsert_workspace.sql");

pub const PER_AGENT_DIRTY_HINT_WINDOW: Duration = Duration::from_secs(60);
pub const PER_AGENT_DIRTY_HINT_MAX_SESSIONS: usize = 1_024;
const MAX_DIRTY_WINDOW_AGENTS: usize = 4_096;

#[derive(Debug)]
struct AgentDirtyWindow {
    window_started_at: Instant,
    seen_sessions: HashSet<String>,
}

#[derive(Default)]
struct DirtyHintLimiter {
    windows: Mutex<HashMap<String, AgentDirtyWindow>>,
}

impl DirtyHintLimiter {
    fn allow_candidate_at(&self, session_id: &str, agent_id: Option<&str>, now: Instant) -> bool {
        let sid = session_id.trim();
        if sid.is_empty() {
            return false;
        }
        let Some(agent_id) = agent_id.map(str::trim).filter(|id| !id.is_empty()) else {
            return true;
        };
        let mut guard = self.windows.lock().expect("dirty hint limiter lock");
        if !guard.contains_key(agent_id) && guard.len() >= MAX_DIRTY_WINDOW_AGENTS {
            guard.retain(|_, win| {
                now.saturating_duration_since(win.window_started_at) < PER_AGENT_DIRTY_HINT_WINDOW
            });
            if guard.len() >= MAX_DIRTY_WINDOW_AGENTS {
                if let Some(oldest_key) = guard
                    .iter()
                    .min_by_key(|(_, win)| win.window_started_at)
                    .map(|(k, _)| k.clone())
                {
                    guard.remove(&oldest_key);
                }
            }
        }
        let win = guard
            .entry(agent_id.to_owned())
            .or_insert_with(|| AgentDirtyWindow {
                window_started_at: now,
                seen_sessions: HashSet::new(),
            });
        if now.saturating_duration_since(win.window_started_at) >= PER_AGENT_DIRTY_HINT_WINDOW {
            win.window_started_at = now;
            win.seen_sessions.clear();
        }
        if win.seen_sessions.contains(sid) {
            return true;
        }
        if win.seen_sessions.len() >= PER_AGENT_DIRTY_HINT_MAX_SESSIONS {
            return false;
        }
        win.seen_sessions.insert(sid.to_owned());
        true
    }

    fn allow_at(&self, span: &Span, now: Instant) -> bool {
        self.allow_candidate_at(&span.session_id, span.agent_id.as_deref(), now)
    }
}

/// One dirty-queue row hint from a flush batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirtyHint {
    pub session_id: String,
    pub min_ts_ns: i64,
    pub max_ts_ns: i64,
}

#[derive(Debug, Clone)]
struct DirtyCandidate {
    hint: DirtyHint,
    /// Distinct non-empty agent ids contributing visible spans to this session in the batch.
    /// If ANY span for this session has no agent_id (workspace-level), `has_unscoped_span = true`
    /// so it is never throttled by a single noisy agent.
    agent_ids: Vec<String>,
    has_unscoped_span: bool,
}

type DirtyCandidateAcc = (DateTime<Utc>, DateTime<Utc>, HashSet<String>, bool);

fn fold_dirty_candidates<'a, I>(spans: I) -> Vec<DirtyCandidate>
where
    I: IntoIterator<Item = &'a Span>,
{
    let mut map: HashMap<String, DirtyCandidateAcc> = HashMap::new();
    for span in spans {
        // Filter visibility BEFORE any quota admission (P1-01).
        if crate::models::span::is_recording_span(span)
            || !crate::models::span::is_observation_visible_span(span)
        {
            continue;
        }
        let sid = span.session_id.trim();
        if sid.is_empty() {
            continue;
        }
        let ts = span.timestamp;
        let agent_id = span
            .agent_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty());
        let entry = map
            .entry(sid.to_string())
            .or_insert_with(|| (ts, ts, HashSet::new(), false));
        if ts < entry.0 {
            entry.0 = ts;
        }
        if ts > entry.1 {
            entry.1 = ts;
        }
        match agent_id {
            Some(aid) => {
                entry.2.insert(aid.to_owned());
            }
            None => {
                entry.3 = true;
            }
        }
    }
    let mut out: Vec<DirtyCandidate> = map
        .into_iter()
        .map(
            |(session_id, (min_ts, max_ts, agents, has_unscoped_span))| {
                let mut agent_ids: Vec<String> = agents.into_iter().collect();
                agent_ids.sort();
                DirtyCandidate {
                    hint: DirtyHint {
                        session_id,
                        min_ts_ns: crate::models::event_time::to_ns(min_ts),
                        max_ts_ns: crate::models::event_time::to_ns(max_ts),
                    },
                    agent_ids,
                    has_unscoped_span,
                }
            },
        )
        .collect();
    out.sort_by(|a, b| a.hint.session_id.cmp(&b.hint.session_id));
    out
}

/// Fold distinct `session_id → {min_ts,max_ts}` from this batch only. No retained state.
pub fn fold_dirty_hints<'a, I>(spans: I) -> Vec<DirtyHint>
where
    I: IntoIterator<Item = &'a Span>,
{
    let mut map: HashMap<String, (DateTime<Utc>, DateTime<Utc>)> = HashMap::new();
    for span in spans {
        if crate::models::span::is_recording_span(span)
            || !crate::models::span::is_observation_visible_span(span)
        {
            continue;
        }
        let sid = span.session_id.trim();
        if sid.is_empty() {
            continue;
        }
        let ts = span.timestamp;
        map.entry(sid.to_string())
            .and_modify(|(min_ts, max_ts)| {
                if ts < *min_ts {
                    *min_ts = ts;
                }
                if ts > *max_ts {
                    *max_ts = ts;
                }
            })
            .or_insert((ts, ts));
    }
    let mut out: Vec<DirtyHint> = map
        .into_iter()
        .map(|(session_id, (min_ts, max_ts))| DirtyHint {
            session_id,
            min_ts_ns: crate::models::event_time::to_ns(min_ts),
            max_ts_ns: crate::models::event_time::to_ns(max_ts),
        })
        .collect();
    out.sort_by(|a, b| a.session_id.cmp(&b.session_id));
    out
}

#[derive(Clone)]
enum DirtyBackend {
    Metadata(Arc<dyn MetadataStore>),
    Postgres(Pool),
}

/// Durable dirty-queue writer for one metadata scope.
#[derive(Clone)]
pub struct SessionSummaryDirty {
    backend: DirtyBackend,
    metadata_schema: String,
    workspace_id: String,
    workspace_scoped: bool,
    limiter: Arc<DirtyHintLimiter>,
}

impl SessionSummaryDirty {
    pub fn new(
        pool: Pool,
        metadata_schema: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Self {
        Self {
            backend: DirtyBackend::Postgres(pool),
            metadata_schema: metadata_schema.into(),
            workspace_id: workspace_id.into(),
            workspace_scoped: false,
            limiter: Arc::new(DirtyHintLimiter::default()),
        }
    }

    pub fn new_for_workspace(
        pool: Pool,
        metadata_schema: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Self {
        Self {
            backend: DirtyBackend::Postgres(pool),
            metadata_schema: metadata_schema.into(),
            workspace_id: workspace_id.into(),
            workspace_scoped: true,
            limiter: Arc::new(DirtyHintLimiter::default()),
        }
    }

    pub(crate) fn with_metadata(
        metadata: Arc<dyn MetadataStore>,
        metadata_schema: impl Into<String>,
        workspace_id: impl Into<String>,
        workspace_scoped: bool,
    ) -> Self {
        Self {
            backend: DirtyBackend::Metadata(metadata),
            metadata_schema: metadata_schema.into(),
            workspace_id: workspace_id.into(),
            workspace_scoped,
            limiter: Arc::new(DirtyHintLimiter::default()),
        }
    }

    pub fn allow_span(&self, span: &Span) -> bool {
        self.limiter.allow_at(span, Instant::now())
    }

    /// Best-effort: fold + UPSERT. Never fails the caller — logs + metric on error.
    pub async fn mark_after_traces_commit(&self, spans: &[Span]) {
        self.apply_hints(&fold_dirty_hints(spans)).await;
    }

    /// Best-effort UPSERT of pre-folded hints (fold before moving batches into the writer).
    pub async fn apply_hints(&self, hints: &[DirtyHint]) {
        if hints.is_empty() {
            return;
        }
        let started = std::time::Instant::now();
        match self.upsert_dirty(hints).await {
            Ok(()) => {
                crate::self_monitoring::record_session_summary_dirty_upsert(
                    &self.workspace_id,
                    started.elapsed(),
                );
            }
            Err(err) => {
                warn!(
                    tenant = %self.workspace_id,
                    schema = %self.metadata_schema,
                    sessions = hints.len(),
                    error = %err,
                    "session_summary dirty UPSERT failed (ingest still ok)"
                );
                crate::self_monitoring::record_session_summary_dirty_upsert_error(
                    &self.workspace_id,
                );
            }
        }
    }

    /// Multi-row UPSERT with LEAST/GREATEST merge on conflict.
    pub(crate) async fn upsert_dirty(&self, hints: &[DirtyHint]) -> Result<()> {
        if hints.is_empty() {
            return Ok(());
        }
        match &self.backend {
            DirtyBackend::Metadata(metadata) => {
                metadata
                    .upsert_dirty(
                        &self.metadata_schema,
                        &self.workspace_id,
                        self.workspace_scoped,
                        hints,
                    )
                    .await
            }
            DirtyBackend::Postgres(_) => self.upsert_dirty_pg(hints).await,
        }
    }

    pub(crate) async fn upsert_dirty_pg(&self, hints: &[DirtyHint]) -> Result<()> {
        if hints.is_empty() {
            return Ok(());
        }
        let DirtyBackend::Postgres(pool) = &self.backend else {
            return Err(anyhow!("upsert_dirty_pg called on non-Postgres writer"));
        };
        let client = pool
            .get()
            .await
            .map_err(|e| anyhow!("session_summary dirty pool get: {e}"))?;
        let schema = quote_pg_ident(&self.metadata_schema);
        let template = if self.workspace_scoped {
            WORKSPACE_DIRTY_UPSERT_SQL
        } else {
            DIRTY_UPSERT_SQL
        };
        let sql = template.replace("{{schema_quoted}}", &schema);
        let session_ids: Vec<String> = hints.iter().map(|hint| hint.session_id.clone()).collect();
        let min_ts_ns: Vec<i64> = hints.iter().map(|hint| hint.min_ts_ns).collect();
        let max_ts_ns: Vec<i64> = hints.iter().map(|hint| hint.max_ts_ns).collect();
        let workspace_id = self.workspace_id.clone();
        let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = Vec::with_capacity(4);
        if self.workspace_scoped {
            params.push(&workspace_id as &(dyn tokio_postgres::types::ToSql + Sync));
        }
        params.extend([
            &session_ids as &(dyn tokio_postgres::types::ToSql + Sync),
            &min_ts_ns,
            &max_ts_ns,
        ]);
        let statement = client
            .prepare_cached(&sql)
            .await
            .context("prepare session_summary dirty UPSERT")?;
        client
            .execute(&statement, &params)
            .await
            .context("session_summary dirty UPSERT")?;
        Ok(())
    }
}

impl crate::ingest::SpanCommitHook for SessionSummaryDirty {
    fn prepare(&self, batches: &[Vec<Span>]) -> Option<crate::ingest::CommitWrite> {
        // Step 7 (P1-01): filter visibility first and fold immutable candidates WITHOUT mutating
        // `DirtyHintLimiter` rolling quota until Step 8 confirms the DuckLake commit succeeded.
        let candidates = fold_dirty_candidates(batches.iter().flatten());
        if candidates.is_empty() {
            return None;
        }
        let dirty = self.clone();
        Some(Box::pin(async move {
            let now = Instant::now();
            let admitted: Vec<DirtyHint> = candidates
                .into_iter()
                .filter(|cand| {
                    if cand.has_unscoped_span {
                        return true;
                    }
                    cand.agent_ids.iter().any(|aid| {
                        dirty
                            .limiter
                            .allow_candidate_at(&cand.hint.session_id, Some(aid), now)
                    })
                })
                .map(|cand| cand.hint)
                .collect();
            if !admitted.is_empty() {
                dirty.apply_hints(&admitted).await;
            }
        }))
    }
}

#[cfg(test)]
mod fold_tests {
    use super::*;
    use crate::session_summary::test_span::span_at;

    #[test]
    fn fold_empty() {
        assert!(fold_dirty_hints([]).is_empty());
    }

    #[test]
    fn fold_one_session_many_spans() {
        let spans = vec![span_at("a", 10), span_at("a", 5), span_at("a", 20)];
        let hints = fold_dirty_hints(&spans);
        assert_eq!(hints.len(), 1);
        assert_eq!(hints[0].session_id, "a");
        assert_eq!(
            crate::models::event_time::from_ns(hints[0].min_ts_ns),
            chrono::TimeZone::timestamp_opt(&Utc, 5, 0).unwrap()
        );
        assert_eq!(
            crate::models::event_time::from_ns(hints[0].max_ts_ns),
            chrono::TimeZone::timestamp_opt(&Utc, 20, 0).unwrap()
        );
    }

    #[test]
    fn fold_many_sessions() {
        let spans = vec![span_at("b", 2), span_at("a", 1), span_at("b", 9)];
        let hints = fold_dirty_hints(&spans);
        assert_eq!(hints.len(), 2);
        assert_eq!(hints[0].session_id, "a");
        assert_eq!(hints[1].session_id, "b");
        assert_eq!(
            crate::models::event_time::from_ns(hints[1].min_ts_ns),
            chrono::TimeZone::timestamp_opt(&Utc, 2, 0).unwrap()
        );
        assert_eq!(
            crate::models::event_time::from_ns(hints[1].max_ts_ns),
            chrono::TimeZone::timestamp_opt(&Utc, 9, 0).unwrap()
        );
    }

    #[test]
    fn fold_skips_empty_session_id() {
        let spans = vec![span_at("", 1), span_at("  ", 2), span_at("ok", 3)];
        let hints = fold_dirty_hints(&spans);
        assert_eq!(hints.len(), 1);
        assert_eq!(hints[0].session_id, "ok");
    }

    #[test]
    fn fold_skips_non_legacy_sp_obs_mode_recording_spans() {
        let mut s_legacy = span_at("ses-legacy", 10);
        s_legacy
            .attributes
            .insert("sp.obs.mode".to_string(), "legacy".to_string());
        let mut s_direct = span_at("ses-direct", 20);
        s_direct
            .attributes
            .insert("sp.obs.mode".to_string(), "direct_obs".to_string());
        let mut s_disabled = span_at("ses-disabled", 30);
        s_disabled
            .attributes
            .insert("sp.obs.mode".to_string(), "obs_disabled".to_string());
        let s_obs = span_at("ses-obs", 40);

        let hints = fold_dirty_hints(&[s_legacy, s_direct, s_disabled, s_obs]);
        let ids: Vec<&str> = hints.iter().map(|h| h.session_id.as_str()).collect();
        assert_eq!(ids, vec!["ses-legacy", "ses-obs"]);
    }
}
