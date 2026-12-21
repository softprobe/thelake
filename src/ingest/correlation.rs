//! Per-workspace `trace_id -> session_id` correlation for the ingest coalesce worker.
//!
//! Only non-recording spans participate; once a `trace_id` resolves, the first `session_id`
//! sticks until TTL expiry so conflicting spans cannot overwrite the cached mapping.

use crate::ingest::coalesce::{BatchProcessor, WeightedItem};
use crate::models::span::{is_recording_span, stamp_span_session};
use crate::models::Span;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct CorrelationConfig {
    pub pending_window: Duration,
    pub resolved_ttl: Duration,
    pub max_resolved_traces_per_workspace: usize,
    pub max_resolved_traces_global: usize,
    pub max_pending_spans_per_workspace: usize,
    pub max_pending_spans_global: usize,
    pub max_pending_spans_per_trace: usize,
}

impl Default for CorrelationConfig {
    fn default() -> Self {
        Self {
            pending_window: Duration::from_secs(2),
            resolved_ttl: Duration::from_secs(10 * 60),
            max_resolved_traces_per_workspace: 4096,
            max_resolved_traces_global: 65_536,
            max_pending_spans_per_workspace: 4096,
            max_pending_spans_global: 32_768,
            max_pending_spans_per_trace: 256,
        }
    }
}

/// Lock-free process-wide caps across workspaces so tenant workers never share a lock.
#[derive(Debug)]
pub struct GlobalCorrelationBudgets {
    pending_spans: AtomicUsize,
    resolved_traces: AtomicUsize,
    max_pending_spans: usize,
    max_resolved_traces: usize,
}

static SHARED_GLOBAL_BUDGETS: OnceLock<Arc<GlobalCorrelationBudgets>> = OnceLock::new();

impl GlobalCorrelationBudgets {
    pub fn shared() -> Arc<Self> {
        let defaults = CorrelationConfig::default();
        SHARED_GLOBAL_BUDGETS
            .get_or_init(|| {
                Arc::new(Self::new(
                    defaults.max_pending_spans_global,
                    defaults.max_resolved_traces_global,
                ))
            })
            .clone()
    }

    pub fn new(max_pending_spans: usize, max_resolved_traces: usize) -> Self {
        Self {
            pending_spans: AtomicUsize::new(0),
            resolved_traces: AtomicUsize::new(0),
            max_pending_spans,
            max_resolved_traces,
        }
    }

    pub fn pending_spans(&self) -> usize {
        self.pending_spans.load(Ordering::Acquire)
    }

    pub fn resolved_traces(&self) -> usize {
        self.resolved_traces.load(Ordering::Acquire)
    }

    fn sub_pending(&self, count: usize) {
        if count == 0 {
            return;
        }
        let _ = self
            .pending_spans
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(count))
            });
    }

    fn sub_resolved(&self, count: usize) {
        if count == 0 {
            return;
        }
        let _ = self
            .resolved_traces
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                Some(cur.saturating_sub(count))
            });
    }
}

enum TraceEntry<T> {
    Pending {
        seq: u64,
        deadline: Instant,
        held: Vec<WeightedItem<T>>,
    },
    Resolved {
        seq: u64,
        session_id: String,
        deadline: Instant,
    },
}

struct QueueItem {
    trace_id: String,
    seq: u64,
    deadline: Instant,
}

pub struct TraceCorrelator<T = Span> {
    config: CorrelationConfig,
    global: Arc<GlobalCorrelationBudgets>,
    seq: u64,
    entries: HashMap<String, TraceEntry<T>>,
    pending_fifo: VecDeque<QueueItem>,
    resolved_fifo: VecDeque<QueueItem>,
    local_pending_spans: usize,
    local_pending_bytes: usize,
    local_resolved_traces: usize,
}

impl<T> Drop for TraceCorrelator<T> {
    fn drop(&mut self) {
        self.global.sub_pending(self.local_pending_spans);
        self.global.sub_resolved(self.local_resolved_traces);
        self.local_pending_spans = 0;
        self.local_pending_bytes = 0;
        self.local_resolved_traces = 0;
    }
}

impl TraceCorrelator<Span> {
    pub fn new(config: CorrelationConfig, global: Arc<GlobalCorrelationBudgets>) -> Self {
        Self {
            config,
            global,
            seq: 0,
            entries: HashMap::new(),
            pending_fifo: VecDeque::new(),
            resolved_fifo: VecDeque::new(),
            local_pending_spans: 0,
            local_pending_bytes: 0,
            local_resolved_traces: 0,
        }
    }

    pub fn for_workspace() -> Self {
        Self::new(
            CorrelationConfig::default(),
            GlobalCorrelationBudgets::shared(),
        )
    }

    pub fn local_pending_spans(&self) -> usize {
        self.local_pending_spans
    }

    pub fn local_resolved_traces(&self) -> usize {
        self.local_resolved_traces
    }

    fn resolve_trace(
        &mut self,
        now: Instant,
        trace_id: &str,
        incoming_sid: &str,
        ready: &mut Vec<WeightedItem<Span>>,
    ) -> String {
        let exp = now + self.config.resolved_ttl;
        match self.entries.get(trace_id) {
            Some(TraceEntry::Resolved {
                session_id,
                deadline,
                ..
            }) if now < *deadline => return session_id.clone(),
            Some(TraceEntry::Resolved { .. }) => {
                self.entries.remove(trace_id);
                self.local_resolved_traces = self.local_resolved_traces.saturating_sub(1);
                self.global.sub_resolved(1);
            }
            Some(TraceEntry::Pending { .. }) => {
                if let Some(TraceEntry::Pending { held, .. }) = self.entries.remove(trace_id) {
                    let count = held.len();
                    let bytes: usize = held.iter().map(|w| w.bytes).sum();
                    self.local_pending_spans = self.local_pending_spans.saturating_sub(count);
                    self.local_pending_bytes = self.local_pending_bytes.saturating_sub(bytes);
                    self.global.sub_pending(count);
                    for mut weighted in held {
                        stamp_span_session(&mut weighted.item, incoming_sid);
                        ready.push(weighted);
                    }
                }
            }
            None => {}
        }

        if self.config.max_resolved_traces_per_workspace == 0
            || self.config.max_resolved_traces_global == 0
        {
            return incoming_sid.to_string();
        }

        self.sweep_expired_resolved(now);
        while self.local_resolved_traces >= self.config.max_resolved_traces_per_workspace
            || self.global.resolved_traces() >= self.global.max_resolved_traces
        {
            if !self.evict_oldest_resolved() {
                return incoming_sid.to_string();
            }
        }

        self.seq += 1;
        let seq = self.seq;
        self.entries.insert(
            trace_id.to_string(),
            TraceEntry::Resolved {
                seq,
                session_id: incoming_sid.to_string(),
                deadline: exp,
            },
        );
        self.resolved_fifo.push_back(QueueItem {
            trace_id: trace_id.to_string(),
            seq,
            deadline: exp,
        });
        self.local_resolved_traces += 1;
        self.global.resolved_traces.fetch_add(1, Ordering::AcqRel);
        incoming_sid.to_string()
    }

    fn pop_pending(&mut self, trace_id: &str, ready: &mut Vec<WeightedItem<Span>>) {
        if let Some(TraceEntry::Pending { held, .. }) = self.entries.remove(trace_id) {
            let count = held.len();
            let bytes: usize = held.iter().map(|w| w.bytes).sum();
            self.local_pending_spans = self.local_pending_spans.saturating_sub(count);
            self.local_pending_bytes = self.local_pending_bytes.saturating_sub(bytes);
            self.global.sub_pending(count);
            ready.extend(held);
        }
    }

    fn evict_oldest_pending(&mut self, ready: &mut Vec<WeightedItem<Span>>) -> bool {
        while let Some(item) = self.pending_fifo.pop_front() {
            let matches = matches!(
                self.entries.get(&item.trace_id),
                Some(TraceEntry::Pending { seq, .. }) if *seq == item.seq
            );
            if matches {
                self.pop_pending(&item.trace_id, ready);
                return true;
            }
        }
        false
    }

    fn evict_oldest_resolved(&mut self) -> bool {
        while let Some(item) = self.resolved_fifo.pop_front() {
            let matches = matches!(
                self.entries.get(&item.trace_id),
                Some(TraceEntry::Resolved { seq, .. }) if *seq == item.seq
            );
            if matches {
                self.entries.remove(&item.trace_id);
                self.local_resolved_traces = self.local_resolved_traces.saturating_sub(1);
                self.global.sub_resolved(1);
                return true;
            }
        }
        false
    }

    fn sweep_expired_resolved(&mut self, now: Instant) {
        while let Some(head) = self.resolved_fifo.front() {
            let state = match self.entries.get(&head.trace_id) {
                Some(TraceEntry::Resolved { seq, deadline, .. }) if *seq == head.seq => {
                    Some(*deadline)
                }
                _ => None,
            };
            let Some(deadline) = state else {
                self.resolved_fifo.pop_front();
                continue;
            };
            if now < deadline {
                break;
            }
            let head = self.resolved_fifo.pop_front().expect("checked front");
            self.entries.remove(&head.trace_id);
            self.local_resolved_traces = self.local_resolved_traces.saturating_sub(1);
            self.global.sub_resolved(1);
        }
    }

    fn compact_pending_head(&mut self) {
        while let Some(head) = self.pending_fifo.front() {
            let active = matches!(
                self.entries.get(&head.trace_id),
                Some(TraceEntry::Pending { seq, .. }) if *seq == head.seq
            );
            if active {
                break;
            }
            self.pending_fifo.pop_front();
        }
    }

    fn enforce_pending_quotas(&mut self, ready: &mut Vec<WeightedItem<Span>>) {
        while self.local_pending_spans > self.config.max_pending_spans_per_workspace {
            if !self.evict_oldest_pending(ready) {
                break;
            }
        }
        while self.global.pending_spans() > self.global.max_pending_spans {
            if !self.evict_oldest_pending(ready) {
                break;
            }
        }
    }
}

impl BatchProcessor<Span> for TraceCorrelator<Span> {
    fn ingest(
        &mut self,
        now: Instant,
        mut items: Vec<WeightedItem<Span>>,
        ready: &mut Vec<WeightedItem<Span>>,
    ) {
        if items.is_empty() {
            return;
        }
        if self.config.pending_window.is_zero() {
            // Zero pending_window only disables holding; keep resolving and stamping siblings via the TTL cache.
            for weighted in &mut items {
                if is_recording_span(&weighted.item)
                    || weighted.item.session_id.is_empty()
                    || weighted.item.trace_id.is_empty()
                {
                    continue;
                }
                let sid = weighted.item.session_id.clone();
                let _ = self.resolve_trace(now, &weighted.item.trace_id, &sid, ready);
                stamp_span_session(&mut weighted.item, &sid);
            }
            for mut weighted in items {
                if !is_recording_span(&weighted.item)
                    && weighted.item.session_id.is_empty()
                    && !weighted.item.trace_id.is_empty()
                {
                    if let Some(TraceEntry::Resolved {
                        session_id,
                        deadline,
                        ..
                    }) = self.entries.get(&weighted.item.trace_id)
                    {
                        if now < *deadline {
                            let sid = session_id.clone();
                            stamp_span_session(&mut weighted.item, &sid);
                        }
                    }
                }
                ready.push(weighted);
            }
            return;
        }

        for weighted in &mut items {
            if is_recording_span(&weighted.item)
                || weighted.item.session_id.is_empty()
                || weighted.item.trace_id.is_empty()
            {
                continue;
            }
            let sid = weighted.item.session_id.clone();
            let trace_id = weighted.item.trace_id.clone();
            let _ = self.resolve_trace(now, &trace_id, &sid, ready);
            stamp_span_session(&mut weighted.item, &sid);
        }

        let mut trace_order: Vec<String> = Vec::new();
        let mut unresolved_by_trace: HashMap<String, Vec<WeightedItem<Span>>> = HashMap::new();

        for weighted in items {
            if is_recording_span(&weighted.item)
                || !weighted.item.session_id.is_empty()
                || weighted.item.trace_id.is_empty()
            {
                ready.push(weighted);
            } else {
                let tid = weighted.item.trace_id.clone();
                if !unresolved_by_trace.contains_key(&tid) {
                    trace_order.push(tid.clone());
                }
                unresolved_by_trace.entry(tid).or_default().push(weighted);
            }
        }

        for tid in trace_order {
            let Some(mut group) = unresolved_by_trace.remove(&tid) else {
                continue;
            };

            let resolved_sid = match self.entries.get(&tid) {
                Some(TraceEntry::Resolved {
                    session_id,
                    deadline,
                    ..
                }) if now < *deadline => Some(session_id.clone()),
                Some(TraceEntry::Resolved { .. }) => {
                    self.entries.remove(&tid);
                    self.local_resolved_traces = self.local_resolved_traces.saturating_sub(1);
                    self.global.sub_resolved(1);
                    None
                }
                _ => None,
            };

            if let Some(sid) = resolved_sid {
                for weighted in &mut group {
                    stamp_span_session(&mut weighted.item, &sid);
                }
                ready.extend(group);
                continue;
            }

            let group_len = group.len();
            if group_len > self.config.max_pending_spans_per_trace
                || self.config.max_pending_spans_per_workspace == 0
                || self.config.max_pending_spans_global == 0
            {
                self.pop_pending(&tid, ready);
                ready.extend(group);
                continue;
            }

            let group_bytes: usize = group.iter().map(|w| w.bytes).sum();
            let mut appended_to_existing = false;
            let mut overflowed_existing = false;

            if let Some(TraceEntry::Pending { held, .. }) = self.entries.get_mut(&tid) {
                if held.len() + group_len > self.config.max_pending_spans_per_trace {
                    overflowed_existing = true;
                } else {
                    held.append(&mut group);
                    appended_to_existing = true;
                }
            }

            if overflowed_existing {
                self.pop_pending(&tid, ready);
                ready.extend(group);
                continue;
            }

            if appended_to_existing {
                self.local_pending_spans += group_len;
                self.local_pending_bytes += group_bytes;
                self.global
                    .pending_spans
                    .fetch_add(group_len, Ordering::AcqRel);
                self.enforce_pending_quotas(ready);
                continue;
            }

            // If another workspace already fills the shared global ceiling and this worker has
            // nothing local to evict, emit unmodified rather than overshooting global bounds.
            if self.local_pending_spans == 0
                && self.global.pending_spans() + group_len > self.global.max_pending_spans
            {
                ready.extend(group);
                continue;
            }

            self.seq += 1;
            let seq = self.seq;
            let deadline = now + self.config.pending_window;
            self.entries.insert(
                tid.clone(),
                TraceEntry::Pending {
                    seq,
                    deadline,
                    held: group,
                },
            );
            self.pending_fifo.push_back(QueueItem {
                trace_id: tid,
                seq,
                deadline,
            });
            self.local_pending_spans += group_len;
            self.local_pending_bytes += group_bytes;
            self.global
                .pending_spans
                .fetch_add(group_len, Ordering::AcqRel);
            self.enforce_pending_quotas(ready);
        }
    }

    fn drain_expired(&mut self, now: Instant, ready: &mut Vec<WeightedItem<Span>>) {
        self.sweep_expired_resolved(now);
        while let Some(head) = self.pending_fifo.front() {
            let deadline = match self.entries.get(&head.trace_id) {
                Some(TraceEntry::Pending { seq, deadline, .. }) if *seq == head.seq => {
                    Some(*deadline)
                }
                _ => None,
            };
            let Some(deadline) = deadline else {
                self.pending_fifo.pop_front();
                continue;
            };
            if now < deadline {
                break;
            }
            let head = self.pending_fifo.pop_front().expect("checked front");
            self.pop_pending(&head.trace_id, ready);
        }
    }

    fn drain_all(&mut self, ready: &mut Vec<WeightedItem<Span>>) {
        while let Some(item) = self.pending_fifo.pop_front() {
            let matches = matches!(
                self.entries.get(&item.trace_id),
                Some(TraceEntry::Pending { seq, .. }) if *seq == item.seq
            );
            if matches {
                self.pop_pending(&item.trace_id, ready);
            }
        }
    }

    fn next_expiry(&mut self) -> Option<Instant> {
        self.compact_pending_head();
        self.pending_fifo.front().map(|item| item.deadline)
    }

    fn held_bytes(&self) -> usize {
        self.local_pending_bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn test_span(trace_id: &str, span_id: &str, session_id: &str, is_recording: bool) -> Span {
        let mut attributes = HashMap::new();
        if !session_id.is_empty() {
            attributes.insert("sp.session.id".to_string(), session_id.to_string());
        }
        if is_recording {
            attributes.insert("sp.observation.type".to_string(), "recording".to_string());
        }
        Span {
            session_id: session_id.to_string(),
            trace_id: trace_id.to_string(),
            span_id: span_id.to_string(),
            parent_span_id: None,
            app_id: "test-app".to_string(),
            organization_id: None,
            workspace_id: Some("ws-1".to_string()),
            agent_id: None,
            agent_name: None,
            message_type: "op".to_string(),
            span_kind: None,
            timestamp: chrono::Utc::now(),
            end_timestamp: None,
            attributes,
            resource_attributes: HashMap::new(),
            events: Vec::new(),
            status_code: None,
            status_message: None,
            http_request_method: None,
            http_request_path: None,
            http_request_headers: None,
            http_request_body: None,
            http_response_status_code: None,
            http_response_headers: None,
            http_response_body: None,
            ingest_provenance: crate::payload_policy::IngestProvenance::Observation,
        }
    }

    fn weighted(span: Span, bytes: usize) -> WeightedItem<Span> {
        WeightedItem {
            item: span,
            bytes,
            batch_count: 1,
        }
    }

    #[test]
    fn out_of_order_correlation_late_child_fast_path_and_orphan_timeout() {
        let now = Instant::now();
        let global = Arc::new(GlobalCorrelationBudgets::new(100, 100));
        let mut corr = TraceCorrelator::new(CorrelationConfig::default(), global.clone());
        let mut ready = Vec::new();

        corr.ingest(
            now,
            vec![weighted(test_span("trace-42", "obi-1", "", false), 100)],
            &mut ready,
        );
        assert!(ready.is_empty());
        assert_eq!(corr.local_pending_spans(), 1);
        assert_eq!(global.pending_spans(), 1);
        assert_eq!(corr.held_bytes(), 100);

        corr.ingest(
            now + Duration::from_millis(50),
            vec![weighted(
                test_span("trace-42", "browser-1", "sess-ota-e2e", false),
                80,
            )],
            &mut ready,
        );
        assert_eq!(ready.len(), 2);
        assert_eq!(corr.local_pending_spans(), 0);
        assert_eq!(corr.held_bytes(), 0);
        assert_eq!(global.pending_spans(), 0);
        assert_eq!(corr.local_resolved_traces(), 1);
        assert_eq!(global.resolved_traces(), 1);
        for item in &ready {
            assert_eq!(item.item.session_id, "sess-ota-e2e");
            assert_eq!(
                item.item
                    .attributes
                    .get("sp.session.id")
                    .map(String::as_str),
                Some("sess-ota-e2e")
            );
            assert_eq!(
                item.item.attributes.get("session.id").map(String::as_str),
                Some("sess-ota-e2e")
            );
        }
        ready.clear();

        corr.ingest(
            now + Duration::from_millis(500),
            vec![weighted(test_span("trace-42", "obi-late", "", false), 50)],
            &mut ready,
        );
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].item.session_id, "sess-ota-e2e");
        ready.clear();

        corr.ingest(
            now + Duration::from_millis(700),
            vec![
                weighted(
                    test_span("trace-42", "late-conflict", "sess-other", false),
                    50,
                ),
                weighted(test_span("trace-42", "late-empty", "", false), 50),
            ],
            &mut ready,
        );
        assert_eq!(ready.len(), 2);
        assert_eq!(ready[0].item.session_id, "sess-other");
        assert_eq!(ready[1].item.session_id, "sess-ota-e2e");
        assert_eq!(corr.resolved_fifo.len(), 1);
        ready.clear();

        corr.ingest(
            now + Duration::from_millis(100),
            vec![weighted(test_span("trace-orphan", "s9", "", false), 60)],
            &mut ready,
        );
        assert!(ready.is_empty());
        assert_eq!(corr.next_expiry(), Some(now + Duration::from_millis(2100)));

        corr.drain_expired(now + Duration::from_millis(2050), &mut ready);
        assert!(ready.is_empty());

        corr.drain_expired(now + Duration::from_millis(2100), &mut ready);
        assert_eq!(ready.len(), 1);
        assert_eq!(ready[0].item.span_id, "s9");
        assert_eq!(ready[0].item.session_id, "");
        assert!(!ready[0].item.attributes.contains_key("sp.session.id"));
        assert_eq!(corr.local_pending_spans(), 0);
        assert_eq!(global.pending_spans(), 0);
    }

    #[test]
    fn recording_and_empty_trace_id_never_hold_or_correlate_trace() {
        let now = Instant::now();
        let global = Arc::new(GlobalCorrelationBudgets::new(100, 100));
        let mut corr = TraceCorrelator::new(CorrelationConfig::default(), global);
        let mut ready = Vec::new();

        corr.ingest(
            now,
            vec![
                weighted(test_span("trace-rec", "rec-1", "sess-rec", true), 20),
                weighted(test_span("", "empty-tid", "", false), 20),
            ],
            &mut ready,
        );
        assert_eq!(ready.len(), 2);
        assert_eq!(corr.local_resolved_traces(), 0);
        assert_eq!(corr.local_pending_spans(), 0);
        ready.clear();

        corr.ingest(
            now,
            vec![weighted(test_span("trace-rec", "child-1", "", false), 20)],
            &mut ready,
        );
        assert!(
            ready.is_empty(),
            "recording span session must not resolve trace_id for non-recording siblings"
        );
    }

    #[test]
    fn enforces_per_trace_workspace_global_and_resolved_bounds() {
        let now = Instant::now();
        let global = Arc::new(GlobalCorrelationBudgets::new(5, 3));
        let cfg = CorrelationConfig {
            pending_window: Duration::from_secs(2),
            resolved_ttl: Duration::from_secs(600),
            max_resolved_traces_per_workspace: 2,
            max_resolved_traces_global: 3,
            max_pending_spans_per_workspace: 3,
            max_pending_spans_global: 5,
            max_pending_spans_per_trace: 2,
        };
        let mut corr_a = TraceCorrelator::new(cfg.clone(), global.clone());
        let mut corr_b = TraceCorrelator::new(cfg, global.clone());
        let mut ready = Vec::new();

        corr_a.ingest(
            now,
            vec![
                weighted(test_span("t-big", "1", "", false), 10),
                weighted(test_span("t-big", "2", "", false), 10),
            ],
            &mut ready,
        );
        assert!(ready.is_empty());
        assert_eq!(corr_a.local_pending_spans(), 2);

        corr_a.ingest(
            now + Duration::from_millis(10),
            vec![weighted(test_span("t-big", "3", "", false), 10)],
            &mut ready,
        );
        assert_eq!(ready.len(), 3);
        assert_eq!(corr_a.local_pending_spans(), 0);
        ready.clear();

        corr_b.ingest(
            now,
            vec![weighted(test_span("t-b", "b1", "", false), 10)],
            &mut ready,
        );
        assert_eq!(corr_b.local_pending_spans(), 1);

        for i in 0..5 {
            corr_a.ingest(
                now + Duration::from_millis(i + 1),
                vec![weighted(
                    test_span(&format!("t-a-{i}"), &format!("s-{i}"), "", false),
                    10,
                )],
                &mut ready,
            );
        }
        assert_eq!(ready.len(), 2);
        assert_eq!(corr_a.local_pending_spans(), 3);
        assert_eq!(corr_b.local_pending_spans(), 1);
        assert_eq!(global.pending_spans(), 4);
        ready.clear();

        let mut corr_c = TraceCorrelator::new(
            CorrelationConfig {
                max_pending_spans_global: 5,
                ..CorrelationConfig::default()
            },
            global.clone(),
        );
        corr_c.ingest(
            now,
            vec![
                weighted(test_span("t-c", "c1", "", false), 10),
                weighted(test_span("t-c", "c2", "", false), 10),
            ],
            &mut ready,
        );
        assert_eq!(ready.len(), 2);
        assert_eq!(corr_c.local_pending_spans(), 0);
        ready.clear();

        for i in 0..4 {
            corr_a.ingest(
                now + Duration::from_millis(i),
                vec![weighted(
                    test_span(
                        &format!("res-{i}"),
                        &format!("r-{i}"),
                        &format!("s-{i}"),
                        false,
                    ),
                    10,
                )],
                &mut ready,
            );
        }
        assert_eq!(corr_a.local_resolved_traces(), 2);
        assert_eq!(global.resolved_traces(), 2);

        drop(corr_a);
        drop(corr_b);
        drop(corr_c);
        assert_eq!(global.pending_spans(), 0);
        assert_eq!(global.resolved_traces(), 0);
    }

    #[test]
    fn zero_pending_window_bypasses_hold_but_reuses_resolved_cache() {
        let now = Instant::now();
        let global = Arc::new(GlobalCorrelationBudgets::new(100, 100));
        let cfg = CorrelationConfig {
            pending_window: Duration::ZERO,
            ..CorrelationConfig::default()
        };
        let mut corr = TraceCorrelator::new(cfg, global);
        let mut ready = Vec::new();

        corr.ingest(
            now,
            vec![weighted(test_span("t-zero", "1", "sess-z", false), 10)],
            &mut ready,
        );
        corr.ingest(
            now + Duration::from_millis(10),
            vec![weighted(test_span("t-zero", "2", "", false), 10)],
            &mut ready,
        );
        assert_eq!(ready.len(), 2);
        assert_eq!(ready[1].item.session_id, "sess-z");
    }
}
