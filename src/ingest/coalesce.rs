use anyhow::{anyhow, Result};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::error::TryRecvError;
use tokio::sync::{mpsc, oneshot, Notify};
use tracing::warn;

type BoxFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
type WriteFn<T> = Arc<dyn Fn(Vec<Vec<T>>) -> BoxFuture + Send + Sync>;

/// Absolute eager ceiling — soft config cannot raise eager above this.
pub(crate) const ABSOLUTE_EAGER_PENDING_BYTES: usize = 128 * 1024 * 1024; // 128 MiB
/// Absolute hard ceiling — soft `buffer_size_mb` is clamped to this.
pub(crate) const ABSOLUTE_MAX_PENDING_BYTES: usize = 256 * 1024 * 1024; // 256 MiB

/// Resolve soft `buffer_size_mb` into (max_pending, eager_pending) wire bytes.
/// Clamped to absolute ceilings; eager is half of effective max (capped).
pub(crate) fn resolve_byte_limits(buffer_size_mb: u64) -> (usize, usize) {
    let mb = if buffer_size_mb == 0 {
        (ABSOLUTE_MAX_PENDING_BYTES / (1024 * 1024)) as u64
    } else {
        buffer_size_mb
    };
    let soft = (mb as usize).saturating_mul(1024 * 1024);
    let max = soft.clamp(1, ABSOLUTE_MAX_PENDING_BYTES);
    let eager = (max / 2).clamp(1, ABSOLUTE_EAGER_PENDING_BYTES).min(max);
    (max, eager)
}

enum Msg<T> {
    Data {
        items: Vec<T>,
        bytes: usize,
    },
    Flush {
        all: bool,
        ack: oneshot::Sender<Result<()>>,
    },
}

pub struct WeightedItem<T> {
    pub item: T,
    pub bytes: usize,
    pub batch_count: usize,
}

pub trait BatchProcessor<T>: Send + 'static {
    fn ingest(
        &mut self,
        now: Instant,
        items: Vec<WeightedItem<T>>,
        ready: &mut Vec<WeightedItem<T>>,
    );
    fn drain_expired(&mut self, now: Instant, ready: &mut Vec<WeightedItem<T>>);
    fn drain_all(&mut self, ready: &mut Vec<WeightedItem<T>>);
    fn next_expiry(&mut self) -> Option<Instant>;
    fn held_bytes(&self) -> usize;
}

/// Per-signal soft coalesce queue (logs / spans / metrics).
pub struct CoalesceBuf<T: Send + 'static> {
    tx: mpsc::UnboundedSender<Msg<T>>,
    /// OTLP body bytes accepted but not yet drained (includes channel in-flight).
    pending_bytes: Arc<AtomicUsize>,
    /// Soft backpressure threshold (≤ [`ABSOLUTE_MAX_PENDING_BYTES`]).
    max_pending_bytes: usize,
    /// Wakes enqueues blocked on `max_pending_bytes`.
    capacity: Arc<Notify>,
}

impl<T: Send + 'static> CoalesceBuf<T> {
    /// Absolute-limit buffer (unit tests).
    #[cfg(test)]
    pub fn new(interval_secs: u64, write: WriteFn<T>) -> Arc<Self> {
        Self::with_limits(
            interval_secs,
            ABSOLUTE_MAX_PENDING_BYTES,
            ABSOLUTE_EAGER_PENDING_BYTES,
            write,
        )
    }

    #[cfg(test)]
    pub fn with_limits(
        interval_secs: u64,
        max_pending_bytes: usize,
        eager_pending_bytes: usize,
        write: WriteFn<T>,
    ) -> Arc<Self> {
        Self::with_limits_and_processor(
            interval_secs,
            max_pending_bytes,
            eager_pending_bytes,
            write,
            None,
        )
    }

    #[cfg(test)]
    pub fn with_limits_and_processor(
        interval_secs: u64,
        max_pending_bytes: usize,
        eager_pending_bytes: usize,
        write: WriteFn<T>,
        processor: Option<Box<dyn BatchProcessor<T>>>,
    ) -> Arc<Self> {
        Self::with_limits_processor_and_concurrency(
            interval_secs,
            max_pending_bytes,
            eager_pending_bytes,
            write,
            processor,
            1,
        )
    }

    pub fn with_limits_processor_and_concurrency(
        interval_secs: u64,
        max_pending_bytes: usize,
        eager_pending_bytes: usize,
        write: WriteFn<T>,
        processor: Option<Box<dyn BatchProcessor<T>>>,
        max_concurrent_flushes: usize,
    ) -> Arc<Self> {
        let max_pending_bytes = max_pending_bytes.clamp(1, ABSOLUTE_MAX_PENDING_BYTES);
        let eager_cap = ABSOLUTE_EAGER_PENDING_BYTES.min(max_pending_bytes).max(1);
        let eager_pending_bytes = eager_pending_bytes.clamp(1, eager_cap);
        let max_concurrent_flushes = max_concurrent_flushes.max(1);
        let (tx, rx) = mpsc::unbounded_channel();
        let pending_bytes = Arc::new(AtomicUsize::new(0));
        let capacity = Arc::new(Notify::new());
        let this = Arc::new(Self {
            tx,
            pending_bytes: pending_bytes.clone(),
            max_pending_bytes,
            capacity: capacity.clone(),
        });
        spawn_worker(
            rx,
            write,
            Duration::from_secs(interval_secs),
            pending_bytes,
            capacity,
            max_pending_bytes,
            eager_pending_bytes,
            processor,
            max_concurrent_flushes,
        );
        this
    }

    /// Push a batch. `request_size` is the OTLP body length for this POST.
    /// Waits only when the buffer is at the soft max.
    pub async fn enqueue(&self, items: Vec<T>, request_size: usize) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        wait_for_capacity(
            &self.tx,
            &self.pending_bytes,
            &self.capacity,
            self.max_pending_bytes,
        )
        .await?;
        self.pending_bytes.fetch_add(request_size, Ordering::AcqRel);
        crate::self_monitoring::gauge_store::add_ingest_pending(1);
        self.tx
            .send(Msg::Data {
                items,
                bytes: request_size,
            })
            .map_err(|_| {
                release_budget(&self.pending_bytes, &self.capacity, request_size, 1);
                anyhow!("coalesce worker gone")
            })?;
        Ok(())
    }

    /// Flush ready items without draining items held by the `BatchProcessor`.
    pub async fn flush_ready(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        if self
            .tx
            .send(Msg::Flush {
                all: false,
                ack: tx,
            })
            .is_err()
        {
            return Err(anyhow!("coalesce worker gone"));
        }
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(anyhow!("coalesce flush waiter dropped")),
        }
    }

    /// Drain all buffered items, including held `BatchProcessor` items, until empty.
    pub async fn force_flush(&self) -> Result<()> {
        let mut first_err: Option<anyhow::Error> = None;
        loop {
            let (tx, rx) = oneshot::channel();
            if self.tx.send(Msg::Flush { all: true, ack: tx }).is_err() {
                return Err(first_err.unwrap_or_else(|| anyhow!("coalesce worker gone")));
            }
            match rx.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if first_err.is_none() {
                        first_err = Some(e);
                    }
                }
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some(anyhow!("coalesce flush waiter dropped"));
                    }
                    break;
                }
            }
            if self.pending_bytes.load(Ordering::Acquire) == 0 {
                break;
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

async fn wait_for_capacity<T>(
    tx: &mpsc::UnboundedSender<Msg<T>>,
    pending_bytes: &AtomicUsize,
    capacity: &Notify,
    max_pending_bytes: usize,
) -> Result<()> {
    loop {
        let wait = capacity.notified();
        if tx.is_closed() {
            return Err(anyhow!("coalesce worker gone"));
        }
        if pending_bytes.load(Ordering::Acquire) < max_pending_bytes {
            return Ok(());
        }
        tokio::select! {
            _ = wait => {}
            _ = tx.closed() => {
                return Err(anyhow!("coalesce worker gone"));
            }
        }
    }
}

struct WorkerState<T: 'static> {
    ready: Vec<WeightedItem<T>>,
    ready_bytes: usize,
    ready_batches: usize,
    deadline: Option<Instant>,
    hold_expired: bool,
    force_all: bool,
    flush_ready_requested: bool,
    flush_acks: Vec<oneshot::Sender<Result<()>>>,
    processor: Option<Box<dyn BatchProcessor<T>>>,
}

impl<T: 'static> WorkerState<T> {
    fn new(processor: Option<Box<dyn BatchProcessor<T>>>) -> Self {
        Self {
            ready: Vec::new(),
            ready_bytes: 0,
            ready_batches: 0,
            deadline: None,
            hold_expired: false,
            force_all: false,
            flush_ready_requested: false,
            flush_acks: Vec::new(),
            processor,
        }
    }

    fn ingest_data(&mut self, now: Instant, items: Vec<T>, bytes: usize, interval: Duration) {
        let n = items.len();
        if n == 0 {
            return;
        }
        let per = bytes / n;
        let rem = bytes % n;
        let weighted: Vec<WeightedItem<T>> = items
            .into_iter()
            .enumerate()
            .map(|(idx, item)| WeightedItem {
                item,
                bytes: if idx == 0 { per + rem } else { per },
                batch_count: usize::from(idx == 0),
            })
            .collect();

        let prev_len = self.ready.len();
        let was_empty = self.ready.is_empty();
        if let Some(proc) = &mut self.processor {
            proc.ingest(now, weighted, &mut self.ready);
        } else {
            self.ready.extend(weighted);
        }
        for w in &self.ready[prev_len..] {
            self.ready_bytes = self.ready_bytes.saturating_add(w.bytes);
            self.ready_batches = self.ready_batches.saturating_add(w.batch_count);
        }
        if was_empty && !self.ready.is_empty() && !interval.is_zero() {
            self.deadline = Some(now + interval);
        }
    }

    fn drain_expired(&mut self, now: Instant) {
        let Some(proc) = &mut self.processor else {
            return;
        };
        let prev_len = self.ready.len();
        proc.drain_expired(now, &mut self.ready);
        if self.ready.len() > prev_len {
            for w in &self.ready[prev_len..] {
                self.ready_bytes = self.ready_bytes.saturating_add(w.bytes);
                self.ready_batches = self.ready_batches.saturating_add(w.batch_count);
            }
            self.deadline = Some(now);
            self.hold_expired = true;
        }
    }

    fn drain_all_from_processor(&mut self, now: Instant, interval: Duration) {
        let Some(proc) = &mut self.processor else {
            return;
        };
        let prev_len = self.ready.len();
        let was_empty = self.ready.is_empty();
        proc.drain_all(&mut self.ready);
        for w in &self.ready[prev_len..] {
            self.ready_bytes = self.ready_bytes.saturating_add(w.bytes);
            self.ready_batches = self.ready_batches.saturating_add(w.batch_count);
        }
        if was_empty && !self.ready.is_empty() && !interval.is_zero() && self.deadline.is_none() {
            self.deadline = Some(now);
        }
    }

    fn handle_msg(&mut self, now: Instant, msg: Msg<T>, interval: Duration) {
        match msg {
            Msg::Data { items, bytes } => self.ingest_data(now, items, bytes, interval),
            Msg::Flush { all, ack } => {
                if all {
                    self.force_all = true;
                } else {
                    self.flush_ready_requested = true;
                }
                self.flush_acks.push(ack);
            }
        }
    }

    fn ingest_available(&mut self, rx: &mut mpsc::UnboundedReceiver<Msg<T>>, interval: Duration) {
        let now = Instant::now();
        while let Ok(msg) = rx.try_recv() {
            self.handle_msg(now, msg, interval);
        }
    }

    fn total_buffered_bytes(&self) -> usize {
        self.ready_bytes + self.processor.as_ref().map_or(0, |p| p.held_bytes())
    }

    fn should_flush_now(&self, interval: Duration, eager_pending_bytes: usize) -> bool {
        if self.ready.is_empty() {
            return false;
        }
        self.force_all
            || self.flush_ready_requested
            || self.hold_expired
            || interval.is_zero()
            || self.total_buffered_bytes() >= eager_pending_bytes
            || self.deadline.is_some_and(|d| Instant::now() >= d)
    }

    fn next_timer(&mut self, interval: Duration) -> Option<Instant> {
        let coalesce_timer = self
            .deadline
            .filter(|_| !self.ready.is_empty() && !interval.is_zero());
        let proc_timer = self.processor.as_mut().and_then(|p| p.next_expiry());
        match (coalesce_timer, proc_timer) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        }
    }
}

fn should_start_background_flush<T>(
    state: &WorkerState<T>,
    in_flight: usize,
    interval: Duration,
    eager_pending_bytes: usize,
    max_pending_bytes: usize,
) -> bool {
    if state.ready.is_empty() {
        return false;
    }
    if state.force_all || state.flush_ready_requested {
        return true;
    }
    if in_flight == 0 {
        return state.should_flush_now(interval, eager_pending_bytes);
    }
    state.ready_bytes >= max_pending_bytes
}

fn restart_coalesce_deadline<T>(
    state: &mut WorkerState<T>,
    interval: Duration,
    eager_pending_bytes: usize,
) {
    if state.force_all
        || state.flush_ready_requested
        || state.ready.is_empty()
        || interval.is_zero()
    {
        return;
    }
    if state.total_buffered_bytes() >= eager_pending_bytes {
        return;
    }
    state.deadline = Some(Instant::now() + interval);
}

#[allow(clippy::too_many_arguments)]
fn spawn_worker<T: Send + 'static>(
    mut rx: mpsc::UnboundedReceiver<Msg<T>>,
    write: WriteFn<T>,
    interval: Duration,
    pending_bytes: Arc<AtomicUsize>,
    capacity: Arc<Notify>,
    max_pending_bytes: usize,
    eager_pending_bytes: usize,
    processor: Option<Box<dyn BatchProcessor<T>>>,
    max_concurrent_flushes: usize,
) {
    tokio::spawn(async move {
        let mut state = WorkerState::new(processor);
        let mut in_flight: tokio::task::JoinSet<Result<()>> = tokio::task::JoinSet::new();
        // Failures reaped while waiting for a slot, or in `select`, are no longer
        // in the JoinSet. Explicit flush still has to report them.
        let mut flush_error: Option<anyhow::Error> = None;
        // True after a flush has been running, so the next idle loop re-arms the
        // coalesce interval from "write returned" rather than from a byte that
        // arrived while that write was still in flight.
        let mut waiting_on_flush = false;

        loop {
            if rx.is_closed() {
                in_flight.detach_all();
                discard_on_shutdown(&mut rx, &mut state, &pending_bytes, &capacity);
                return;
            }

            state.ingest_available(&mut rx, interval);
            let now = Instant::now();
            state.drain_expired(now);
            if state.force_all {
                state.drain_all_from_processor(now, interval);
            }
            if in_flight.is_empty() {
                if waiting_on_flush {
                    waiting_on_flush = false;
                    restart_coalesce_deadline(&mut state, interval, eager_pending_bytes);
                }
            } else {
                waiting_on_flush = true;
            }

            if should_start_background_flush(
                &state,
                in_flight.len(),
                interval,
                eager_pending_bytes,
                max_pending_bytes,
            ) {
                while in_flight.len() >= max_concurrent_flushes {
                    if let Some(Err(e)) = join_one_flush(&mut in_flight).await {
                        note_flush_error(&mut flush_error, e);
                    }
                }
                // Bytes queued while this task waited for a slot belong in the
                // same file. A single-threaded flush merges that backlog before
                // it cuts.
                state.ingest_available(&mut rx, interval);
                let now = Instant::now();
                state.drain_expired(now);
                if state.force_all {
                    state.drain_all_from_processor(now, interval);
                }
                if should_start_background_flush(
                    &state,
                    in_flight.len(),
                    interval,
                    eager_pending_bytes,
                    max_pending_bytes,
                ) {
                    if let Some(items) = take_ready_batch(&mut state, &pending_bytes, &capacity) {
                        in_flight.spawn((write)(vec![items]));
                        waiting_on_flush = true;
                    }
                }
                if !state.flush_acks.is_empty() {
                    let result = combine_flush_error(
                        &mut flush_error,
                        drain_in_flight(&mut in_flight).await,
                    );
                    state.force_all = false;
                    state.flush_ready_requested = false;
                    for ack in state.flush_acks.drain(..) {
                        let _ = ack.send(match &result {
                            Ok(()) => Ok(()),
                            Err(e) => Err(anyhow!("{e}")),
                        });
                    }
                }
                continue;
            }

            if !state.flush_acks.is_empty() && state.ready.is_empty() {
                let result =
                    combine_flush_error(&mut flush_error, drain_in_flight(&mut in_flight).await);
                state.force_all = false;
                state.flush_ready_requested = false;
                for ack in state.flush_acks.drain(..) {
                    let _ = ack.send(match &result {
                        Ok(()) => Ok(()),
                        Err(e) => Err(anyhow!("{e}")),
                    });
                }
                state.deadline = None;
                waiting_on_flush = false;
                continue;
            }

            // An expired coalesce deadline must not spin the worker while a
            // flush is in flight. New bytes arrive on `rx`; the processor
            // expiry is the only other wake-up that can move rows to `ready`.
            let timer = if in_flight.is_empty() {
                state.next_timer(interval)
            } else {
                state.processor.as_mut().and_then(|p| p.next_expiry())
            };
            tokio::select! {
                biased;
                msg = rx.recv() => {
                    match msg {
                        None => {
                            in_flight.detach_all();
                            discard_on_shutdown(&mut rx, &mut state, &pending_bytes, &capacity);
                            return;
                        }
                        Some(msg) => {
                            state.handle_msg(Instant::now(), msg, interval);
                        }
                    }
                }
                Some(joined) = in_flight.join_next(), if !in_flight.is_empty() => {
                    match joined {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => note_flush_error(&mut flush_error, e),
                        Err(join_err) => {
                            if join_err.is_panic() {
                                std::panic::resume_unwind(join_err.into_panic());
                            }
                            crate::self_monitoring::record_job_error("ingest_coalesce", "flush");
                            warn!("coalesce flush task cancelled: {join_err}");
                        }
                    }
                }
                _ = async {
                    if let Some(d) = timer {
                        let rem = d.saturating_duration_since(Instant::now());
                        tokio::time::sleep(rem).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }, if timer.is_some() => {
                }
            }
        }
    });
}

fn take_ready_batch<T>(
    state: &mut WorkerState<T>,
    pending_bytes: &AtomicUsize,
    capacity: &Notify,
) -> Option<Vec<T>> {
    if state.ready.is_empty() {
        return None;
    }
    let items: Vec<T> = std::mem::take(&mut state.ready)
        .into_iter()
        .map(|w| w.item)
        .collect();
    let bytes = std::mem::take(&mut state.ready_bytes);
    let batches = std::mem::take(&mut state.ready_batches);
    state.deadline = None;
    state.hold_expired = false;
    release_budget(pending_bytes, capacity, bytes, batches);
    Some(items)
}

fn note_flush_error(flush_error: &mut Option<anyhow::Error>, error: anyhow::Error) {
    crate::self_monitoring::record_job_error("ingest_coalesce", "flush");
    warn!("coalesce background flush failed after OTLP ack: {error}");
    if flush_error.is_none() {
        *flush_error = Some(error);
    }
}

fn combine_flush_error(flush_error: &mut Option<anyhow::Error>, drained: Result<()>) -> Result<()> {
    match flush_error.take() {
        Some(error) => Err(error),
        None => drained,
    }
}

async fn join_one_flush(in_flight: &mut tokio::task::JoinSet<Result<()>>) -> Option<Result<()>> {
    in_flight.join_next().await.map(|joined| match joined {
        Ok(res) => res,
        Err(join_err) => {
            if join_err.is_panic() {
                std::panic::resume_unwind(join_err.into_panic());
            }
            Err(anyhow!("coalesce flush task cancelled: {join_err}"))
        }
    })
}

async fn drain_in_flight(in_flight: &mut tokio::task::JoinSet<Result<()>>) -> Result<()> {
    let mut first_err: Option<anyhow::Error> = None;
    while let Some(res) = join_one_flush(in_flight).await {
        if let Err(e) = res {
            crate::self_monitoring::record_job_error("ingest_coalesce", "flush");
            warn!("coalesce background flush failed after OTLP ack: {e}");
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

fn release_budget(pending_bytes: &AtomicUsize, capacity: &Notify, bytes: usize, batches: usize) {
    if bytes > 0 {
        // Saturating: a double-release must not wrap to ~usize::MAX (enqueue
        // would then see "always full").
        let _ = pending_bytes.try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
            Some(cur.saturating_sub(bytes))
        });
        capacity.notify_waiters();
    }
    if batches > 0 {
        crate::self_monitoring::gauge_store::sub_ingest_pending(batches);
    }
}

fn discard_on_shutdown<T>(
    rx: &mut mpsc::UnboundedReceiver<Msg<T>>,
    state: &mut WorkerState<T>,
    pending_bytes: &AtomicUsize,
    capacity: &Notify,
) {
    loop {
        match rx.try_recv() {
            Ok(Msg::Data { bytes, .. }) => {
                release_budget(pending_bytes, capacity, bytes, 1);
            }
            Ok(Msg::Flush { ack, .. }) => {
                let _ = ack.send(Err(anyhow!("coalesce worker shutting down")));
            }
            Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
        }
    }
    state.drain_all_from_processor(Instant::now(), Duration::ZERO);
    let bytes = std::mem::take(&mut state.ready_bytes);
    let batches = std::mem::take(&mut state.ready_batches);
    state.ready.clear();
    release_budget(pending_bytes, capacity, bytes, batches);
    for ack in state.flush_acks.drain(..) {
        let _ = ack.send(Err(anyhow!("coalesce worker shutting down")));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc as StdArc;
    use tokio::sync::{Mutex as TokioMutex, Semaphore};

    fn counting_writer(
        calls: StdArc<AtomicUsize>,
        rows: StdArc<TokioMutex<Vec<usize>>>,
        fail: bool,
    ) -> WriteFn<u32> {
        Arc::new(move |batches: Vec<Vec<u32>>| {
            let calls = calls.clone();
            let rows = rows.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                if fail {
                    return Err(anyhow!("forced write failure"));
                }
                let n: usize = batches.iter().map(|b| b.len()).sum();
                rows.lock().await.push(n);
                Ok(())
            })
        })
    }

    fn gated_writer(
        calls: StdArc<AtomicUsize>,
        rows: StdArc<TokioMutex<Vec<usize>>>,
        gate: StdArc<TokioMutex<()>>,
    ) -> WriteFn<u32> {
        Arc::new(move |batches: Vec<Vec<u32>>| {
            let calls = calls.clone();
            let rows = rows.clone();
            let gate = gate.clone();
            Box::pin(async move {
                let _g = gate.lock().await;
                calls.fetch_add(1, Ordering::SeqCst);
                let n: usize = batches.iter().map(|b| b.len()).sum();
                rows.lock().await.push(n);
                Ok(())
            })
        })
    }

    fn semaphore_writer(
        calls: StdArc<AtomicUsize>,
        release: StdArc<Semaphore>,
        panic_after: bool,
    ) -> WriteFn<u32> {
        Arc::new(move |_batches| {
            let calls = calls.clone();
            let release = release.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                let _p = release.acquire().await.unwrap();
                if panic_after {
                    panic!("forced worker death");
                }
                Ok(())
            })
        })
    }

    async fn enq(buf: &CoalesceBuf<u32>, items: Vec<u32>) -> Result<()> {
        let n = items.len();
        buf.enqueue(items, n).await
    }

    async fn wait_calls(calls: &AtomicUsize, n: usize) {
        tokio::time::timeout(Duration::from_secs(3), async {
            while calls.load(Ordering::SeqCst) < n {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("flush worker did not run");
    }

    #[tokio::test]
    async fn interval_zero_worker_flushes_after_enqueue_tick() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(0, counting_writer(calls.clone(), rows.clone(), false));
        enq(&buf, vec![1, 2, 3]).await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        wait_calls(&calls, 1).await;
        assert_eq!(*rows.lock().await, vec![3]);
    }

    #[tokio::test]
    async fn interval_zero_coalesces_bursts_via_try_recv() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let gate = StdArc::new(TokioMutex::new(()));
        let hold = gate.clone().lock_owned().await;
        let buf = CoalesceBuf::new(0, gated_writer(calls.clone(), rows.clone(), gate));
        for i in 0..50u32 {
            enq(&buf, vec![i]).await.unwrap();
        }
        drop(hold);
        wait_calls(&calls, 1).await;
        buf.force_flush().await.unwrap();
        let total: usize = rows.lock().await.iter().sum();
        assert_eq!(total, 50);
        assert!(
            calls.load(Ordering::SeqCst) <= 2,
            "gated burst should coalesce into at most a couple writes, got {}",
            calls.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn enqueue_returns_without_waiting_for_write() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let gate = StdArc::new(TokioMutex::new(()));
        let hold = gate.clone().lock_owned().await;
        let buf = CoalesceBuf::new(60, gated_writer(calls.clone(), rows.clone(), gate));
        tokio::time::timeout(Duration::from_millis(200), enq(&buf, vec![1, 2]))
            .await
            .expect("enqueue timed out — blocked on write")
            .expect("enqueue ok");
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        drop(hold);
        buf.force_flush().await.expect("flush");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(*rows.lock().await, vec![2]);
    }

    #[tokio::test]
    async fn many_small_enqueues_flush_together() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(60, counting_writer(calls.clone(), rows.clone(), false));
        for i in 0..100u32 {
            enq(&buf, vec![i]).await.unwrap();
        }
        buf.force_flush().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(*rows.lock().await, vec![100]);
    }

    #[tokio::test]
    async fn enqueue_during_flush_no_overlapping_writes() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let inflight = StdArc::new(TokioMutex::new(0usize));
        let max_inflight = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));

        let write: WriteFn<u32> = {
            let calls = calls.clone();
            let inflight = inflight.clone();
            let max_inflight = max_inflight.clone();
            let release = release.clone();
            Arc::new(move |_batches| {
                let calls = calls.clone();
                let inflight = inflight.clone();
                let max_inflight = max_inflight.clone();
                let release = release.clone();
                Box::pin(async move {
                    {
                        let mut n = inflight.lock().await;
                        *n += 1;
                        max_inflight.fetch_max(*n, Ordering::SeqCst);
                    }
                    calls.fetch_add(1, Ordering::SeqCst);
                    let _permit = release.acquire().await.unwrap();
                    *inflight.lock().await -= 1;
                    Ok(())
                })
            })
        };

        let buf = CoalesceBuf::new(60, write);
        enq(&buf, vec![1]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        enq(&buf, vec![2]).await.unwrap();
        release.add_permits(2);
        flush.await.unwrap().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(max_inflight.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn background_write_error_does_not_fail_enqueue() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(1, counting_writer(calls.clone(), rows, true));
        enq(&buf, vec![1])
            .await
            .expect("enqueue ok despite later fail");
        let err = buf.force_flush().await;
        assert!(err.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn timer_flushes_without_force_flush() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(1, counting_writer(calls.clone(), rows.clone(), false));
        enq(&buf, vec![1, 2, 3]).await.unwrap();
        wait_calls(&calls, 1).await;
        assert_eq!(*rows.lock().await, vec![3]);
    }

    #[tokio::test]
    async fn first_byte_deadline_not_reset_by_later_enqueues() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(1, counting_writer(calls.clone(), rows.clone(), false));
        let start = Instant::now();
        enq(&buf, vec![1]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(400)).await;
        enq(&buf, vec![2]).await.unwrap();
        wait_calls(&calls, 1).await;
        let elapsed = start.elapsed();
        assert!(
            elapsed < Duration::from_millis(1300),
            "deadline appears reset: {elapsed:?}"
        );
        assert_eq!(*rows.lock().await, vec![2]);
    }

    #[tokio::test]
    async fn pending_cap_applies_backpressure_instead_of_unbounded_growth() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let buf = CoalesceBuf::new(60, semaphore_writer(calls.clone(), release.clone(), false));
        enq(&buf, vec![0]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }

        let chunk = ABSOLUTE_EAGER_PENDING_BYTES / 4;
        let fill_n = ABSOLUTE_MAX_PENDING_BYTES / chunk;
        for i in 0..fill_n {
            buf.enqueue(vec![i as u32], chunk).await.unwrap();
        }
        assert!(buf.pending_bytes.load(Ordering::Acquire) >= ABSOLUTE_MAX_PENDING_BYTES);

        let blocked = {
            let buf = buf.clone();
            tokio::spawn(async move {
                buf.enqueue(vec![999], chunk).await.unwrap();
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !blocked.is_finished(),
            "enqueue must block once pending hits ABSOLUTE_MAX_PENDING_BYTES"
        );

        release.add_permits(64);
        tokio::time::timeout(Duration::from_secs(5), blocked)
            .await
            .expect("backpressured enqueue did not complete")
            .unwrap();
        flush.await.unwrap().unwrap();
        buf.force_flush().await.unwrap();
    }

    #[tokio::test]
    async fn capacity_unblocks_at_drain_before_write_finishes() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let buf = CoalesceBuf::new(60, semaphore_writer(calls.clone(), release.clone(), false));
        enq(&buf, vec![0]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }

        let chunk = ABSOLUTE_MAX_PENDING_BYTES / 4;
        for i in 0..4u32 {
            buf.enqueue(vec![i], chunk).await.unwrap();
        }
        let blocked = {
            let buf = buf.clone();
            tokio::spawn(async move {
                buf.enqueue(vec![99], 1).await.unwrap();
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!blocked.is_finished(), "enqueue should wait on capacity");

        release.add_permits(1);
        while calls.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
        tokio::time::timeout(Duration::from_secs(2), blocked)
            .await
            .expect("capacity not released at drain (still waiting on write)")
            .unwrap();

        release.add_permits(8);
        flush.await.unwrap().unwrap();
        buf.force_flush().await.unwrap();
    }

    #[tokio::test]
    async fn blocked_enqueue_errors_when_worker_dies() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let buf = CoalesceBuf::new(60, semaphore_writer(calls.clone(), release.clone(), true));
        enq(&buf, vec![0]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        let chunk = ABSOLUTE_MAX_PENDING_BYTES / 4;
        for i in 0..4u32 {
            buf.enqueue(vec![i], chunk).await.unwrap();
        }
        let blocked = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.enqueue(vec![99], 1).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!blocked.is_finished());
        release.add_permits(1);
        let err = tokio::time::timeout(Duration::from_secs(2), blocked)
            .await
            .expect("waiter hung after worker death")
            .expect("join");
        assert!(err.is_err(), "expected worker-gone error, got {err:?}");
        let _ = flush.await;
    }

    #[tokio::test]
    async fn force_flush_drains_after_write_error() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let fail_next = StdArc::new(AtomicUsize::new(1));
        let write: WriteFn<u32> = {
            let calls = calls.clone();
            let release = release.clone();
            let fail_next = fail_next.clone();
            Arc::new(move |_batches| {
                let calls = calls.clone();
                let release = release.clone();
                let fail_next = fail_next.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let _p = release.acquire().await.unwrap();
                    if fail_next.fetch_sub(1, Ordering::SeqCst) == 1 {
                        return Err(anyhow!("first write fails"));
                    }
                    Ok(())
                })
            })
        };
        let buf = CoalesceBuf::new(60, write);
        enq(&buf, vec![1]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        enq(&buf, vec![2]).await.unwrap();
        release.add_permits(2);
        let err = flush.await.unwrap();
        assert!(err.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn force_flush_waits_until_write_completes() {
        let started = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let write: WriteFn<u32> = {
            let started = started.clone();
            let release = release.clone();
            Arc::new(move |_batches| {
                let started = started.clone();
                let release = release.clone();
                Box::pin(async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    let _p = release.acquire().await.unwrap();
                    Ok(())
                })
            })
        };
        let buf = CoalesceBuf::new(60, write);
        enq(&buf, vec![1]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while started.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        assert!(
            !flush.is_finished(),
            "force_flush must not return while write is in flight"
        );
        release.add_permits(1);
        flush.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn drop_discards_pending_without_write() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(3600, counting_writer(calls.clone(), rows, false));
        enq(&buf, vec![1]).await.unwrap();
        enq(&buf, vec![2, 3]).await.unwrap();
        drop(buf);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "drop must not flush discarded pending batches"
        );
    }

    #[tokio::test]
    async fn drop_during_coalesce_never_writes_even_after_deadline() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(1, counting_writer(calls.clone(), rows, false));
        enq(&buf, vec![1]).await.unwrap();
        drop(buf);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "shutdown must discard, not flush on timer"
        );
    }

    #[tokio::test]
    async fn drop_with_interval_zero_discards_inflight_channel_messages() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let gate = StdArc::new(TokioMutex::new(()));
        let hold = gate.clone().lock_owned().await;
        let buf = CoalesceBuf::new(0, gated_writer(calls.clone(), rows.clone(), gate));
        enq(&buf, vec![0]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        for i in 1..20u32 {
            enq(&buf, vec![i]).await.unwrap();
        }
        drop(buf);
        drop(hold);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "only the in-flight write may complete; queued messages must be discarded"
        );
        assert_eq!(*rows.lock().await, vec![1]);
    }

    #[tokio::test]
    async fn empty_enqueue_is_noop() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(0, counting_writer(calls.clone(), rows, false));
        buf.enqueue(Vec::<u32>::new(), 0).await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn soft_overshoot_allows_one_request_when_under_max() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let buf = CoalesceBuf::new(60, semaphore_writer(calls.clone(), release.clone(), false));
        let big = ABSOLUTE_MAX_PENDING_BYTES + 1024 * 1024;
        tokio::time::timeout(Duration::from_millis(500), buf.enqueue(vec![1], big))
            .await
            .expect("soft overshoot blocked")
            .unwrap();
        assert!(buf.pending_bytes.load(Ordering::Acquire) > ABSOLUTE_MAX_PENDING_BYTES);
        release.add_permits(4);
        buf.force_flush().await.unwrap();
    }

    #[tokio::test]
    async fn eager_threshold_flushes_before_interval() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(60, counting_writer(calls.clone(), rows.clone(), false));
        let chunk = ABSOLUTE_EAGER_PENDING_BYTES / 2;
        buf.enqueue(vec![1], chunk).await.unwrap();
        buf.enqueue(vec![2], chunk).await.unwrap();
        wait_calls(&calls, 1).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let n: usize = rows.lock().await.iter().sum();
        assert_eq!(n, 2);
    }

    #[tokio::test]
    async fn force_flush_on_empty_is_ok() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let buf = CoalesceBuf::new(60, counting_writer(calls.clone(), rows, false));
        buf.force_flush().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn mid_flush_arrivals_start_new_coalesce_window() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let rows = StdArc::new(TokioMutex::new(Vec::new()));
        let write: WriteFn<u32> = {
            let calls = calls.clone();
            let release = release.clone();
            let rows = rows.clone();
            Arc::new(move |batches| {
                let calls = calls.clone();
                let release = release.clone();
                let rows = rows.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let n: usize = batches.iter().map(|b| b.len()).sum();
                    rows.lock().await.push(n);
                    let _p = release.acquire().await.unwrap();
                    Ok(())
                })
            })
        };
        let buf = CoalesceBuf::new(60, write);
        enq(&buf, vec![1]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        enq(&buf, vec![2, 3]).await.unwrap();
        release.add_permits(2);
        flush.await.unwrap().unwrap();
        assert_eq!(*rows.lock().await, vec![1, 2]);
    }

    #[test]
    fn buffer_byte_thresholds_are_ordered() {
        const {
            assert!(ABSOLUTE_MAX_PENDING_BYTES > ABSOLUTE_EAGER_PENDING_BYTES);
            assert!(ABSOLUTE_EAGER_PENDING_BYTES > 0);
        };
    }

    #[test]
    fn resolve_byte_limits_clamps_and_halves_eager() {
        let (max, eager) = resolve_byte_limits(1);
        assert_eq!(max, 1024 * 1024);
        assert_eq!(eager, 512 * 1024);

        let (max, eager) = resolve_byte_limits(512); // above absolute
        assert_eq!(max, ABSOLUTE_MAX_PENDING_BYTES);
        assert_eq!(eager, ABSOLUTE_EAGER_PENDING_BYTES);

        let (max, eager) = resolve_byte_limits(0); // treat as default absolute
        assert_eq!(max, ABSOLUTE_MAX_PENDING_BYTES);
        assert_eq!(eager, ABSOLUTE_EAGER_PENDING_BYTES);
    }

    /// Soft `buffer_size_mb: 1` must backpressure at 1 MiB, not the absolute 256.
    #[tokio::test]
    async fn soft_one_mib_buffer_applies_backpressure() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let (max, eager) = resolve_byte_limits(1);
        assert_eq!(max, 1024 * 1024);
        let buf = CoalesceBuf::with_limits(
            60,
            max,
            eager,
            semaphore_writer(calls.clone(), release.clone(), false),
        );
        enq(&buf, vec![0]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        let chunk = max / 4;
        for i in 0..4u32 {
            buf.enqueue(vec![i], chunk).await.unwrap();
        }
        assert!(buf.pending_bytes.load(Ordering::Acquire) >= max);
        let blocked = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.enqueue(vec![99], 1).await.unwrap() })
        };
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !blocked.is_finished(),
            "soft 1 MiB cap must block before absolute 256 MiB"
        );
        release.add_permits(16);
        tokio::time::timeout(Duration::from_secs(3), blocked)
            .await
            .expect("blocked enqueue")
            .unwrap();
        flush.await.unwrap().unwrap();
        buf.force_flush().await.unwrap();
    }

    /// Hung write: after drain frees budget, another soft-max can enqueue, then
    /// the next enqueue blocks — bounded degradation, not unbounded growth.
    #[tokio::test]
    async fn hung_write_allows_one_more_soft_max_then_blocks() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let (max, eager) = resolve_byte_limits(1);
        let buf = CoalesceBuf::with_limits(
            60,
            max,
            eager,
            semaphore_writer(calls.clone(), release.clone(), false),
        );
        enq(&buf, vec![0]).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        while calls.load(Ordering::SeqCst) < 1 {
            tokio::task::yield_now().await;
        }
        // Write #1 held. Fill one soft max into the channel.
        let chunk = max / 4;
        for i in 0..4u32 {
            buf.enqueue(vec![i], chunk).await.unwrap();
        }
        let blocked = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.enqueue(vec![42], chunk).await })
        };
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !blocked.is_finished(),
            "second soft-max must wait on capacity"
        );
        assert!(
            buf.pending_bytes.load(Ordering::Acquire) <= max + chunk,
            "must not grow unbounded while write is stuck"
        );
        release.add_permits(32);
        let _ = tokio::time::timeout(Duration::from_secs(3), blocked)
            .await
            .expect("eventually unblocks")
            .expect("join");
        flush.await.unwrap().unwrap();
        buf.force_flush().await.unwrap();
    }

    #[tokio::test]
    async fn processor_holds_and_releases_on_resolution_with_exact_pending_bytes() {
        use crate::ingest::correlation::{
            CorrelationConfig, GlobalCorrelationBudgets, TraceCorrelator,
        };
        use crate::models::Span;
        use std::collections::HashMap;

        fn mk_span(trace_id: &str, span_id: &str, sid: &str) -> Span {
            let mut attributes = HashMap::new();
            if !sid.is_empty() {
                attributes.insert("sp.session.id".to_string(), sid.to_string());
            }
            Span {
                session_id: sid.to_string(),
                trace_id: trace_id.to_string(),
                span_id: span_id.to_string(),
                parent_span_id: None,
                app_id: "app".to_string(),
                organization_id: None,
                workspace_id: None,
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

        let written = StdArc::new(TokioMutex::new(Vec::<Span>::new()));
        let calls = StdArc::new(AtomicUsize::new(0));
        let write: WriteFn<Span> = {
            let written = written.clone();
            let calls = calls.clone();
            Arc::new(move |batches: Vec<Vec<Span>>| {
                let written = written.clone();
                let calls = calls.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let mut guard = written.lock().await;
                    for b in batches {
                        guard.extend(b);
                    }
                    Ok(())
                })
            })
        };

        let global = Arc::new(GlobalCorrelationBudgets::new(100, 100));
        let correlator = TraceCorrelator::new(
            CorrelationConfig {
                pending_window: Duration::from_secs(2),
                ..CorrelationConfig::default()
            },
            global.clone(),
        );
        let buf = CoalesceBuf::with_limits_and_processor(
            0,
            ABSOLUTE_MAX_PENDING_BYTES,
            ABSOLUTE_EAGER_PENDING_BYTES,
            write,
            Some(Box::new(correlator)),
        );

        buf.enqueue(vec![mk_span("tr-1", "sp-obi", "")], 120)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_millis(200), buf.flush_ready())
            .await
            .expect("flush_ready must not stall on held span")
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(buf.pending_bytes.load(Ordering::Acquire), 120);
        assert_eq!(global.pending_spans(), 1);

        buf.enqueue(vec![mk_span("tr-1", "sp-web", "sess-correlated")], 80)
            .await
            .unwrap();
        buf.flush_ready().await.unwrap();

        assert_eq!(buf.pending_bytes.load(Ordering::Acquire), 0);
        assert_eq!(global.pending_spans(), 0);
        let committed = written.lock().await;
        assert_eq!(committed.len(), 2);
        assert!(committed.iter().all(|s| s.session_id == "sess-correlated"));
    }

    #[tokio::test]
    async fn processor_expires_held_span_on_window_and_drop_releases_global_budgets() {
        use crate::ingest::correlation::{
            CorrelationConfig, GlobalCorrelationBudgets, TraceCorrelator,
        };
        use crate::models::Span;
        use std::collections::HashMap;

        fn mk_span(trace_id: &str, span_id: &str) -> Span {
            Span {
                session_id: String::new(),
                trace_id: trace_id.to_string(),
                span_id: span_id.to_string(),
                parent_span_id: None,
                app_id: "app".to_string(),
                organization_id: None,
                workspace_id: None,
                agent_id: None,
                agent_name: None,
                message_type: "op".to_string(),
                span_kind: None,
                timestamp: chrono::Utc::now(),
                end_timestamp: None,
                attributes: HashMap::new(),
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

        let written = StdArc::new(TokioMutex::new(Vec::<Span>::new()));
        let calls = StdArc::new(AtomicUsize::new(0));
        let write: WriteFn<Span> = {
            let written = written.clone();
            let calls = calls.clone();
            Arc::new(move |batches: Vec<Vec<Span>>| {
                let written = written.clone();
                let calls = calls.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let mut guard = written.lock().await;
                    for b in batches {
                        guard.extend(b);
                    }
                    Ok(())
                })
            })
        };

        let global = Arc::new(GlobalCorrelationBudgets::new(100, 100));
        let correlator = TraceCorrelator::new(
            CorrelationConfig {
                pending_window: Duration::from_millis(80),
                ..CorrelationConfig::default()
            },
            global.clone(),
        );
        let buf = CoalesceBuf::with_limits_and_processor(
            60,
            ABSOLUTE_MAX_PENDING_BYTES,
            ABSOLUTE_EAGER_PENDING_BYTES,
            write.clone(),
            Some(Box::new(correlator)),
        );
        buf.enqueue(vec![mk_span("tr-exp", "sp-1")], 64)
            .await
            .unwrap();
        wait_calls(&calls, 1).await;
        assert_eq!(buf.pending_bytes.load(Ordering::Acquire), 0);
        assert_eq!(global.pending_spans(), 0);
        assert_eq!(written.lock().await[0].session_id, "");

        let correlator2 = TraceCorrelator::new(
            CorrelationConfig {
                pending_window: Duration::from_secs(30),
                ..CorrelationConfig::default()
            },
            global.clone(),
        );
        let buf2 = CoalesceBuf::with_limits_and_processor(
            60,
            ABSOLUTE_MAX_PENDING_BYTES,
            ABSOLUTE_EAGER_PENDING_BYTES,
            write,
            Some(Box::new(correlator2)),
        );
        buf2.enqueue(vec![mk_span("tr-drop", "sp-2")], 32)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while global.pending_spans() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker ingested held span");
        drop(buf2);
        tokio::time::timeout(Duration::from_secs(2), async {
            while global.pending_spans() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("worker drop must release global correlation budgets");
    }

    fn recording_blocked_writer(
        calls: StdArc<AtomicUsize>,
        batches: StdArc<TokioMutex<Vec<Vec<u32>>>>,
        inflight: StdArc<AtomicUsize>,
        max_inflight: StdArc<AtomicUsize>,
        release: StdArc<Semaphore>,
    ) -> WriteFn<u32> {
        Arc::new(move |groups| {
            let calls = calls.clone();
            let batches = batches.clone();
            let inflight = inflight.clone();
            let max_inflight = max_inflight.clone();
            let release = release.clone();
            Box::pin(async move {
                let cur = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                max_inflight.fetch_max(cur, Ordering::SeqCst);
                let mut flat = Vec::new();
                for group in groups {
                    flat.extend(group);
                }
                batches.lock().await.push(flat);
                calls.fetch_add(1, Ordering::SeqCst);
                let _permit = release.acquire().await.unwrap();
                inflight.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            })
        })
    }

    #[tokio::test]
    async fn concurrent_flush_keeps_the_single_thread_batch_cut() {
        // eager 400, max 1000. A single-threaded flush writes the first 400,
        // then one file for the 800 bytes that arrive while that write runs.
        // Overlap must not cut those 800 bytes at the eager threshold.
        let eager = 400usize;
        let max_pending = 1000usize;
        for concurrency in [1usize, 2] {
            let calls = StdArc::new(AtomicUsize::new(0));
            let batches = StdArc::new(TokioMutex::new(Vec::new()));
            let inflight = StdArc::new(AtomicUsize::new(0));
            let max_inflight = StdArc::new(AtomicUsize::new(0));
            let release = StdArc::new(Semaphore::new(0));
            let buf = CoalesceBuf::with_limits_processor_and_concurrency(
                60,
                max_pending,
                eager,
                recording_blocked_writer(
                    calls.clone(),
                    batches.clone(),
                    inflight.clone(),
                    max_inflight.clone(),
                    release.clone(),
                ),
                None,
                concurrency,
            );

            buf.enqueue(vec![1], eager).await.unwrap();
            wait_calls(&calls, 1).await;
            buf.enqueue(vec![2], eager).await.unwrap();
            buf.enqueue(vec![3], eager).await.unwrap();
            tokio::time::sleep(Duration::from_millis(40)).await;
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1,
                "concurrency {concurrency} cut a second file before the soft max"
            );

            release.add_permits(2);
            wait_calls(&calls, 2).await;
            let flushed = batches.lock().await.clone();
            assert_eq!(
                flushed,
                vec![vec![1], vec![2, 3]],
                "concurrency {concurrency} split the backlog into more files than a blocking flush"
            );
            assert!(max_inflight.load(Ordering::SeqCst) <= concurrency);
        }
    }

    #[tokio::test]
    async fn concurrent_flushes_overlap_only_full_batches_and_force_flush_drains_all() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let batches = StdArc::new(TokioMutex::new(Vec::new()));
        let inflight = StdArc::new(AtomicUsize::new(0));
        let max_inflight = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(
            60,
            1000,
            400,
            recording_blocked_writer(
                calls.clone(),
                batches.clone(),
                inflight.clone(),
                max_inflight.clone(),
                release.clone(),
            ),
            None,
            2,
        );

        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&calls, 1).await;
        // Soft max is the single-thread backlog size, so this second file is
        // the same size a blocking flush would write next — and it may overlap.
        buf.enqueue(vec![2], 1000).await.unwrap();
        wait_calls(&calls, 2).await;
        assert_eq!(max_inflight.load(Ordering::SeqCst), 2);

        buf.enqueue(vec![3], 1000).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            2,
            "third flush must wait for a slot"
        );

        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            !flush.is_finished(),
            "force_flush must wait for in-flight flushes"
        );

        release.add_permits(3);
        flush.await.unwrap().unwrap();
        assert_eq!(inflight.load(Ordering::SeqCst), 0);
        let flushed = batches.lock().await.clone();
        assert_eq!(flushed, vec![vec![1], vec![2], vec![3]]);
    }

    #[tokio::test]
    async fn in_flight_flush_does_not_expire_the_coalesce_interval_early() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let batches = StdArc::new(TokioMutex::new(Vec::new()));
        let inflight = StdArc::new(AtomicUsize::new(0));
        let max_inflight = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(
            1,
            10_000,
            10_000,
            recording_blocked_writer(
                calls.clone(),
                batches.clone(),
                inflight,
                max_inflight,
                release.clone(),
            ),
            None,
            2,
        );

        buf.enqueue(vec![1], 10).await.unwrap();
        wait_calls(&calls, 1).await;
        buf.enqueue(vec![2], 10).await.unwrap();
        // Past another full interval while the first file is still uploading.
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "interval must not cut a second file while a flush is in flight"
        );

        release.add_permits(1);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "coalesce window must restart when the in-flight flush returns"
        );

        release.add_permits(1);
        wait_calls(&calls, 2).await;
        let flushed = batches.lock().await.clone();
        assert_eq!(flushed, vec![vec![1], vec![2]]);
    }

    #[tokio::test]
    async fn force_flush_reports_a_write_error_reaped_before_the_ack() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let write: WriteFn<u32> = {
            let calls = calls.clone();
            Arc::new(move |_batches| {
                let calls = calls.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(anyhow!("upload failed"))
                })
            })
        };
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(60, 1000, 100, write, None, 2);
        buf.enqueue(vec![1], 100).await.unwrap();
        wait_calls(&calls, 1).await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        let err = buf.force_flush().await;
        assert!(
            err.is_err(),
            "force_flush must surface an upload that already failed, got {err:?}"
        );
    }

    #[tokio::test]
    async fn force_flush_reports_a_write_error_observed_while_waiting_for_a_slot() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let write: WriteFn<u32> = {
            let calls = calls.clone();
            let release = release.clone();
            Arc::new(move |_batches| {
                let calls = calls.clone();
                let release = release.clone();
                Box::pin(async move {
                    let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                    // Forget the permit so a finished upload cannot hand it to the next one.
                    release.acquire().await.unwrap().forget();
                    if n == 1 {
                        Err(anyhow!("upload failed"))
                    } else {
                        Ok(())
                    }
                })
            })
        };
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(60, 1000, 400, write, None, 2);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&calls, 1).await;
        buf.enqueue(vec![2], 1000).await.unwrap();
        wait_calls(&calls, 2).await;
        buf.enqueue(vec![3], 1000).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 2);

        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        tokio::time::sleep(Duration::from_millis(40)).await;
        release.add_permits(1);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            !flush.is_finished(),
            "force_flush must still wait for the upload that has not finished"
        );
        release.add_permits(2);
        let err = flush.await.unwrap();
        assert!(
            err.is_err(),
            "waiting for a flush slot must not drop a failed upload, got {err:?}"
        );
    }

    struct FlushGate {
        calls: StdArc<AtomicUsize>,
        batches: StdArc<TokioMutex<Vec<Vec<u32>>>>,
        inflight: StdArc<AtomicUsize>,
        max_inflight: StdArc<AtomicUsize>,
        release: StdArc<Semaphore>,
    }

    impl FlushGate {
        fn open() -> Self {
            Self {
                calls: StdArc::new(AtomicUsize::new(0)),
                batches: StdArc::new(TokioMutex::new(Vec::new())),
                inflight: StdArc::new(AtomicUsize::new(0)),
                max_inflight: StdArc::new(AtomicUsize::new(0)),
                release: StdArc::new(Semaphore::new(0)),
            }
        }

        fn writer(&self) -> WriteFn<u32> {
            recording_blocked_writer(
                self.calls.clone(),
                self.batches.clone(),
                self.inflight.clone(),
                self.max_inflight.clone(),
                self.release.clone(),
            )
        }

        fn buf(
            &self,
            interval: u64,
            max_pending: usize,
            eager: usize,
            concurrency: usize,
        ) -> Arc<CoalesceBuf<u32>> {
            CoalesceBuf::with_limits_processor_and_concurrency(
                interval,
                max_pending,
                eager,
                self.writer(),
                None,
                concurrency,
            )
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }

        async fn batches(&self) -> Vec<Vec<u32>> {
            self.batches.lock().await.clone()
        }
    }

    struct HoldExceptFirst {
        held: Vec<WeightedItem<u32>>,
        bytes: usize,
    }

    impl BatchProcessor<u32> for HoldExceptFirst {
        fn ingest(
            &mut self,
            _now: Instant,
            items: Vec<WeightedItem<u32>>,
            ready: &mut Vec<WeightedItem<u32>>,
        ) {
            for item in items {
                if item.item == 1 {
                    ready.push(item);
                } else {
                    self.bytes = self.bytes.saturating_add(item.bytes);
                    self.held.push(item);
                }
            }
        }

        fn drain_expired(&mut self, _now: Instant, _ready: &mut Vec<WeightedItem<u32>>) {}

        fn drain_all(&mut self, ready: &mut Vec<WeightedItem<u32>>) {
            self.bytes = 0;
            ready.append(&mut self.held);
        }

        fn next_expiry(&mut self) -> Option<Instant> {
            None
        }

        fn held_bytes(&self) -> usize {
            self.bytes
        }
    }

    #[tokio::test]
    async fn idle_below_eager_writes_nothing_until_explicit_flush() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![1], 100).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 0);
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        wait_calls(&gate.calls, 1).await;
        gate.release.add_permits(1);
        flush.await.unwrap().unwrap();
        assert_eq!(gate.batches().await, vec![vec![1]]);
    }

    #[tokio::test]
    async fn idle_eager_flush_keeps_the_whole_ready_buffer() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![7], 1500).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        assert_eq!(gate.batches().await, vec![vec![7]]);
        gate.release.add_permits(1);
    }

    #[tokio::test]
    async fn inflight_below_max_does_not_start_another_file() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 300).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 1);
        assert_eq!(gate.batches().await, vec![vec![1]]);
        gate.release.add_permits(1);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 1, "below eager after the write must wait");
        buf.force_flush().await.unwrap();
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
        gate.release.add_permits(1);
    }

    #[tokio::test]
    async fn saturated_slot_merges_the_queued_backlog_into_one_file() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 1000).await.unwrap();
        wait_calls(&gate.calls, 2).await;
        buf.enqueue(vec![3], 400).await.unwrap();
        buf.enqueue(vec![4], 600).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 2);
        gate.release.add_permits(1);
        wait_calls(&gate.calls, 3).await;
        assert_eq!(gate.batches().await, vec![vec![1], vec![2], vec![3, 4]]);
        gate.release.add_permits(2);
    }

    #[tokio::test]
    async fn eager_equal_to_max_overlaps_a_full_batch() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 500, 500, 2);
        buf.enqueue(vec![1], 500).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 500).await.unwrap();
        wait_calls(&gate.calls, 2).await;
        assert_eq!(gate.max_inflight.load(Ordering::SeqCst), 2);
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
        gate.release.add_permits(2);
    }

    #[tokio::test]
    async fn concurrency_one_holds_the_max_backlog_until_the_write_returns() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 1);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 1000).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 1);
        assert_eq!(gate.max_inflight.load(Ordering::SeqCst), 1);
        gate.release.add_permits(1);
        wait_calls(&gate.calls, 2).await;
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
        gate.release.add_permits(1);
    }

    #[tokio::test]
    async fn third_slot_waits_when_concurrency_is_three() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 100, 100, 3);
        buf.enqueue(vec![1], 100).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 100).await.unwrap();
        wait_calls(&gate.calls, 2).await;
        buf.enqueue(vec![3], 100).await.unwrap();
        wait_calls(&gate.calls, 3).await;
        buf.enqueue(vec![4], 100).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 3);
        assert_eq!(gate.max_inflight.load(Ordering::SeqCst), 3);
        gate.release.add_permits(1);
        wait_calls(&gate.calls, 4).await;
        assert_eq!(
            gate.batches().await,
            vec![vec![1], vec![2], vec![3], vec![4]]
        );
        gate.release.add_permits(3);
    }

    #[tokio::test]
    async fn interval_zero_coalesces_while_a_flush_is_in_flight() {
        let gate = FlushGate::open();
        let buf = gate.buf(0, 1000, 400, 2);
        buf.enqueue(vec![1], 50).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 50).await.unwrap();
        buf.enqueue(vec![3], 50).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 1);
        gate.release.add_permits(1);
        wait_calls(&gate.calls, 2).await;
        assert_eq!(gate.batches().await, vec![vec![1], vec![2, 3]]);
        gate.release.add_permits(1);
    }

    #[tokio::test]
    async fn explicit_flush_with_no_new_rows_waits_for_inflight_uploads() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 1000).await.unwrap();
        wait_calls(&gate.calls, 2).await;
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!flush.is_finished());
        gate.release.add_permits(2);
        flush.await.unwrap().unwrap();
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
    }

    #[tokio::test]
    async fn explicit_flush_cuts_a_partial_batch_and_waits_for_the_upload() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 50).await.unwrap();
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 2, "explicit flush cuts the partial batch now");
        assert!(!flush.is_finished());
        gate.release.add_permits(2);
        flush.await.unwrap().unwrap();
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
    }

    #[tokio::test]
    async fn second_explicit_flush_does_not_repeat_a_reported_upload_error() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let write: WriteFn<u32> = {
            let calls = calls.clone();
            Arc::new(move |_| {
                let calls = calls.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Err(anyhow!("upload failed"))
                })
            })
        };
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(60, 1000, 100, write, None, 2);
        buf.enqueue(vec![1], 100).await.unwrap();
        wait_calls(&calls, 1).await;
        assert!(buf.force_flush().await.is_err());
        buf.force_flush()
            .await
            .expect("the failed upload was already reported");
    }

    #[tokio::test]
    async fn drop_discards_rows_still_buffered_behind_an_inflight_upload() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 100).await.unwrap();
        drop(buf);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 1);
        assert_eq!(gate.batches().await, vec![vec![1]]);
        gate.release.add_permits(1);
    }

    #[tokio::test]
    async fn held_rows_do_not_open_an_overlapping_flush() {
        let gate = FlushGate::open();
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(
            60,
            1000,
            400,
            gate.writer(),
            Some(Box::new(HoldExceptFirst {
                held: Vec::new(),
                bytes: 0,
            })),
            2,
        );
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 800).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 1);
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!flush.is_finished());
        gate.release.add_permits(2);
        flush.await.unwrap().unwrap();
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
    }

    #[tokio::test]
    async fn flush_ready_leaves_held_rows_and_waits_for_the_inflight_upload() {
        let gate = FlushGate::open();
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(
            60,
            1000,
            400,
            gate.writer(),
            Some(Box::new(HoldExceptFirst {
                held: Vec::new(),
                bytes: 0,
            })),
            2,
        );
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 800).await.unwrap();
        let ready = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.flush_ready().await })
        };
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 1);
        assert!(!ready.is_finished());
        gate.release.add_permits(1);
        ready.await.unwrap().unwrap();
        assert_eq!(gate.batches().await, vec![vec![1]]);
        assert_eq!(buf.pending_bytes.load(Ordering::Acquire), 800);
        buf.force_flush().await.unwrap();
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
        gate.release.add_permits(1);
    }

    #[tokio::test]
    async fn remainder_after_a_full_overlap_waits_until_explicit_flush() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 1000).await.unwrap();
        wait_calls(&gate.calls, 2).await;
        gate.release.add_permits(1);
        buf.enqueue(vec![3], 100).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 2);
        gate.release.add_permits(1);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(
            gate.calls(),
            2,
            "a short remainder must not open another file"
        );
        buf.force_flush().await.unwrap();
        assert_eq!(gate.batches().await, vec![vec![1], vec![2], vec![3]]);
        gate.release.add_permits(1);
    }

    #[tokio::test]
    async fn flush_ready_cuts_below_eager_without_waiting_for_the_interval() {
        let gate = FlushGate::open();
        let buf = gate.buf(60, 1000, 400, 2);
        buf.enqueue(vec![1], 100).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 0);
        let ready = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.flush_ready().await })
        };
        wait_calls(&gate.calls, 1).await;
        gate.release.add_permits(1);
        ready.await.unwrap().unwrap();
        assert_eq!(gate.batches().await, vec![vec![1]]);
    }

    #[tokio::test]
    async fn explicit_flush_reports_the_first_of_two_failed_uploads_once() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let write: WriteFn<u32> = {
            let calls = calls.clone();
            let release = release.clone();
            Arc::new(move |_| {
                let calls = calls.clone();
                let release = release.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    let _permit = release.acquire().await.unwrap();
                    Err(anyhow!("upload failed"))
                })
            })
        };
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(60, 1000, 400, write, None, 2);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&calls, 1).await;
        buf.enqueue(vec![2], 1000).await.unwrap();
        wait_calls(&calls, 2).await;
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!flush.is_finished());
        release.add_permits(2);
        assert!(flush.await.unwrap().is_err());
        buf.force_flush()
            .await
            .expect("both failed uploads were already reported");
    }

    struct HoldUntil {
        held: Vec<WeightedItem<u32>>,
        bytes: usize,
        expire_at: Option<Instant>,
        expire_after: Duration,
    }

    impl BatchProcessor<u32> for HoldUntil {
        fn ingest(
            &mut self,
            now: Instant,
            items: Vec<WeightedItem<u32>>,
            ready: &mut Vec<WeightedItem<u32>>,
        ) {
            for item in items {
                if item.item == 1 {
                    ready.push(item);
                } else {
                    self.bytes = self.bytes.saturating_add(item.bytes);
                    self.held.push(item);
                    if self.expire_at.is_none() {
                        self.expire_at = Some(now + self.expire_after);
                    }
                }
            }
        }

        fn drain_expired(&mut self, now: Instant, ready: &mut Vec<WeightedItem<u32>>) {
            if self.expire_at.is_some_and(|at| now >= at) {
                self.bytes = 0;
                self.expire_at = None;
                ready.append(&mut self.held);
            }
        }

        fn drain_all(&mut self, ready: &mut Vec<WeightedItem<u32>>) {
            self.bytes = 0;
            self.expire_at = None;
            ready.append(&mut self.held);
        }

        fn next_expiry(&mut self) -> Option<Instant> {
            self.expire_at
        }

        fn held_bytes(&self) -> usize {
            self.bytes
        }
    }

    #[tokio::test]
    async fn expired_hold_during_an_upload_flushes_when_that_upload_returns() {
        let gate = FlushGate::open();
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(
            60,
            1000,
            400,
            gate.writer(),
            Some(Box::new(HoldUntil {
                held: Vec::new(),
                bytes: 0,
                expire_at: None,
                expire_after: Duration::from_millis(30),
            })),
            2,
        );
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 100).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            gate.calls(),
            1,
            "an expired hold below the soft max must not open a second file"
        );
        gate.release.add_permits(1);
        wait_calls(&gate.calls, 2).await;
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
        gate.release.add_permits(1);
    }

    #[tokio::test]
    async fn rows_after_an_expired_hold_flush_wait_for_a_new_window() {
        let gate = FlushGate::open();
        let buf = hold_until(&gate, 60, 1000, 400);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 100).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        gate.release.add_permits(1);
        wait_calls(&gate.calls, 2).await;
        buf.enqueue(vec![1], 100).await.unwrap();
        gate.release.add_permits(1);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(
            gate.calls(),
            2,
            "the next short batch must not flush with the expired hold"
        );
        gate.release.add_permits(1);
        buf.force_flush().await.unwrap();
        assert_eq!(gate.batches().await, vec![vec![1], vec![2], vec![1]]);
    }

    #[tokio::test]
    async fn expired_hold_at_soft_max_overlaps_the_upload() {
        let gate = FlushGate::open();
        let buf = hold_until(&gate, 60, 1000, 400);
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        buf.enqueue(vec![2], 1000).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        wait_calls(&gate.calls, 2).await;
        assert_eq!(gate.max_inflight.load(Ordering::SeqCst), 2);
        assert_eq!(gate.batches().await, vec![vec![1], vec![2]]);
        gate.release.add_permits(2);
    }

    #[tokio::test]
    async fn explicit_flush_reports_an_upload_error_reaped_before_an_expired_hold() {
        let calls = StdArc::new(AtomicUsize::new(0));
        let release = StdArc::new(Semaphore::new(0));
        let write: WriteFn<u32> = {
            let calls = calls.clone();
            let release = release.clone();
            Arc::new(move |_| {
                let calls = calls.clone();
                let release = release.clone();
                Box::pin(async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                    release.acquire().await.unwrap().forget();
                    Err(anyhow!("upload failed"))
                })
            })
        };
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(
            60,
            1000,
            400,
            write,
            Some(Box::new(HoldUntil {
                held: Vec::new(),
                bytes: 0,
                expire_at: None,
                expire_after: Duration::from_millis(30),
            })),
            2,
        );
        buf.enqueue(vec![1], 400).await.unwrap();
        wait_calls(&calls, 1).await;
        buf.enqueue(vec![2], 100).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        release.add_permits(1);
        wait_calls(&calls, 2).await;
        let flush = {
            let buf = buf.clone();
            tokio::spawn(async move { buf.force_flush().await })
        };
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!flush.is_finished());
        release.add_permits(1);
        assert!(flush.await.unwrap().is_err());
        buf.force_flush()
            .await
            .expect("the failed upload was already reported");
    }

    #[tokio::test]
    async fn held_bytes_count_toward_eager_and_only_ready_rows_flush() {
        let gate = FlushGate::open();
        let buf = CoalesceBuf::with_limits_processor_and_concurrency(
            60,
            1000,
            400,
            gate.writer(),
            Some(Box::new(HoldExceptFirst {
                held: Vec::new(),
                bytes: 0,
            })),
            2,
        );
        buf.enqueue(vec![2], 300).await.unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(gate.calls(), 0);
        buf.enqueue(vec![1], 150).await.unwrap();
        wait_calls(&gate.calls, 1).await;
        assert_eq!(gate.batches().await, vec![vec![1]]);
        assert_eq!(buf.pending_bytes.load(Ordering::Acquire), 300);
        gate.release.add_permits(1);
    }

    fn hold_until(
        gate: &FlushGate,
        interval: u64,
        max_pending: usize,
        eager: usize,
    ) -> Arc<CoalesceBuf<u32>> {
        CoalesceBuf::with_limits_processor_and_concurrency(
            interval,
            max_pending,
            eager,
            gate.writer(),
            Some(Box::new(HoldUntil {
                held: Vec::new(),
                bytes: 0,
                expire_at: None,
                expire_after: Duration::from_millis(30),
            })),
            2,
        )
    }
}
