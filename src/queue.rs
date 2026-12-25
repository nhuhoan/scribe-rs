//! In-memory batching with the original Scribe `StoreQueue` semantics.
//!
//! Records are acknowledged once queued. A worker hands the queue to the store when it holds
//! `target_write_size` bytes or `max_write_interval` has passed, whichever comes first. A
//! rejected batch is kept and retried before newer records. A process crash loses whatever is
//! still queued; a graceful stop or reload drains it.
use crate::store::{deliver, Entry, Store};
use anyhow::Result;
use async_trait::async_trait;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Weak,
    },
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};

#[derive(Default)]
struct Queue {
    entries: Vec<Entry>,
    bytes: u64,
    failed: Vec<Entry>,
}
struct Shared {
    queue: parking_lot::Mutex<Queue>,
    work: Notify,
    /// Held while a batch is being written, so drain() observes complete state.
    writing: tokio::sync::Mutex<()>,
    options: Options,
    closed: AtomicBool,
    failed: AtomicU64,
    failed_bytes: AtomicU64,
    delivered: AtomicU64,
    requeued: AtomicU64,
    lost: AtomicU64,
    /// The last delivery failed, even if its records were discarded.
    failing: AtomicBool,
    /// Size of the batch taken last, so that pressure is visible right after a write too.
    last_bytes: AtomicU64,
}
#[derive(Clone, Copy)]
pub struct Options {
    pub target: u64,
    pub interval: Duration,
    /// Skip replaying an older backlog while the queue holds at least this many bytes.
    pub pause_replay_bytes: Option<u64>,
    /// Retry a failed batch; otherwise count its records as lost.
    pub must_succeed: bool,
    /// Do not report WARNING while deliveries fail.
    pub quiet: bool,
}
impl Shared {
    fn set_failed(&self, failed: Vec<Entry>) {
        let bytes: usize = failed.iter().map(|e| e.payload().len()).sum();
        self.failed.store(failed.len() as u64, Ordering::Relaxed);
        self.failed_bytes.store(bytes as u64, Ordering::Relaxed);
        self.queue.lock().failed = failed;
    }
    /// Writes one batch and keeps the records not accepted. Caller holds `writing`.
    async fn write(&self, store: &Arc<dyn Store>, mut batch: Vec<Entry>) -> bool {
        if batch.is_empty() {
            return true;
        }
        let failed = deliver(store, &batch).await;
        let accepted = batch.len() - failed.len();
        self.delivered.fetch_add(accepted as u64, Ordering::Relaxed);
        self.failing.store(!failed.is_empty(), Ordering::Relaxed);
        if failed.is_empty() {
            return true;
        }
        let count = failed.len() as u64;
        if !self.options.must_succeed {
            tracing::warn!(lost = count, "records discarded (must_succeed=no)");
            self.lost.fetch_add(count, Ordering::Relaxed);
            metrics::counter!("scribe_entries_lost_total").increment(count);
            return true;
        }
        self.requeued.fetch_add(count, Ordering::Relaxed);
        let mut failed = failed.into_iter().peekable();
        let mut position = 0;
        batch.retain(|_| {
            let keep = failed.next_if_eq(&position).is_some();
            position += 1;
            keep
        });
        self.set_failed(batch);
        false
    }
    /// Writes the failed batch, then the queue. Caller holds `writing`.
    async fn write_all(&self, store: &Arc<dyn Store>) -> bool {
        let failed = std::mem::take(&mut self.queue.lock().failed);
        if !failed.is_empty() {
            if !self.write(store, failed).await {
                return false;
            }
            self.set_failed(Vec::new());
        }
        let batch = {
            let mut queue = self.queue.lock();
            self.last_bytes.store(queue.bytes, Ordering::Relaxed);
            queue.bytes = 0;
            std::mem::take(&mut queue.entries)
        };
        self.write(store, batch).await
    }
}
async fn worker(shared: Arc<Shared>, store: Weak<dyn Store>) {
    let mut last = Instant::now();
    let mut healthy = true;
    loop {
        // After a failure wait for the interval instead of hammering the destination.
        let full = || healthy && shared.queue.lock().bytes >= shared.options.target.max(1);
        if !full() {
            tokio::select! {
                _ = shared.work.notified() => {}
                _ = tokio::time::sleep_until(last + shared.options.interval) => {}
            }
        }
        if shared.closed.load(Ordering::Acquire) {
            return;
        }
        if !full() && last.elapsed() < shared.options.interval {
            continue;
        }
        last = Instant::now();
        let _writing = shared.writing.lock().await;
        {
            // Do not touch the store when idle: a reload may be releasing its file locks.
            let queue = shared.queue.lock();
            if queue.entries.is_empty() && queue.failed.is_empty() {
                shared.last_bytes.store(0, Ordering::Relaxed);
                continue;
            }
        }
        let Some(store) = store.upgrade() else {
            return;
        };
        healthy = shared.write_all(&store).await;
    }
}

pub struct QueuedStore {
    shared: Arc<Shared>,
    store: Arc<dyn Store>,
}
impl QueuedStore {
    pub fn new(store: Arc<dyn Store>, options: Options) -> Self {
        let shared = Arc::new(Shared {
            queue: Default::default(),
            work: Notify::new(),
            writing: Default::default(),
            options,
            closed: AtomicBool::new(false),
            failed: AtomicU64::new(0),
            failed_bytes: AtomicU64::new(0),
            delivered: AtomicU64::new(0),
            requeued: AtomicU64::new(0),
            lost: AtomicU64::new(0),
            failing: AtomicBool::new(false),
            last_bytes: AtomicU64::new(0),
        });
        tokio::spawn(worker(shared.clone(), Arc::downgrade(&store)));
        Self { shared, store }
    }
}
impl QueuedStore {
    fn queued_bytes(&self) -> u64 {
        self.shared.queue.lock().bytes
    }
}
impl Drop for QueuedStore {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::Release);
        self.shared.work.notify_one();
    }
}
#[async_trait]
impl Store for QueuedStore {
    fn counters(&self) -> HashMap<String, u64> {
        let mut c = self.store.counters();
        *c.entry("lost".into()).or_default() += self.shared.lost.load(Ordering::Relaxed);
        *c.entry("requeue".into()).or_default() += self.shared.requeued.load(Ordering::Relaxed);
        c
    }
    /// Only records whose delivery failed; a normally filling queue is not a backlog.
    fn pending(&self) -> u64 {
        self.shared.failed.load(Ordering::Relaxed) + self.store.pending()
    }
    fn pending_bytes(&self) -> u64 {
        self.shared.failed_bytes.load(Ordering::Relaxed) + self.store.pending_bytes()
    }
    fn alert(&self) -> bool {
        let failing = self.shared.failing.load(Ordering::Relaxed);
        (failing && !self.shared.options.quiet) || self.store.alert()
    }
    fn overloaded(&self, limit: u64) -> Option<String> {
        (self.queued_bytes() > limit).then(String::new)
    }
    fn written(&self) -> Option<u64> {
        self.store
            .written()
            .or_else(|| Some(self.shared.delivered.load(Ordering::Relaxed)))
    }
    async fn maintenance(&self) -> Result<()> {
        let last = self.shared.last_bytes.load(Ordering::Relaxed);
        let pause = self.shared.options.pause_replay_bytes;
        if pause.is_some_and(|limit| self.queued_bytes().max(last) >= limit) {
            return Ok(());
        }
        self.store.maintenance().await
    }
    async fn drain(&self) -> Vec<Entry> {
        let _writing = self.shared.writing.lock().await;
        self.shared.write_all(&self.store).await;
        let mut left = {
            let mut queue = self.shared.queue.lock();
            queue.bytes = 0;
            let mut left = std::mem::take(&mut queue.failed);
            left.append(&mut queue.entries);
            left
        };
        self.shared.set_failed(Vec::new());
        left.extend(self.store.drain().await);
        left
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        self.push(entries.to_vec());
        Ok(entries.len())
    }
    fn enqueue(&self, entries: Vec<Entry>) -> std::result::Result<(), Vec<Entry>> {
        self.push(entries);
        Ok(())
    }
}
impl QueuedStore {
    fn push(&self, mut entries: Vec<Entry>) {
        let added: usize = entries.iter().map(|e| e.payload().len()).sum();
        let full = {
            let mut queue = self.shared.queue.lock();
            queue.entries.append(&mut entries);
            queue.bytes += added as u64;
            queue.bytes >= self.shared.options.target
        };
        if full {
            self.shared.work.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Default)]
    struct Target {
        down: AtomicBool,
        calls: parking_lot::Mutex<Vec<Vec<String>>>,
    }
    impl Target {
        fn seen(&self) -> Vec<String> {
            self.calls.lock().concat()
        }
    }
    #[async_trait]
    impl Store for Target {
        async fn append(&self, entries: &[Entry]) -> Result<usize> {
            if self.down.load(Ordering::SeqCst) {
                anyhow::bail!("down");
            }
            self.calls
                .lock()
                .push(entries.iter().map(|e| e.message.clone()).collect());
            Ok(entries.len())
        }
    }
    fn options(target: u64, interval: Duration) -> Options {
        Options {
            target,
            interval,
            pause_replay_bytes: None,
            must_succeed: true,
            quiet: false,
        }
    }
    #[tokio::test]
    async fn must_succeed_no_discards_and_counts_failed_batches() -> Result<()> {
        let target = Arc::new(Target::default());
        target.down.store(true, Ordering::SeqCst);
        let queue = QueuedStore::new(
            target.clone(),
            Options {
                must_succeed: false,
                ..options(1, LONG)
            },
        );
        queue.append(&[e("a"), e("b")]).await?;
        until(|| queue.counters()["lost"] == 2).await;
        assert_eq!((queue.pending(), queue.alert()), (0, true));
        target.down.store(false, Ordering::SeqCst);
        queue.append(&[e("c")]).await?;
        until(|| target.seen() == ["c"]).await;
        until(|| !queue.alert()).await;
        Ok(())
    }
    fn e(message: &str) -> Entry {
        Entry {
            category: "x".into(),
            message: message.into(),
            message_bytes: Vec::new(),
            metadata: Default::default(),
            timestamp_ms: 0,
        }
    }
    async fn until(condition: impl Fn() -> bool) {
        for _ in 0..500 {
            if condition() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("condition not reached");
    }
    const LONG: Duration = Duration::from_secs(600);

    #[tokio::test]
    async fn size_triggers_a_write_before_the_interval() -> Result<()> {
        let target = Arc::new(Target::default());
        let queue = QueuedStore::new(target.clone(), options(10, LONG));
        queue.append(&[e("1234")]).await?;
        queue.append(&[e("5678")]).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            target.calls.lock().is_empty(),
            "8 of 10 bytes: keep waiting"
        );
        assert_eq!((queue.queued_bytes(), queue.pending()), (8, 0));
        queue.append(&[e("90")]).await?;
        until(|| !target.calls.lock().is_empty()).await;
        assert_eq!(*target.calls.lock(), [["1234", "5678", "90"]]);
        assert_eq!(queue.queued_bytes(), 0);
        Ok(())
    }
    #[tokio::test]
    async fn interval_triggers_a_write_below_the_size() -> Result<()> {
        let target = Arc::new(Target::default());
        let queue = QueuedStore::new(target.clone(), options(1 << 20, Duration::from_millis(300)));
        queue.append(&[e("a")]).await?;
        queue.append(&[e("b")]).await?;
        assert!(target.calls.lock().is_empty());
        until(|| !target.calls.lock().is_empty()).await;
        assert_eq!(*target.calls.lock(), [["a", "b"]]);
        Ok(())
    }
    #[tokio::test]
    async fn failed_batches_are_retried_in_order() -> Result<()> {
        let target = Arc::new(Target::default());
        target.down.store(true, Ordering::SeqCst);
        let queue = QueuedStore::new(target.clone(), options(1, Duration::from_millis(50)));
        queue.append(&[e("a"), e("b")]).await?;
        until(|| queue.pending() == 2).await;
        queue.append(&[e("c")]).await?;
        target.down.store(false, Ordering::SeqCst);
        until(|| target.seen().len() == 3).await;
        assert_eq!(target.seen(), ["a", "b", "c"]);
        until(|| queue.pending() == 0).await;
        assert_eq!(queue.written(), Some(3));
        Ok(())
    }
    #[tokio::test]
    async fn drain_writes_the_queue_or_journals_what_the_store_rejects() -> Result<()> {
        use crate::store::BufferStore;
        let dir = tempfile::tempdir()?;
        let target = Arc::new(Target::default());
        let queue = Arc::new(QueuedStore::new(target.clone(), options(1 << 20, LONG)));
        let buffer = BufferStore::new(queue, 256, 100, dir.path().into()).await?;
        buffer.append(&[e("a")]).await?;
        assert!(buffer.drain().await.is_empty());
        assert_eq!((target.seen(), buffer.pending()), (vec!["a".into()], 0));
        target.down.store(true, Ordering::SeqCst);
        buffer.append(&[e("b"), e("c")]).await?;
        assert!(buffer.drain().await.is_empty());
        assert_eq!(buffer.pending(), 2, "undelivered records are now on disk");
        Ok(())
    }
}
