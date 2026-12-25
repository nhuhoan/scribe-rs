//! Opt-in lossy delivery: original `must_succeed=no` and `ignore_network_error=yes`.
//!
//! Records the wrapped store does not accept are counted as lost and acknowledged, so they
//! are never journaled or retried. A destination that fails slowly is skipped until a
//! background probe succeeds: best-effort traffic must not wait for repeated timeouts.
use crate::store::{Entry, Store};
use anyhow::Result;
use async_trait::async_trait;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

const WARN_EVERY: Duration = Duration::from_secs(10);

enum Circuit {
    Closed,
    Open(Instant),
    Probing,
}
struct Inner {
    store: Arc<dyn Store>,
    circuit: parking_lot::Mutex<Circuit>,
    retry: Duration,
    /// Failures at least this slow open the circuit; fast failures are cheap to repeat.
    slow: Duration,
    delivered: AtomicU64,
    lost: AtomicU64,
    /// The last delivery failed.
    failing: std::sync::atomic::AtomicBool,
    quiet: bool,
    warned: parking_lot::Mutex<Option<Instant>>,
}
impl Inner {
    /// Returns whether the destination answered without an error.
    async fn deliver(&self, entries: &[Entry]) -> bool {
        let (accepted, reason) = match self.store.append(entries).await {
            Ok(n) => (n.min(entries.len()), None),
            Err(e) => (0, Some(e)),
        };
        self.delivered.fetch_add(accepted as u64, Ordering::Relaxed);
        self.lose(entries.len() - accepted, reason.as_ref());
        self.failing
            .store(accepted < entries.len(), Ordering::Relaxed);
        reason.is_none()
    }
    fn lose(&self, count: usize, reason: Option<&anyhow::Error>) {
        if count == 0 {
            return;
        }
        let total = self.lost.fetch_add(count as u64, Ordering::Relaxed) + count as u64;
        metrics::counter!("scribe_entries_lost_total").increment(count as u64);
        let mut warned = self.warned.lock();
        if warned.is_none_or(|t| t.elapsed() >= WARN_EVERY) {
            *warned = Some(Instant::now());
            let reason = reason.map_or("not accepted or destination skipped".into(), |e| {
                format!("{e:#}")
            });
            tracing::warn!(count, total, %reason, "best-effort store lost records");
        }
    }
}
pub struct BestEffort(Arc<Inner>);
impl BestEffort {
    /// `quiet` keeps failures out of the fb303 status.
    pub fn new(store: Arc<dyn Store>, retry_secs: u64, quiet: bool) -> Self {
        Self::with_timing(
            store,
            quiet,
            Duration::from_secs(retry_secs),
            Duration::from_secs(1),
        )
    }
    fn with_timing(store: Arc<dyn Store>, quiet: bool, retry: Duration, slow: Duration) -> Self {
        Self(Arc::new(Inner {
            store,
            circuit: parking_lot::Mutex::new(Circuit::Closed),
            retry,
            slow,
            delivered: AtomicU64::new(0),
            lost: AtomicU64::new(0),
            failing: Default::default(),
            quiet,
            warned: parking_lot::Mutex::new(None),
        }))
    }
}
#[async_trait]
impl Store for BestEffort {
    fn counters(&self) -> HashMap<String, u64> {
        let mut c = self.0.store.counters();
        *c.entry("lost".into()).or_default() += self.0.lost.load(Ordering::Relaxed);
        c
    }
    fn pending(&self) -> u64 {
        self.0.store.pending()
    }
    fn pending_bytes(&self) -> u64 {
        self.0.store.pending_bytes()
    }
    fn alert(&self) -> bool {
        (self.0.failing.load(Ordering::Relaxed) && !self.0.quiet) || self.0.store.alert()
    }
    fn overloaded(&self, limit: u64) -> Option<String> {
        self.0.store.overloaded(limit)
    }
    fn written(&self) -> Option<u64> {
        self.0
            .store
            .written()
            .or_else(|| Some(self.0.delivered.load(Ordering::Relaxed)))
    }
    async fn drain(&self) -> Vec<Entry> {
        self.0.store.drain().await
    }
    async fn maintenance(&self) -> Result<()> {
        self.0.store.maintenance().await
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let (send, probe) = {
            let mut circuit = self.0.circuit.lock();
            match *circuit {
                Circuit::Closed => (true, false),
                Circuit::Open(until) if Instant::now() >= until => {
                    *circuit = Circuit::Probing;
                    (false, true)
                }
                _ => (false, false),
            }
        };
        if send {
            let started = Instant::now();
            if !self.0.deliver(entries).await && started.elapsed() >= self.0.slow {
                *self.0.circuit.lock() = Circuit::Open(Instant::now() + self.0.retry);
            }
        } else if probe {
            let inner = self.0.clone();
            let entries = entries.to_vec();
            tokio::spawn(async move {
                let healthy = inner.deliver(&entries).await;
                *inner.circuit.lock() = if healthy {
                    Circuit::Closed
                } else {
                    Circuit::Open(Instant::now() + inner.retry)
                };
            });
        } else {
            self.0.lose(entries.len(), None);
        }
        Ok(entries.len())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    #[derive(Default)]
    struct Target {
        up: AtomicBool,
        delay_ms: AtomicU64,
        calls: AtomicU64,
    }
    #[async_trait]
    impl Store for Target {
        async fn append(&self, entries: &[Entry]) -> Result<usize> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(self.delay_ms.load(Ordering::SeqCst))).await;
            if !self.up.load(Ordering::SeqCst) {
                anyhow::bail!("down");
            }
            Ok(entries.len())
        }
    }
    fn batch(n: usize) -> Vec<Entry> {
        (0..n)
            .map(|i| Entry {
                category: "x".into(),
                message: i.to_string(),
                message_bytes: Vec::new(),
                metadata: Default::default(),
                timestamp_ms: 0,
            })
            .collect()
    }
    #[tokio::test]
    async fn failures_are_acknowledged_counted_and_never_journaled() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let target = Arc::new(Target::default());
        let lossy = Arc::new(BestEffort::new(target.clone(), 5, false));
        let buffer = crate::store::BufferStore::new(lossy, 256, 100, dir.path().into()).await?;
        assert_eq!(buffer.append(&batch(3)).await?, 3);
        assert_eq!((buffer.pending(), buffer.flushed_count()), (0, 0));
        assert_eq!(buffer.counters()["lost"], 3);
        // A fast failure does not open the circuit, so recovery is immediate.
        target.up.store(true, Ordering::SeqCst);
        assert_eq!(buffer.append(&batch(2)).await?, 2);
        assert_eq!((buffer.flushed_count(), buffer.counters()["lost"]), (2, 3));
        Ok(())
    }
    #[tokio::test]
    async fn slow_failures_are_skipped_until_a_background_probe_succeeds() -> Result<()> {
        let target = Arc::new(Target::default());
        target.delay_ms.store(60, Ordering::SeqCst);
        let ms = Duration::from_millis;
        let store = BestEffort::with_timing(target.clone(), false, ms(100), ms(50));
        assert_eq!(store.append(&batch(1)).await?, 1);
        assert_eq!(store.append(&batch(1)).await?, 1);
        assert_eq!(target.calls.load(Ordering::SeqCst), 1, "circuit is open");
        target.up.store(true, Ordering::SeqCst);
        tokio::time::sleep(ms(120)).await;
        store.append(&batch(1)).await?; // Starts the probe without waiting for it.
        assert_eq!(store.0.delivered.load(Ordering::SeqCst), 0);
        for _ in 0..100 {
            if store.0.delivered.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(ms(20)).await;
        }
        store.append(&batch(1)).await?;
        assert_eq!(store.counters()["lost"], 2);
        assert_eq!(store.written(), Some(2));
        Ok(())
    }
}
