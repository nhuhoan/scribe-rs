//! Buffer stores without replay, and one store instance behind several routes.
use crate::{
    config::RetryConfig,
    store::{Entry, Store},
};
use anyhow::Result;
use async_trait::async_trait;
use std::{
    collections::HashMap,
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

/// Original `replay_buffer=no`: while the primary is down, records go to the secondary.
pub struct FailoverStore {
    primary: Arc<dyn Store>,
    secondary: Arc<dyn Store>,
    retry: RetryConfig,
    /// When to try the primary again, and the adaptive interval.
    next: Mutex<(Instant, u64)>,
    retries: std::sync::atomic::AtomicU64,
}
impl FailoverStore {
    pub fn new(primary: Arc<dyn Store>, secondary: Arc<dyn Store>, retry: RetryConfig) -> Self {
        Self {
            primary,
            secondary,
            retry,
            next: Mutex::new((Instant::now(), 0)),
            retries: Default::default(),
        }
    }
}
#[async_trait]
impl Store for FailoverStore {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut next = self.next.lock().await;
        let mut accepted = 0;
        if Instant::now() >= next.0 {
            accepted = match self.primary.append(entries).await {
                Ok(n) => n.min(entries.len()),
                Err(e) => {
                    tracing::warn!(error = %format!("{e:#}"), "primary failed; using secondary");
                    0
                }
            };
            let success = accepted == entries.len();
            let delay = self.retry.next_delay(&mut next.1, success);
            next.0 = Instant::now() + Duration::from_secs(delay);
            if success {
                return Ok(accepted);
            }
            self.retries
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        match self.secondary.append(&entries[accepted..]).await {
            Ok(n) => Ok(accepted + n),
            Err(e) if accepted == 0 => Err(e),
            Err(_) => Ok(accepted),
        }
    }
    async fn maintenance(&self) -> Result<()> {
        let primary = self.primary.maintenance().await;
        self.secondary.maintenance().await?;
        primary
    }
    fn pending(&self) -> u64 {
        self.primary.pending() + self.secondary.pending()
    }
    fn pending_bytes(&self) -> u64 {
        self.primary.pending_bytes() + self.secondary.pending_bytes()
    }
    fn alert(&self) -> bool {
        self.primary.alert() || self.secondary.alert()
    }
    fn counters(&self) -> HashMap<String, u64> {
        let mut c = self.primary.counters();
        for (key, n) in self.secondary.counters() {
            *c.entry(key).or_default() += n;
        }
        *c.entry("retries".into()).or_default() +=
            self.retries.load(std::sync::atomic::Ordering::Relaxed);
        c
    }
    async fn drain(&self) -> Vec<Entry> {
        let mut left = self.primary.drain().await;
        left.extend(self.secondary.drain().await);
        left
    }
}

/// Original `new_thread_per_category=no`: routes share a store, reported once by `lead`.
pub struct SharedStore {
    pub inner: Arc<dyn Store>,
    pub lead: bool,
    pub label: String,
}
#[async_trait]
impl Store for SharedStore {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        self.inner.append(entries).await
    }
    async fn maintenance(&self) -> Result<()> {
        if self.lead {
            self.inner.maintenance().await?;
        }
        Ok(())
    }
    fn pending(&self) -> u64 {
        if self.lead {
            self.inner.pending()
        } else {
            0
        }
    }
    fn pending_bytes(&self) -> u64 {
        if self.lead {
            self.inner.pending_bytes()
        } else {
            0
        }
    }
    fn alert(&self) -> bool {
        self.inner.alert()
    }
    fn counters(&self) -> HashMap<String, u64> {
        if self.lead {
            crate::compat_store::labelled(&self.label, self.inner.counters()).collect()
        } else {
            HashMap::new()
        }
    }
    fn written(&self) -> Option<u64> {
        if self.lead {
            self.inner.written()
        } else {
            Some(0)
        }
    }
    fn overloaded(&self, limit: u64) -> Option<String> {
        let inner = self.inner.overloaded(limit)?;
        Some(if inner.is_empty() {
            self.label.clone()
        } else {
            inner
        })
    }
    async fn drain(&self) -> Vec<Entry> {
        self.inner.drain().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::StoreConfig, store::build_store};
    #[derive(Default)]
    struct Target {
        down: std::sync::atomic::AtomicBool,
        seen: parking_lot::Mutex<usize>,
    }
    #[async_trait]
    impl Store for Target {
        async fn append(&self, entries: &[Entry]) -> Result<usize> {
            if self.down.load(std::sync::atomic::Ordering::SeqCst) {
                anyhow::bail!("down");
            }
            *self.seen.lock() += entries.len();
            Ok(entries.len())
        }
    }
    fn e() -> Entry {
        Entry {
            category: "x".into(),
            message: "m".into(),
            message_bytes: Vec::new(),
            metadata: Default::default(),
            timestamp_ms: 0,
        }
    }
    #[tokio::test]
    async fn secondary_receives_records_until_the_retry_interval_ends() -> Result<()> {
        let (primary, secondary) = (Arc::new(Target::default()), Arc::new(Target::default()));
        primary
            .down
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let retry = RetryConfig {
            interval_secs: 600,
            ..Default::default()
        };
        let store = FailoverStore::new(primary.clone(), secondary.clone(), retry);
        store.append(&[e()]).await?;
        primary
            .down
            .store(false, std::sync::atomic::Ordering::SeqCst);
        store.append(&[e()]).await?;
        assert_eq!((*primary.seen.lock(), *secondary.seen.lock()), (0, 2));
        store.next.lock().await.0 = Instant::now();
        store.append(&[e()]).await?;
        assert_eq!((*primary.seen.lock(), *secondary.seen.lock()), (1, 2));
        Ok(())
    }
    #[tokio::test]
    async fn stores_with_one_identity_share_the_instance() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let file = StoreConfig::LegacyFile {
            options: crate::legacy_file::LegacyFileConfig {
                path: dir.path().into(),
                ..Default::default()
            },
        };
        let shared = StoreConfig::Shared {
            id: dir.path().display().to_string(),
            label: "x".into(),
            store: Box::new(file.clone()),
        };
        let a = build_store(&shared).await?;
        let b = build_store(&shared).await?;
        let c = build_store(&file).await?; // Same file from another <store>.
        for store in [&a, &b, &c] {
            assert_eq!(store.append(&[e()]).await?, 1);
        }
        assert_eq!(std::fs::read(dir.path().join("scribe_00000"))?, b"mmm");
        assert_eq!((a.written(), b.written()), (None, Some(0)));
        drop((a, b, c));
        build_store(&shared).await?;
        Ok(())
    }
}
