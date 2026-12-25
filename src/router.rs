use crate::config::{Config, Limits};
use crate::store::{build_store, BufferStore, Entry, Store};
use anyhow::{bail, Context, Result};
use chrono::Utc;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Instant;
use tokio::sync::Semaphore;

struct Routes {
    exact: HashMap<String, Arc<BufferStore>>,
    prefixes: Vec<(String, Arc<BufferStore>)>,
    default: Arc<BufferStore>,
    stores: Vec<Arc<BufferStore>>,
}

pub struct Router {
    routes: parking_lot::RwLock<Option<Routes>>,
    config: parking_lot::Mutex<Config>,
    gate: Arc<tokio::sync::RwLock<()>>,
    history_flushed: AtomicU64,
    control: parking_lot::Mutex<Option<(String, tokio::sync::watch::Sender<bool>)>>,
    pub options: parking_lot::Mutex<HashMap<String, String>>,
    pub started_unix: i64,
    pub limits: Limits,
    received: AtomicU64,
    rejected: AtomicU64,
    categories: parking_lot::Mutex<HashMap<String, u64>>,
    events: parking_lot::Mutex<HashMap<String, u64>>,
    started: Instant,
    in_flight: Arc<Semaphore>,
    rate: parking_lot::Mutex<(std::time::Instant, u64)>,
}
impl Router {
    pub async fn new(cfg: &Config) -> Result<Self> {
        cfg.validate()?;
        let default = Arc::new(
            BufferStore::new(
                build_store(&cfg.default_store).await?,
                cfg.buffer.max_memory_entries,
                cfg.buffer.max_total_entries,
                cfg.buffer.spill_dir.clone(),
            )
            .await?
            .with_retry(cfg.buffer.retry.clone()),
        );
        let mut stores = vec![default.clone()];
        let mut exact = HashMap::new();
        let mut prefixes = Vec::new();
        let mut journal_dirs = std::collections::HashSet::new();
        for cat in &cfg.categories {
            // Stable, traversal-safe route key: reordering YAML does not redirect a journal.
            let key = format!("{:x}", Sha256::digest(cat.name.as_bytes()));
            let dir = cfg.buffer.spill_dir.join(format!(
                "route_{}_{key}",
                if cat.prefix { "prefix" } else { "exact" }
            ));
            journal_dirs.insert(dir.clone());
            let store = Arc::new(
                BufferStore::new(
                    build_store(&cat.store).await?,
                    cfg.buffer.max_memory_entries,
                    cfg.buffer.max_total_entries,
                    dir,
                )
                .await?
                .with_retry(cfg.buffer.retry.clone()),
            );
            stores.push(store.clone());
            if cat.prefix {
                prefixes.push((cat.name.clone(), store));
            } else {
                exact.insert(cat.name.clone(), store);
            }
        }
        let mut root = tokio::fs::read_dir(&cfg.buffer.spill_dir).await?;
        while let Some(child) = root.next_entry().await? {
            let path = child.path();
            if child.file_type().await?.is_dir()
                && child
                    .file_name()
                    .to_str()
                    .is_some_and(|s| s.starts_with("route_"))
                && !journal_dirs.contains(&path)
            {
                let mut files = tokio::fs::read_dir(&path).await?;
                while let Some(file) = files.next_entry().await? {
                    if file
                        .path()
                        .extension()
                        .is_some_and(|s| s == "json" || s == "log")
                    {
                        bail!("orphan route journal {}; restore its route or migrate its pending data", path.display());
                    }
                }
            }
        }
        if cfg.legacy {
            // The original uses the first match in the order of its map keys, such as "app*".
            prefixes.sort_by_key(|a| format!("{}*", a.0));
        } else {
            prefixes.sort_by_key(|a| std::cmp::Reverse(a.0.len()));
        }
        Ok(Self {
            routes: parking_lot::RwLock::new(Some(Routes {
                exact,
                prefixes,
                default,
                stores,
            })),
            config: parking_lot::Mutex::new(cfg.clone()),
            gate: Arc::new(tokio::sync::RwLock::new(())),
            history_flushed: AtomicU64::new(0),
            control: parking_lot::Mutex::new(None),
            options: parking_lot::Mutex::new(HashMap::new()),
            started_unix: chrono::Utc::now().timestamp(),
            limits: cfg.limits.clone(),
            received: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
            categories: parking_lot::Mutex::new(HashMap::new()),
            events: parking_lot::Mutex::new(HashMap::new()),
            started: Instant::now(),
            in_flight: Arc::new(Semaphore::new(cfg.limits.max_connections)),
            rate: parking_lot::Mutex::new((std::time::Instant::now(), 0)),
        })
    }
    fn resolve(&self, category: &str) -> Result<Arc<BufferStore>> {
        let routes = self.routes.read();
        let routes = routes
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("routing unavailable after failed reload"))?;
        if let Some(store) = routes.exact.get(category) {
            return Ok(store.clone());
        }
        for (prefix, store) in &routes.prefixes {
            if category.starts_with(prefix) {
                return Ok(store.clone());
            }
        }
        Ok(routes.default.clone())
    }
    fn stores(&self) -> Vec<Arc<BufferStore>> {
        self.routes
            .read()
            .as_ref()
            .map(|r| r.stores.clone())
            .unwrap_or_default()
    }
    pub fn thrift_admin(&self) -> crate::config::ThriftAdmin {
        self.config.lock().thrift_admin
    }
    pub fn set_control(&self, source: String, shutdown: tokio::sync::watch::Sender<bool>) {
        *self.control.lock() = Some((source, shutdown));
    }
    pub fn request_shutdown(&self) -> Result<()> {
        let control = self.control.lock();
        let (_, tx) = control
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("server control unavailable"))?;
        tx.send(true)?;
        Ok(())
    }
    pub async fn reinitialize(&self) -> Result<()> {
        let source = self
            .control
            .lock()
            .as_ref()
            .map(|(s, _)| s.clone())
            .ok_or_else(|| anyhow::anyhow!("configuration source unavailable"))?;
        let mut cfg = Config::load(&source)?;
        if cfg.default_port {
            // The port came from the command line.
            cfg.thrift_listen_addr = self.config.lock().thrift_listen_addr.clone();
        }
        for warning in &cfg.warnings {
            tracing::warn!("{warning}");
        }
        self.reload(cfg).await
    }
    pub fn event(&self, category: Option<&str>, name: &str, n: u64) {
        let mut events = self.events.lock();
        *events.entry(format!("scribe_overall:{name}")).or_default() += n;
        if let Some(category) = category {
            let key = format!("{category}:{name}");
            if events.len() < self.limits.max_tracked_categories.saturating_mul(16)
                || events.contains_key(&key)
            {
                *events.entry(key).or_default() += n;
            }
        }
    }
    /// Counters kept by the current stores, per category and overall.
    fn store_counters(&self) -> HashMap<String, u64> {
        let mut counters = HashMap::new();
        let routes = self.routes.read();
        let Some(routes) = routes.as_ref() else {
            return counters;
        };
        let prefixes = routes.prefixes.iter().map(|(name, store)| (name, store));
        let default = "default".to_string();
        for (route, store) in routes
            .exact
            .iter()
            .chain(prefixes)
            .chain([(&default, &routes.default)])
        {
            for (key, n) in store.counters() {
                let (category, name) = key.split_once('\0').unwrap_or((route, &key));
                *counters
                    .entry(format!("scribe_overall:{name}"))
                    .or_default() += n;
                // The original counts sent records only overall.
                if n > 0 && name != "sent" {
                    *counters.entry(format!("{category}:{name}")).or_default() += n;
                }
            }
        }
        counters
    }
    pub fn counters(&self) -> HashMap<String, i64> {
        let mut counters = HashMap::from([
            ("received good".into(), self.received() as i64),
            ("written".into(), self.flushed() as i64),
            ("buffered".into(), self.buffered() as i64),
            ("denied for queue size".into(), self.dropped() as i64),
        ]);
        for (cat, count) in self.category_counts() {
            counters.insert(format!("{cat}:received good"), count as i64);
        }
        for (key, value) in self.events.lock().iter() {
            counters.insert(key.clone(), *value as i64);
        }
        counters.insert(
            "scribe_overall:received good".into(),
            self.received() as i64,
        );
        for (key, n) in self.store_counters() {
            *counters.entry(key).or_default() += n as i64;
        }
        counters
    }
    pub async fn reload(&self, cfg: Config) -> Result<()> {
        cfg.validate()?;
        let previous = self.config.lock().clone();
        if cfg.listen_addr != previous.listen_addr
            || cfg.thrift_listen_addr != previous.thrift_listen_addr
            || cfg.metrics_addr != previous.metrics_addr
        {
            bail!("listener changes require restart");
        }
        if format!("{:?}", cfg.limits) != format!("{:?}", previous.limits)
            || format!("{:?}", cfg.tls) != format!("{:?}", previous.tls)
        {
            bail!("limits and TLS policy changes require restart");
        }
        let _gate = self.gate.write().await;
        // Flush tasks and admitted append tasks hold read guards. All have drained here.
        // Empty in-memory queues too; what cannot be delivered moves to the root journals.
        self.drain_queues().await;
        if self.buffered() > 0 {
            if cfg.buffer.spill_dir != previous.buffer.spill_dir {
                bail!("cannot relocate a live root journal during reload");
            }
            let routes = self.routes.read();
            let routes = routes.as_ref().context("routing unavailable")?;
            if routes.default.pending() > 0
                && spool_paths(&cfg.default_store) != spool_paths(&previous.default_store)
            {
                bail!("reload would abandon the default store's secondary files");
            }
            for old in &previous.categories {
                let store = if old.prefix {
                    routes
                        .prefixes
                        .iter()
                        .find(|(name, _)| name == &old.name)
                        .map(|(_, store)| store)
                } else {
                    routes.exact.get(&old.name)
                };
                if store.is_some_and(|s| s.pending() > 0) {
                    let replacement = cfg
                        .categories
                        .iter()
                        .find(|c| c.name == old.name && c.prefix == old.prefix)
                        .context("cannot remove a route with pending records during reload")?;
                    if spool_paths(&replacement.store) != spool_paths(&old.store) {
                        bail!("reload would abandon secondary files for {}", old.name);
                    }
                }
            }
        }
        self.history_flushed.fetch_add(
            self.stores().iter().map(|s| s.flushed_count()).sum::<u64>(),
            Ordering::Relaxed,
        );
        // The replaced stores take their counters with them, but totals must not go backwards.
        let counters = self.store_counters();
        {
            let mut events = self.events.lock();
            for (key, n) in counters {
                *events.entry(key).or_default() += n;
            }
        }
        let old = self.routes.write().take();
        drop(old);
        match Self::new(&cfg).await {
            Ok(replacement) => {
                *self.routes.write() = replacement.routes.into_inner();
                *self.config.lock() = cfg;
                Ok(())
            }
            Err(error) => {
                match Self::new(&previous).await {
                    Ok(restored) => *self.routes.write() = restored.routes.into_inner(),
                    Err(restore) => {
                        tracing::error!(error = %restore,"failed to restore previous routing")
                    }
                }
                Err(error.context("reload failed; attempted to restore previous configuration"))
            }
        }
    }
    pub fn validate_entry(&self, e: &Entry) -> Result<()> {
        if e.category.len() > self.limits.max_category_bytes {
            bail!("category exceeds max_category_bytes");
        }
        let bytes = e
            .metadata
            .iter()
            .try_fold(
                e.category.len().saturating_add(e.payload().len()),
                |n, (k, v)| n.checked_add(k.len())?.checked_add(v.len()),
            )
            .unwrap_or(usize::MAX);
        if bytes > self.limits.max_entry_bytes {
            bail!("entry exceeds max_entry_bytes");
        }
        Ok(())
    }
    pub async fn append(self: &Arc<Self>, mut entries: Vec<Entry>) -> Result<usize> {
        if entries.len() > self.limits.max_batch_entries {
            bail!("batch exceeds max_batch_entries");
        }
        let now = Utc::now().timestamp_millis();
        for e in &mut entries {
            if e.category.is_empty() {
                e.category = "default".into();
            }
            self.validate_entry(e)?;
            if e.timestamp_ms <= 0 {
                e.timestamp_ms = now;
            }
        }
        let (max_bytes, max_memory, max_rate, legacy, unmatched_bad) = {
            let config = self.config.lock();
            (
                config.max_queue_bytes,
                config.max_memory_queue_bytes,
                config.max_msg_per_second,
                config.legacy,
                config.unmatched_bad,
            )
        };
        // Like the original, check before queueing: a request is never denied when unloaded.
        if let Some(category) = (max_memory > 0)
            .then(|| self.overloaded(max_memory))
            .flatten()
        {
            self.event(Some(&category), "denied for queue size", 1);
            bail!("queue of {category} exceeds max_queue_size");
        }
        if max_bytes > 0
            && self.stores().iter().map(|s| s.pending_bytes()).sum::<u64>() >= max_bytes
        {
            self.event(None, "denied for queue size", 1);
            bail!("max_queue_size byte limit reached");
        }
        // The original admits huge requests, which would otherwise be denied on every retry.
        if max_rate > 0 && !(legacy && entries.len() as u64 > max_rate / 2) {
            let mut rate = self.rate.lock();
            if rate.0.elapsed().as_secs() >= 1 {
                *rate = (std::time::Instant::now(), 0);
            }
            if rate.1.saturating_add(entries.len() as u64) > max_rate {
                self.event(None, "denied for rate", 1);
                bail!("message rate limit exceeded");
            }
            rate.1 += entries.len() as u64;
        }
        let permit = self
            .in_flight
            .clone()
            .try_acquire_owned()
            .map_err(|_| anyhow::anyhow!("server at in-flight request limit; retry later"))?;
        let gate = self.gate.clone().read_owned().await;
        let router = self.clone();
        let mut work = Box::pin(async move {
            let _permit = permit;
            let _gate = gate;
            let total = entries.len();
            if unmatched_bad {
                // No store and no default: the original counts the record and drops it.
                let routes = router.routes.read();
                if let Some(routes) = routes.as_ref() {
                    entries.retain(|e| {
                        let known = routes.exact.contains_key(&e.category)
                            || routes
                                .prefixes
                                .iter()
                                .any(|(p, _)| e.category.starts_with(p));
                        if !known {
                            router.event(Some(&e.category), "received bad", 1);
                        }
                        known
                    });
                }
            }
            let bad = total - entries.len();
            router
                .received
                .fetch_add(entries.len() as u64, Ordering::Relaxed);
            metrics::counter!("scribe_entries_received_total").increment(entries.len() as u64);
            // Runs of records for one category share a route lookup and a counter update.
            let mut runs: Vec<(usize, usize, Arc<BufferStore>)> = Vec::new();
            {
                let mut counted = 0;
                let mut counts = router.categories.lock();
                for run in entries.chunk_by(|a, b| a.category == b.category) {
                    let category = &run[0].category;
                    let n = run.len() as u64;
                    if let Some(count) = counts.get_mut(category) {
                        *count += n;
                    } else if counts.len() < router.limits.max_tracked_categories {
                        counts.insert(category.clone(), n);
                    }
                    let end = counted + run.len();
                    runs.push((counted, end, router.resolve(category)?));
                    counted = end;
                }
            }
            // Consecutive destination batches retain a globally meaningful accepted prefix.
            runs.dedup_by(|next, run| {
                let same = Arc::ptr_eq(&next.2, &run.2);
                if same {
                    run.1 = next.1;
                }
                same
            });
            let count = entries.len();
            let mut accepted = 0;
            for (start, end, store) in runs {
                let rest = entries.split_off(end - start);
                let batch = std::mem::replace(&mut entries, rest);
                let Err(batch) = store.enqueue(batch) else {
                    accepted = end;
                    continue;
                };
                match store.append(&batch).await {
                    Ok(n) => {
                        accepted += n;
                        if accepted < end {
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "destination failed");
                        break;
                    }
                }
            }
            let rejected = (count - accepted) as u64;
            router.rejected.fetch_add(rejected, Ordering::Relaxed);
            if rejected > 0 {
                router.event(None, "denied for queue size", 1);
            }
            metrics::counter!("scribe_entries_dropped_total").increment(rejected);
            Ok(accepted + bad)
        });
        // Memory queues accept at once, without the cost of another task.
        let first = std::future::poll_fn(|cx| Poll::Ready(work.as_mut().poll(cx))).await;
        if let Poll::Ready(result) = first {
            return result;
        }
        // Once admitted, finish persistence even if the RPC disconnects or times out.
        tokio::spawn(work).await?
    }
    pub async fn try_flush(&self) -> Result<usize> {
        let mut total = 0;
        let mut failure = None;
        let _gate = self.gate.read().await;
        // Replay routes concurrently so one hung destination cannot delay the others.
        let mut tasks = tokio::task::JoinSet::new();
        for store in self.stores() {
            tasks.spawn(async move { store.try_flush().await });
        }
        while let Some(result) = tasks.join_next().await {
            match result.map_err(anyhow::Error::from).and_then(|r| r) {
                Ok(n) => total += n,
                Err(e) => {
                    tracing::warn!(error = %e, "buffer replay failed");
                    failure = Some(e);
                }
            }
        }
        if total == 0 {
            if let Some(e) = failure {
                return Err(e);
            }
        }
        Ok(total)
    }
    pub fn flush_interval(&self) -> std::time::Duration {
        std::time::Duration::from_secs(self.config.lock().buffer.flush_interval_secs)
    }
    /// Category of a memory queue above `limit` bytes.
    fn overloaded(&self, limit: u64) -> Option<String> {
        let routes = self.routes.read();
        let routes = routes.as_ref()?;
        let prefixes = routes.prefixes.iter().map(|(name, store)| (name, store));
        for (name, store) in routes.exact.iter().chain(prefixes) {
            if let Some(inner) = store.overloaded(limit) {
                return Some(if inner.is_empty() {
                    name.clone()
                } else {
                    inner
                });
            }
        }
        let inner = routes.default.overloaded(limit)?;
        Some(if inner.is_empty() {
            "default".into()
        } else {
            inner
        })
    }
    pub fn alert(&self) -> bool {
        self.stores().iter().any(|s| s.alert())
    }
    pub fn buffered(&self) -> u64 {
        self.stores().iter().map(|s| s.buffered_count()).sum()
    }
    pub fn dropped(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }
    pub fn flushed(&self) -> u64 {
        self.history_flushed.load(Ordering::Relaxed)
            + self.stores().iter().map(|s| s.flushed_count()).sum::<u64>()
    }
    pub fn received(&self) -> u64 {
        self.received.load(Ordering::Relaxed)
    }
    pub fn category_counts(&self) -> HashMap<String, u64> {
        self.categories.lock().clone()
    }
    pub fn uptime(&self) -> String {
        format!("{}s", self.started.elapsed().as_secs())
    }
    pub async fn drain(&self) {
        // No new RPC admissions after the listeners shut down; wait for detached work.
        let _permits = self
            .in_flight
            .acquire_many(self.limits.max_connections as u32)
            .await;
        if let Err(e) = self.try_flush().await {
            tracing::warn!(error = %e, "shutdown leaves durable journals for replay");
        }
        self.drain_queues().await;
    }
    async fn drain_queues(&self) {
        let mut tasks = tokio::task::JoinSet::new();
        for store in self.stores() {
            tasks.spawn(async move { store.drain().await.len() });
        }
        while let Some(lost) = tasks.join_next().await {
            match lost {
                Ok(0) => {}
                Ok(lost) => {
                    self.event(None, "lost", lost as u64);
                    metrics::counter!("scribe_entries_lost_total").increment(lost as u64);
                    tracing::error!(
                        lost,
                        "queued records could neither be delivered nor journaled"
                    );
                }
                Err(e) => tracing::error!(error = %e, "queue drain failed"),
            }
        }
    }
}

fn spool_paths(
    store: &crate::config::StoreConfig,
) -> std::collections::BTreeSet<std::path::PathBuf> {
    use crate::config::StoreConfig::*;
    match store {
        LegacyBuffer { primary, options } => {
            let mut paths = spool_paths(primary);
            paths.insert(
                options
                    .secondary
                    .path
                    .join(format!(".base-{}", options.secondary.base_filename)),
            );
            paths
        }
        Buffered {
            primary, spill_dir, ..
        } => {
            let mut paths = spool_paths(primary);
            paths.insert(spill_dir.clone());
            paths
        }
        Category { model, .. } => spool_paths(model),
        Queue { store, .. } | BestEffort { store, .. } | Shared { store, .. } => spool_paths(store),
        Failover {
            primary, secondary, ..
        } => {
            let mut paths = spool_paths(primary);
            paths.extend(spool_paths(secondary));
            paths
        }
        Multi { stores, .. } => stores.iter().flat_map(spool_paths).collect(),
        BucketTree { buckets, .. } => buckets.iter().flat_map(spool_paths).collect(),
        _ => Default::default(),
    }
}
