use crate::config::{RetryConfig, StoreConfig};
use crate::scribe::scribe_client::ScribeClient;
use crate::scribe::{LogEntry as ProtoEntry, LogRequest};
use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::{self, File, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tracing::{error, warn};

/// Bounds for one group commit; they stay below the default limits of an upstream.
const MAX_GROUP_ENTRIES: usize = 4096;
const MAX_GROUP_BYTES: usize = 2 * 1024 * 1024;
/// Longest unthrottled replay pass.
const MAX_DRAIN: Duration = Duration::from_secs(5);
/// Journal bytes combined into one replay; JSON is larger than the wire format, so this
/// stays below the default 4 MiB frame limit of an upstream.
const MAX_REPLAY_BYTES: u64 = 2 * 1024 * 1024;

static FILE_SEQUENCE: AtomicU64 = AtomicU64::new(0);
fn unique_name(prefix: &str, extension: &str) -> String {
    format!(
        "{prefix}_{}_{:010}_{:020}.{extension}",
        Utc::now().format("%Y%m%d_%H%M%S_%9f"),
        std::process::id(),
        FILE_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Entry {
    pub category: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub message_bytes: Vec<u8>,
    pub metadata: HashMap<String, String>,
    pub timestamp_ms: i64,
}
impl Entry {
    /// Keeps a payload once: as text if it is UTF-8, otherwise as bytes plus readable text.
    pub fn set_payload(&mut self, payload: Vec<u8>) {
        match String::from_utf8(payload) {
            Ok(text) => {
                self.message = text;
                self.message_bytes = Vec::new();
            }
            Err(e) => {
                self.message = String::from_utf8_lossy(e.as_bytes()).into_owned();
                self.message_bytes = e.into_bytes();
            }
        }
    }
    pub fn payload(&self) -> &[u8] {
        if self.message_bytes.is_empty() {
            self.message.as_bytes()
        } else {
            &self.message_bytes
        }
    }
    pub fn line(&self) -> String {
        fn escape(s: &str) -> String {
            s.replace('\\', "\\\\")
                .replace('\t', "\\t")
                .replace('\r', "\\r")
                .replace('\n', "\\n")
        }
        format!(
            "{}\t{}\t{}\t{}\n",
            self.timestamp_ms,
            escape(&self.category),
            if self.message_bytes.is_empty() {
                escape(&self.message)
            } else {
                // Keep text readable; only bytes that are not UTF-8 become \xNN. A literal
                // backslash is doubled by escape(), so the encoding stays reversible.
                let mut text = String::with_capacity(self.message_bytes.len());
                for chunk in self.message_bytes.utf8_chunks() {
                    text.push_str(&escape(chunk.valid()));
                    for b in chunk.invalid() {
                        text.push_str(&format!("\\x{b:02x}"));
                    }
                }
                text
            },
            serde_json::to_string(&self.metadata).expect("string map serializes")
        )
    }
    pub fn to_proto(&self) -> ProtoEntry {
        ProtoEntry {
            category: self.category.clone(),
            message: self.message.clone(),
            message_bytes: self.message_bytes.clone(),
            metadata: self.metadata.clone(),
            timestamp_ms: self.timestamp_ms,
        }
    }
}

/// Ok(n) acknowledges only the first n entries. On Err, none are acknowledged.
/// An I/O or network failure may still have committed data: retries are at-least-once.
#[async_trait]
pub trait Store: Send + Sync {
    async fn append(&self, entries: &[Entry]) -> Result<usize>;
    /// Takes over all records without waiting or copying, or returns them for append().
    fn enqueue(&self, entries: Vec<Entry>) -> std::result::Result<(), Vec<Entry>> {
        Err(entries)
    }
    async fn maintenance(&self) -> Result<()> {
        Ok(())
    }
    fn pending(&self) -> u64 {
        0
    }
    fn pending_bytes(&self) -> u64 {
        0
    }
    /// Like append(), but returns the positions of the records not accepted: a composite store
    /// can deliver records that follow a failed one.
    async fn append_each(&self, entries: &[Entry]) -> Vec<usize> {
        let accepted = match self.append(entries).await {
            Ok(n) => n.min(entries.len()),
            Err(e) => {
                warn!(error = %format!("{e:#}"), "store failed; keeping records");
                0
            }
        };
        (accepted..entries.len()).collect()
    }
    /// Distributes records over other stores, so it wants whole batches in append_each().
    fn composite(&self) -> bool {
        false
    }
    /// Keys are counter names, or "category\0name" for a store that serves several categories.
    fn counters(&self) -> HashMap<String, u64> {
        HashMap::new()
    }
    /// Records confirmed by the final store, when that differs from accepted ones.
    fn written(&self) -> Option<u64> {
        None
    }
    /// Whether fb303 should report WARNING.
    fn alert(&self) -> bool {
        self.pending() > 0
    }
    /// Whether a memory queue holds more than `limit` bytes, and of which category (empty: the
    /// category of the route itself).
    fn overloaded(&self, _limit: u64) -> Option<String> {
        None
    }
    /// Deliver in-memory queues before a stop or reload; returns undeliverable records.
    async fn drain(&self) -> Vec<Entry> {
        Vec::new()
    }
}

/// Live store instances by identity.
struct Registry(Mutex<Option<HashMap<String, std::sync::Weak<dyn Store>>>>);
impl Registry {
    const fn const_new(stores: Option<HashMap<String, std::sync::Weak<dyn Store>>>) -> Self {
        Self(Mutex::const_new(stores))
    }
    /// Returns the live instance, or creates it and reports true.
    async fn get<F: std::future::Future<Output = Result<Arc<dyn Store>>>>(
        &self,
        id: &str,
        create: impl FnOnce() -> F,
    ) -> Result<(Arc<dyn Store>, bool)> {
        let mut stores = self.0.lock().await;
        let stores = stores.get_or_insert_with(HashMap::new);
        if let Some(store) = stores.get(id).and_then(std::sync::Weak::upgrade) {
            return Ok((store, false));
        }
        stores.retain(|_, store| store.strong_count() > 0);
        let store = create().await?;
        stores.insert(id.into(), Arc::downgrade(&store));
        Ok((store, true))
    }
}

pub struct FileStore {
    base_path: PathBuf,
    max_file_size: u64,
    max_files: usize,
    current: Mutex<Option<CurrentFile>>,
    _lock: std::fs::File,
}
struct CurrentFile {
    path: PathBuf,
    file: File,
    size: u64,
}
impl FileStore {
    pub async fn new(cfg: &StoreConfig) -> Result<Self> {
        let StoreConfig::File {
            path,
            max_file_size,
            max_files,
        } = cfg
        else {
            bail!("FileStore requires type: file");
        };
        create_directory(path).await?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.join(".scribe.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)
            .context("file directory already owned by another store")?;
        Ok(Self {
            base_path: path.clone(),
            max_file_size: *max_file_size,
            max_files: *max_files,
            current: Mutex::new(None),
            _lock: lock,
        })
    }
    async fn open_new(&self) -> Result<CurrentFile> {
        let path = self.base_path.join(unique_name("scribe", "log"));
        let file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
            .await?;
        sync_directory(&self.base_path).await?;
        Ok(CurrentFile {
            path,
            file,
            size: 0,
        })
    }
    async fn cleanup(&self, active: &Path) -> Result<()> {
        let mut rd = fs::read_dir(&self.base_path).await?;
        let mut paths = Vec::new();
        while let Some(e) = rd.next_entry().await? {
            let p = e.path();
            if e.file_type().await?.is_file()
                && p.file_name()
                    .and_then(|s| s.to_str())
                    .is_some_and(|s| s.starts_with("scribe_") && s.ends_with(".log"))
            {
                paths.push(p);
            }
        }
        paths.sort();
        let excess = paths.len().saturating_sub(self.max_files);
        for p in paths.into_iter().filter(|p| p != active).take(excess) {
            fs::remove_file(p).await?;
        }
        Ok(())
    }
}
#[async_trait]
impl Store for FileStore {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut current = self.current.lock().await;
        let mut accepted = 0;
        while accepted < entries.len() {
            let first = entries[accepted].line();
            let write = async {
                if current.as_ref().is_none_or(|f| {
                    f.size > 0 && f.size.saturating_add(first.len() as u64) > self.max_file_size
                }) {
                    let next = self.open_new().await?;
                    let active = next.path.clone();
                    *current = Some(next);
                    if let Err(e) = self.cleanup(&active).await {
                        warn!(error = %e, "log retention cleanup failed");
                    }
                }
                let f = current.as_mut().expect("current file exists");
                let old_size = f.size;
                let mut bytes = first.into_bytes();
                let mut end = accepted + 1;
                while end < entries.len() {
                    let line = entries[end].line();
                    if f.size
                        .saturating_add(bytes.len() as u64)
                        .saturating_add(line.len() as u64)
                        > self.max_file_size
                    {
                        break;
                    }
                    bytes.extend_from_slice(line.as_bytes());
                    end += 1;
                }
                // One durable sync per destination batch/file, not one per record.
                if let Err(e) = async {
                    f.file.write_all(&bytes).await?;
                    f.file.sync_data().await
                }
                .await
                {
                    if let Err(rollback) = f.file.set_len(old_size).await {
                        error!(error = %rollback, "partial write rollback failed");
                    }
                    *current = None;
                    return Err(anyhow!(e));
                }
                f.size += bytes.len() as u64;
                Ok::<_, anyhow::Error>(end - accepted)
            }
            .await;
            match write {
                Ok(n) => accepted += n,
                Err(e) if accepted == 0 => return Err(e),
                Err(e) => {
                    warn!(error = %e, accepted, "partial file append");
                    break;
                }
            }
        }
        Ok(accepted)
    }
}

/// One request to a destination; keeps it below the default limits of an upstream.
const MAX_REQUEST_ENTRIES: usize = 4096;
const MAX_REQUEST_BYTES: usize = 2 * 1024 * 1024;
/// Hands a batch of any size to a store and returns the positions of the records not accepted.
/// After a failure the rest is not tried: the destination may take a timeout per request.
pub async fn deliver(store: &Arc<dyn Store>, entries: &[Entry]) -> Vec<usize> {
    if store.composite() {
        return store.append_each(entries).await;
    }
    let mut done = 0;
    while done < entries.len() {
        let mut end = done;
        let mut bytes = 0;
        while end < entries.len() && end - done < MAX_REQUEST_ENTRIES {
            bytes += entries[end].payload().len();
            if end > done && bytes > MAX_REQUEST_BYTES {
                break;
            }
            end += 1;
        }
        let failed = store.append_each(&entries[done..end]).await;
        if !failed.is_empty() {
            let failed = failed.into_iter().map(|n| done + n);
            return failed.chain(end..entries.len()).collect();
        }
        done = end;
    }
    Vec::new()
}

pub struct NetworkStore {
    client: ScribeClient<Channel>,
}
impl NetworkStore {
    pub async fn new(cfg: &StoreConfig) -> Result<Self> {
        let StoreConfig::Network {
            addr,
            tls,
            ca_file,
            domain,
            client_cert_file,
            client_key_file,
            timeout_secs,
        } = cfg
        else {
            bail!("NetworkStore requires type: network");
        };
        let secure = *tls || addr.starts_with("https://");
        let url = if addr.contains("://") {
            addr.clone()
        } else {
            format!("{}://{addr}", if secure { "https" } else { "http" })
        };
        let mut endpoint = Endpoint::from_shared(url)?
            .connect_timeout(Duration::from_secs(*timeout_secs))
            .timeout(Duration::from_secs(*timeout_secs));
        if secure {
            let mut config = ClientTlsConfig::new().with_enabled_roots();
            if let Some(domain) = domain {
                config = config.domain_name(domain);
            }
            if let Some(path) = ca_file {
                config = config.ca_certificate(Certificate::from_pem(fs::read(path).await?));
            }
            if let (Some(cert), Some(key)) = (client_cert_file, client_key_file) {
                let cert = fs::read(cert).await?;
                let key = fs::read(key).await?;
                crate::tls::validate_identity(&cert, &key)?;
                config = config.identity(Identity::from_pem(cert, key));
            }
            endpoint = endpoint.tls_config(config)?;
        }
        Ok(Self {
            client: ScribeClient::new(endpoint.connect_lazy()),
        })
    }
}
#[async_trait]
impl Store for NetworkStore {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        let response = self
            .client
            .clone()
            .log(LogRequest {
                entries: entries.iter().map(Entry::to_proto).collect(),
            })
            .await?
            .into_inner();
        let n = response.accepted as usize;
        if n > entries.len() {
            bail!("upstream acknowledged more entries than sent");
        }
        if !response.error.is_empty() {
            warn!(accepted = n, error = %response.error, "upstream reported partial failure");
        }
        Ok(n)
    }
}

struct SpoolBatch {
    path: PathBuf,
    count: usize,
    bytes: u64,
}
struct BufferState {
    pending: VecDeque<SpoolBatch>,
    count: usize,
    dirty: bool,
    next_retry: std::time::Instant,
    retry_secs: u64,
}
struct Waiter {
    entries: Vec<Entry>,
    done: tokio::sync::oneshot::Sender<Result<usize>>,
}
/// Failed writes are journaled before ACK. Only a bounded batch is loaded into RAM.
/// Successful replay deletes its journal; a crash before deletion can cause duplicates.
pub struct BufferStore {
    primary: Arc<dyn Store>,
    _lock: std::fs::File,
    state: Mutex<BufferState>,
    /// Serializes replay, which must not hold `state` while the destination is slow.
    replay: Mutex<()>,
    /// Appends waiting for `state`; its next holder commits them as one group.
    waiting: parking_lot::Mutex<VecDeque<Waiter>>,
    chunk_size: usize,
    max_total: usize,
    spill_dir: PathBuf,
    buffered: AtomicU64,
    bytes: AtomicU64,
    dropped: AtomicU64,
    flushed: AtomicU64,
    retry: RetryConfig,
    replay_attempts: AtomicU64,
    requeues: AtomicU64,
}
impl BufferStore {
    pub async fn new(
        primary: Arc<dyn Store>,
        max_memory: usize,
        max_total: usize,
        spill_dir: PathBuf,
    ) -> Result<Self> {
        create_directory(&spill_dir).await?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(spill_dir.join(".lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)
            .context("spool directory already owned by another server")?;
        let (pending, count) = Self::scan(&spill_dir).await?;
        let bytes = pending.iter().map(|b| b.bytes).sum();
        Ok(Self {
            primary,
            _lock: lock,
            state: Mutex::new(BufferState {
                pending,
                count,
                dirty: false,
                next_retry: std::time::Instant::now(),
                retry_secs: 0,
            }),
            replay: Mutex::new(()),
            waiting: Default::default(),
            chunk_size: max_memory.clamp(1, 256),
            max_total,
            spill_dir,
            buffered: AtomicU64::new(count as u64),
            bytes: AtomicU64::new(bytes),
            dropped: AtomicU64::new(0),
            flushed: AtomicU64::new(0),
            retry: RetryConfig::default(),
            replay_attempts: AtomicU64::new(0),
            requeues: AtomicU64::new(0),
        })
    }
    async fn scan(spill_dir: &Path) -> Result<(VecDeque<SpoolBatch>, usize)> {
        let mut rd = fs::read_dir(spill_dir).await?;
        let mut paths = Vec::new();
        while let Some(e) = rd.next_entry().await? {
            let p = e.path();
            if p.file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.starts_with("spill_") && s.ends_with(".pending"))
            {
                fs::remove_file(&p).await?;
                continue;
            }
            if p.file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.starts_with("spill_") && s.ends_with(".json"))
            {
                paths.push(p.clone());
            }
            // Legacy spill logs cannot be replayed losslessly; never silently ignore them.
            if p.file_name()
                .and_then(|s| s.to_str())
                .is_some_and(|s| s.starts_with("spill_") && s.ends_with(".log"))
            {
                bail!(
                    "legacy spill {} requires manual migration before startup",
                    p.display()
                );
            }
        }
        paths.sort();
        let mut pending = VecDeque::new();
        let mut count = 0;
        for path in paths {
            let data = fs::read(&path).await?;
            let entries: Vec<Entry> = serde_json::from_slice(&data)
                .with_context(|| format!("invalid spool {}", path.display()))?;
            if entries.is_empty() {
                bail!("empty spool {}", path.display());
            }
            count += entries.len();
            pending.push_back(SpoolBatch {
                path,
                count: entries.len(),
                bytes: data.len() as u64,
            });
        }
        Ok((pending, count))
    }
    async fn reconcile(&self, state: &mut BufferState) -> Result<()> {
        if state.dirty {
            let (pending, count) = Self::scan(&self.spill_dir).await?;
            self.bytes
                .store(pending.iter().map(|b| b.bytes).sum(), Ordering::Relaxed);
            state.pending = pending;
            state.count = count;
            self.buffered.store(count as u64, Ordering::Relaxed);
            state.dirty = false;
        }
        Ok(())
    }
    pub fn buffered_count(&self) -> u64 {
        self.buffered.load(Ordering::Relaxed) + self.primary.pending()
    }
    pub fn with_retry(mut self, retry: RetryConfig) -> Self {
        self.retry = retry;
        self
    }
    #[cfg(test)]
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
    pub fn flushed_count(&self) -> u64 {
        self.primary
            .written()
            .unwrap_or_else(|| self.flushed.load(Ordering::Relaxed))
    }
    fn retry_later(&self, state: &mut BufferState, success: bool) {
        let delay = self.retry.next_delay(&mut state.retry_secs, success);
        state.next_retry = std::time::Instant::now() + Duration::from_secs(delay);
    }
    pub async fn try_flush(&self) -> Result<usize> {
        self.primary.maintenance().await?;
        let _replay = self.replay.lock().await;
        let mut flushed = 0;
        let started = std::time::Instant::now();
        // An explicit retry policy bounds each pass. Otherwise drain until caught up: a fixed
        // number of batches per tick would let steady traffic grow the backlog forever. The
        // time limit lets a waiting reload proceed.
        let throttled = self.retry.interval_secs > 0 || self.retry.adaptive;
        let mut pass = 0;
        while if throttled {
            pass < self.retry.max_batches
        } else {
            started.elapsed() < MAX_DRAIN
        } {
            let batches: Vec<(PathBuf, usize, u64)> = {
                let mut state = self.state.lock().await;
                self.reconcile(&mut state).await?;
                if pass == 0 && std::time::Instant::now() < state.next_retry {
                    return Ok(0);
                }
                // Combine small journals, which single-message clients produce.
                let (mut count, mut bytes) = (0, 0);
                state
                    .pending
                    .iter()
                    .take_while(|b| {
                        let first = count == 0;
                        count += b.count;
                        bytes += b.bytes;
                        first || (count <= self.chunk_size && bytes <= MAX_REPLAY_BYTES)
                    })
                    .map(|b| (b.path.clone(), b.count, b.bytes))
                    .collect()
            };
            if batches.is_empty() {
                break;
            }
            pass += 1;
            // `state` is released while the destination is contacted: the batches stay in
            // `pending`, so concurrent appends journal behind them instead of waiting for a
            // slow or hung destination. Only the replay lock holder removes batches.
            let mut entries: Vec<Entry> = Vec::new();
            for (path, _, _) in &batches {
                let batch: Vec<Entry> = serde_json::from_slice(&fs::read(path).await?)?;
                entries.extend(batch);
            }
            self.replay_attempts.fetch_add(1, Ordering::Relaxed);
            let result = self.primary.append(&entries).await;
            let mut state = self.state.lock().await;
            let n = match result {
                Ok(n) => n,
                Err(e) => {
                    self.retry_later(&mut state, false);
                    return Err(e);
                }
            };
            if n > entries.len() {
                bail!("invalid primary acknowledgment");
            }
            if n == 0 {
                self.retry_later(&mut state, false);
                break;
            }
            self.reconcile(&mut state).await?;
            state.dirty = true; // Any early return below rescans the directory.
            let mut done = 0;
            let mut freed = 0;
            for (path, count, bytes) in &batches {
                if state.pending.front().map(|b| &b.path) != Some(path) {
                    bail!("replayed journal {} disappeared", path.display());
                }
                if done + count <= n {
                    fs::remove_file(path).await?;
                    state.pending.pop_front();
                    done += count;
                    freed += bytes;
                    continue;
                }
                if done < n {
                    let left = &entries[n..done + count];
                    let size = atomic_json(path, left).await?;
                    let front = state.pending.front_mut().expect("front exists");
                    front.count = left.len();
                    front.bytes = size;
                    freed += bytes.saturating_sub(size);
                }
                break;
            }
            sync_directory(&self.spill_dir).await?;
            state.count -= n;
            state.dirty = false;
            self.bytes.fetch_sub(freed, Ordering::Relaxed);
            self.buffered.fetch_sub(n as u64, Ordering::Relaxed);
            self.flushed.fetch_add(n as u64, Ordering::Relaxed);
            metrics::counter!("scribe_entries_flushed_total").increment(n as u64);
            flushed += n;
            self.retry_later(&mut state, true);
        }
        Ok(flushed)
    }
}
#[async_trait]
impl Store for BufferStore {
    fn counters(&self) -> HashMap<String, u64> {
        let mut c = self.primary.counters();
        *c.entry("retries".into()).or_default() += self.replay_attempts.load(Ordering::Relaxed);
        *c.entry("requeue".into()).or_default() += self.requeues.load(Ordering::Relaxed);
        c
    }
    fn pending(&self) -> u64 {
        self.buffered_count()
    }
    fn pending_bytes(&self) -> u64 {
        self.primary.pending_bytes() + self.bytes.load(Ordering::Relaxed)
    }
    fn written(&self) -> Option<u64> {
        Some(self.flushed_count())
    }
    fn alert(&self) -> bool {
        self.buffered.load(Ordering::Relaxed) > 0 || self.primary.alert()
    }
    fn overloaded(&self, limit: u64) -> Option<String> {
        self.primary.overloaded(limit)
    }
    async fn drain(&self) -> Vec<Entry> {
        let mut left = self.primary.drain().await;
        if !left.is_empty() {
            let mut state = self.state.lock().await;
            let journaled = match self.reconcile(&mut state).await {
                Ok(()) => self.journal(&mut state, &left).await,
                Err(e) => {
                    warn!(error = %e, "cannot journal drained records");
                    0
                }
            };
            left.drain(..journaled);
        }
        left
    }
    async fn maintenance(&self) -> Result<()> {
        self.try_flush().await?;
        Ok(())
    }
    fn enqueue(&self, entries: Vec<Entry>) -> std::result::Result<(), Vec<Entry>> {
        // Records journaled earlier go first; append() keeps that order.
        if self.buffered.load(Ordering::Acquire) > 0 {
            return Err(entries);
        }
        let n = entries.len() as u64;
        self.primary.enqueue(entries)?;
        self.flushed.fetch_add(n, Ordering::Relaxed);
        metrics::counter!("scribe_entries_flushed_total").increment(n);
        Ok(())
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        if let Ok(mut state) = self.state.try_lock() {
            if self.waiting.lock().is_empty() {
                return self.commit(&mut state, entries).await;
            }
        }
        // Group commit: appends that arrive during a write share the next write and sync.
        // Each caller is still acknowledged only after its own records are durable.
        let (done, mut result) = tokio::sync::oneshot::channel();
        self.waiting.lock().push_back(Waiter {
            entries: entries.to_vec(),
            done,
        });
        let mut state = self.state.lock().await;
        loop {
            use tokio::sync::oneshot::error::TryRecvError;
            match result.try_recv() {
                Ok(result) => return result,
                Err(TryRecvError::Closed) => bail!("group commit interrupted; retry"),
                Err(TryRecvError::Empty) => self.commit_group(&mut state).await,
            }
        }
    }
}
impl BufferStore {
    async fn commit_group(&self, state: &mut BufferState) {
        let mut entries = Vec::new();
        let mut group = Vec::new();
        {
            let mut waiting = self.waiting.lock();
            let mut bytes = 0;
            while let Some(next) = waiting.front() {
                bytes += next
                    .entries
                    .iter()
                    .map(|e| e.payload().len())
                    .sum::<usize>();
                if !group.is_empty()
                    && (entries.len() + next.entries.len() > MAX_GROUP_ENTRIES
                        || bytes > MAX_GROUP_BYTES)
                {
                    break;
                }
                let Some(mut next) = waiting.pop_front() else {
                    break;
                };
                group.push((next.entries.len(), next.done));
                entries.append(&mut next.entries);
            }
        }
        // The accepted prefix of the group maps back to a prefix for every member.
        match self.commit(state, &entries).await {
            Ok(mut accepted) => {
                for (len, done) in group {
                    let n = accepted.min(len);
                    accepted -= n;
                    let _ = done.send(Ok(n));
                }
            }
            Err(e) => {
                for (_, done) in group {
                    let _ = done.send(Err(anyhow!("{e:#}")));
                }
            }
        }
    }
    async fn commit(&self, state: &mut BufferState, entries: &[Entry]) -> Result<usize> {
        self.reconcile(state).await?;
        let mut accepted = 0;
        // Preserve destination order: new records queue behind older failures.
        if state.pending.is_empty() {
            match self.primary.append(entries).await {
                Ok(n) if n <= entries.len() => {
                    accepted = n;
                    self.flushed.fetch_add(n as u64, Ordering::Relaxed);
                    metrics::counter!("scribe_entries_flushed_total").increment(n as u64);
                }
                Ok(_) => bail!("invalid primary acknowledgment"),
                Err(e) => warn!(error = %e, "primary failed; journal before ACK"),
            }
        }
        accepted += self.journal(state, &entries[accepted..]).await;
        let rejected = entries.len() - accepted;
        self.dropped.fetch_add(rejected as u64, Ordering::Relaxed);
        Ok(accepted)
    }
    /// Durably journals a prefix of `entries` and returns its length.
    async fn journal(&self, state: &mut BufferState, entries: &[Entry]) -> usize {
        let mut accepted = 0;
        let available = self.max_total.saturating_sub(state.count);
        for chunk in entries[..entries.len().min(available)].chunks(self.chunk_size) {
            let path = self.spill_dir.join(unique_name("spill", "json"));
            state.dirty = true;
            let bytes = match atomic_json(&path, chunk).await {
                Ok(bytes) => bytes,
                Err(e) => {
                    warn!(error = %e, "spool write failed; records not acknowledged");
                    break;
                }
            };
            state.pending.push_back(SpoolBatch {
                path,
                count: chunk.len(),
                bytes,
            });
            self.bytes.fetch_add(bytes, Ordering::Relaxed);
            state.count += chunk.len();
            state.dirty = false;
            self.buffered
                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
            accepted += chunk.len();
            self.requeues
                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
        }
        accepted
    }
}

async fn create_directory(path: &Path) -> Result<()> {
    let mut missing = Vec::new();
    let mut current = path;
    while !current.as_os_str().is_empty() && !fs::try_exists(current).await? {
        missing.push(current.to_path_buf());
        current = current.parent().context("directory parent missing")?;
    }
    fs::create_dir_all(path).await?;
    // Sync the parent entry for each directory created by create_dir_all.
    for created in missing.into_iter().rev() {
        let parent = created
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        sync_directory(parent).await?;
    }
    Ok(())
}

async fn sync_directory(path: &Path) -> Result<()> {
    let directory = File::open(path).await?;
    directory.sync_all().await?;
    Ok(())
}
/// Returns the size of the durable journal file.
async fn atomic_json(path: &Path, entries: &[Entry]) -> Result<u64> {
    let temp = path.with_extension(unique_name("tmp", "pending"));
    let result = async {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)
            .await?;
        let data = serde_json::to_vec(entries)?;
        f.write_all(&data).await?;
        f.sync_all().await?;
        fs::rename(&temp, path).await?;
        sync_directory(path.parent().context("spool parent missing")?).await?;
        Ok(data.len() as u64)
    }
    .await;
    if result.is_err() {
        let _ = fs::remove_file(&temp).await;
    }
    result
}

type BuildFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<Arc<dyn Store>>> + Send + 'a>>;
pub fn build_store(cfg: &StoreConfig) -> BuildFuture<'_> {
    Box::pin(async move {
        use crate::compat_store::*;
        let store: Arc<dyn Store> = match cfg {
            StoreConfig::File { .. } => Arc::new(FileStore::new(cfg).await?),
            StoreConfig::Network { .. } => Arc::new(NetworkStore::new(cfg).await?),
            StoreConfig::Null => Arc::new(NullStore::default()),
            StoreConfig::Queue {
                store,
                target_write_size,
                max_write_interval_secs,
                pause_replay_bytes,
                must_succeed,
                quiet,
            } => Arc::new(crate::queue::QueuedStore::new(
                build_store(store).await?,
                crate::queue::Options {
                    target: *target_write_size,
                    interval: Duration::from_secs(*max_write_interval_secs),
                    pause_replay_bytes: *pause_replay_bytes,
                    must_succeed: *must_succeed,
                    quiet: *quiet,
                },
            )),
            StoreConfig::Failover {
                primary,
                secondary,
                retry,
            } => Arc::new(crate::failover::FailoverStore::new(
                build_store(primary).await?,
                build_store(secondary).await?,
                retry.clone(),
            )),
            StoreConfig::Shared { id, label, store } => {
                static STORES: Registry = Registry::const_new(None);
                let (inner, lead) = STORES.get(id, || build_store(store)).await?;
                Arc::new(crate::failover::SharedStore {
                    inner,
                    lead,
                    label: label.clone(),
                })
            }
            StoreConfig::BestEffort {
                store,
                retry_secs,
                quiet,
            } => Arc::new(crate::best_effort::BestEffort::new(
                build_store(store).await?,
                *retry_secs,
                *quiet,
            )),
            StoreConfig::LegacyBuffer { primary, options } => {
                Arc::new(crate::legacy_buffer::LegacyBuffer::new(primary, options.clone()).await?)
            }
            StoreConfig::Buffered {
                primary,
                spill_dir,
                max_entries,
                retry,
            } => Arc::new(
                BufferStore::new(
                    build_store(primary).await?,
                    256,
                    *max_entries,
                    spill_dir.clone(),
                )
                .await?
                .with_retry(retry.clone()),
            ),
            StoreConfig::BucketTree {
                buckets,
                bucket_type,
                delimiter,
                remove_key,
                bucket_range,
            } => Arc::new(
                BucketStore::from_configs(
                    buckets,
                    bucket_type.clone(),
                    delimiter.clone(),
                    *remove_key,
                    *bucket_range,
                )
                .await?,
            ),
            StoreConfig::LegacyFile { options } => {
                // The original lets several stores append to one file; share its writer.
                static FILES: Registry = Registry::const_new(None);
                let id = format!(
                    "{:?}",
                    crate::legacy_file::LegacyFileConfig {
                        max_write_size: 0,
                        ..options.clone()
                    }
                );
                FILES
                    .get(&id, || async {
                        let store = crate::legacy_file::LegacyFileStore::new(options.clone());
                        Ok(Arc::new(store.await?) as Arc<dyn Store>)
                    })
                    .await?
                    .0
            }
            StoreConfig::Category {
                model,
                max_categories,
            } => Arc::new(DynamicStore::new(*model.clone(), *max_categories).await?),
            StoreConfig::ThriftNetwork {
                servers,
                timeout_secs,
                options,
            } => Arc::new(crate::network::ThriftNetworkStore::new(
                servers.clone(),
                *timeout_secs,
                options.clone(),
            )),
            StoreConfig::ThriftFile {
                path,
                max_file_size,
                max_files,
                chunk_size,
            } => Arc::new(
                ThriftFileStore::new(path.clone(), *max_file_size, *max_files, *chunk_size).await?,
            ),
            StoreConfig::MultiFile {
                path,
                max_file_size,
                max_files,
            } => Arc::new(CategoryStore::new(
                path.clone(),
                *max_file_size,
                *max_files,
                false,
            )),
            StoreConfig::ThriftMultiFile {
                path,
                max_file_size,
                max_files,
            } => Arc::new(CategoryStore::new(
                path.clone(),
                *max_file_size,
                *max_files,
                true,
            )),
            StoreConfig::Multi { stores, report_all } => {
                Arc::new(MultiStore::new(stores, *report_all).await?)
            }
            StoreConfig::Bucket {
                path,
                num_buckets,
                bucket_type,
                delimiter,
                remove_key,
                max_file_size,
                max_files,
            } => Arc::new(
                BucketStore::new(
                    path,
                    *num_buckets,
                    bucket_type.clone(),
                    delimiter.clone(),
                    *remove_key,
                    *max_file_size,
                    *max_files,
                )
                .await?,
            ),
            StoreConfig::Hdfs {
                url,
                path,
                max_file_size,
                max_files,
                add_newlines,
                write_category,
                legacy,
            } => {
                // Known only now: category copies insert their directory above it.
                let sub = legacy.as_ref().map_or("", |l| l.sub_directory.as_str());
                let path = &if sub.is_empty() {
                    path.clone()
                } else {
                    format!("{}/{sub}", path.trim_end_matches('/'))
                };
                #[cfg(feature = "native-hdfs")]
                if url.starts_with("hdfs://") {
                    return Ok(Arc::new(crate::native_hdfs::NativeHdfsStore::new(
                        url,
                        path,
                        *max_file_size,
                        *max_files,
                        *add_newlines,
                        *write_category,
                        legacy.as_deref().cloned(),
                    )?) as Arc<dyn Store>);
                }
                if url.starts_with("hdfs://") {
                    bail!("hdfs:// requires native-hdfs Cargo feature");
                }
                Arc::new(crate::compat_store::HdfsStore::new(
                    url.clone(),
                    path.clone(),
                    *max_file_size,
                    *max_files,
                    *add_newlines,
                    *write_category,
                    legacy.as_deref().cloned(),
                )?)
            }
        };
        Ok(store)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use tempfile::tempdir;

    struct Primary {
        down: AtomicBool,
        max_accept: usize,
        records: parking_lot::Mutex<Vec<Entry>>,
    }
    #[async_trait]
    impl Store for Primary {
        async fn append(&self, entries: &[Entry]) -> Result<usize> {
            if self.down.load(Ordering::Relaxed) {
                bail!("injected outage");
            }
            let n = entries.len().min(self.max_accept);
            self.records.lock().extend_from_slice(&entries[..n]);
            Ok(n)
        }
    }
    fn primary(down: bool, max_accept: usize) -> Arc<Primary> {
        Arc::new(Primary {
            down: AtomicBool::new(down),
            max_accept,
            records: parking_lot::Mutex::new(vec![]),
        })
    }
    pub(super) fn entry(message: &str) -> Entry {
        Entry {
            category: "test".into(),
            message: message.into(),
            metadata: HashMap::from([("source".into(), "test".into())]),
            timestamp_ms: 1700000000000,
            message_bytes: Vec::new(),
        }
    }
    #[tokio::test]
    async fn outage_journal_survives_restart_and_preserves_payload() -> Result<()> {
        let dir = tempdir()?;
        let sink = primary(true, usize::MAX);
        let entries = vec![entry("one\n\t\\"), entry("two")];
        let buffer = BufferStore::new(sink.clone(), 1, 10, dir.path().into()).await?;
        assert_eq!(buffer.append(&entries).await?, 2);
        assert_eq!(buffer.buffered_count(), 2);
        drop(buffer);
        sink.down.store(false, Ordering::Relaxed);
        let recovered = BufferStore::new(sink.clone(), 1, 10, dir.path().into()).await?;
        assert_eq!(recovered.try_flush().await?, 2);
        assert_eq!(*sink.records.lock(), entries);
        assert_eq!(recovered.buffered_count(), 0);
        Ok(())
    }
    #[tokio::test]
    async fn partial_primary_and_partial_replay_keep_suffix() -> Result<()> {
        let dir = tempdir()?;
        let sink = primary(false, 1);
        let entries = vec![entry("1"), entry("2"), entry("3")];
        let buffer = BufferStore::new(sink.clone(), 10, 10, dir.path().into()).await?;
        assert_eq!(buffer.append(&entries).await?, 3);
        assert_eq!(buffer.buffered_count(), 2);
        assert_eq!(buffer.try_flush().await?, 2);
        assert_eq!(*sink.records.lock(), entries);
        assert_eq!(buffer.flushed_count(), 3);
        Ok(())
    }
    #[tokio::test]
    async fn full_journal_rejects_only_suffix_and_new_records_stay_ordered() -> Result<()> {
        let dir = tempdir()?;
        let sink = primary(true, usize::MAX);
        let buffer = BufferStore::new(sink.clone(), 2, 2, dir.path().into()).await?;
        assert_eq!(
            buffer.append(&[entry("1"), entry("2"), entry("3")]).await?,
            2
        );
        sink.down.store(false, Ordering::Relaxed);
        assert_eq!(buffer.append(&[entry("4")]).await?, 0);
        assert_eq!(buffer.buffered_count(), 2);
        assert_eq!(buffer.dropped_count(), 2);
        buffer.try_flush().await?;
        assert_eq!(buffer.append(&[entry("4")]).await?, 1);
        assert_eq!(
            sink.records
                .lock()
                .iter()
                .map(|e| e.message.as_str())
                .collect::<Vec<_>>(),
            vec!["1", "2", "4"]
        );
        Ok(())
    }
    #[tokio::test]
    async fn spool_io_failure_never_acknowledges_unwritten_records() -> Result<()> {
        let dir = tempdir()?;
        let sink = primary(true, usize::MAX);
        let spool = dir.path().join("spool");
        let buffer = BufferStore::new(sink.clone(), 2, 10, spool.clone()).await?;
        fs::remove_dir_all(&spool).await?;
        assert_eq!(buffer.append(&[entry("1"), entry("2")]).await?, 0);
        assert_eq!(buffer.buffered_count(), 0);
        assert_eq!(buffer.dropped_count(), 2);
        fs::create_dir_all(&spool).await?;
        assert_eq!(buffer.append(&[entry("retry")]).await?, 1);
        sink.down.store(false, Ordering::Relaxed);
        buffer.try_flush().await?;
        assert_eq!(sink.records.lock()[0].message, "retry");
        Ok(())
    }
    #[tokio::test]
    async fn failed_replay_keeps_all_records_and_rejects_second_owner() -> Result<()> {
        let dir = tempdir()?;
        let sink = primary(true, usize::MAX);
        let buffer = BufferStore::new(sink.clone(), 2, 10, dir.path().into()).await?;
        buffer.append(&[entry("1"), entry("2")]).await?;
        assert!(buffer.try_flush().await.is_err());
        assert_eq!(buffer.buffered_count(), 2);
        assert!(BufferStore::new(sink.clone(), 2, 10, dir.path().into())
            .await
            .is_err());
        drop(buffer);
        let recovered = BufferStore::new(sink, 2, 10, dir.path().into()).await?;
        assert_eq!(recovered.buffered_count(), 2);
        Ok(())
    }
    #[test]
    fn payload_is_kept_once_and_unchanged() {
        for bytes in [&b""[..], b"text", "ti\u{1ebf}ng".as_bytes(), b"\xff\0a"] {
            let mut entry = entry("old");
            entry.set_payload(bytes.to_vec());
            assert_eq!(entry.payload(), bytes);
            let binary = std::str::from_utf8(bytes).is_err();
            assert_eq!(!entry.message_bytes.is_empty(), binary);
        }
    }
    #[tokio::test]
    async fn enqueue_waits_behind_a_journal_and_then_takes_records_directly() -> Result<()> {
        let dir = tempdir()?;
        let sink = primary(true, usize::MAX);
        let failing = BufferStore::new(sink.clone(), 2, 10, dir.path().into()).await?;
        failing.append(&[entry("1")]).await?;
        drop(failing);
        sink.down.store(false, Ordering::Relaxed);
        let queue = Arc::new(crate::queue::QueuedStore::new(
            sink.clone(),
            crate::queue::Options {
                target: 1,
                interval: Duration::from_secs(600),
                pause_replay_bytes: None,
                must_succeed: true,
                quiet: false,
            },
        ));
        let buffer = BufferStore::new(queue, 2, 10, dir.path().into()).await?;
        let refused = buffer.enqueue(vec![entry("2")]).unwrap_err();
        assert_eq!(refused, [entry("2")]);
        buffer.append(&refused).await?;
        buffer.try_flush().await?;
        assert!(buffer.enqueue(vec![entry("3"), entry("4")]).is_ok());
        assert!(buffer.drain().await.is_empty());
        let seen: Vec<_> = sink
            .records
            .lock()
            .iter()
            .map(|e| e.message.clone())
            .collect();
        assert_eq!(seen, ["1", "2", "3", "4"]);
        Ok(())
    }
    #[tokio::test]
    async fn corrupt_or_legacy_spools_fail_startup_without_deletion() -> Result<()> {
        let dir = tempdir()?;
        let file = dir.path().join("spill_old.log");
        fs::write(&file, "old TSV").await?;
        assert!(BufferStore::new(primary(true, 0), 2, 10, dir.path().into())
            .await
            .is_err());
        assert!(file.exists());
        fs::remove_file(file).await?;
        fs::write(dir.path().join("spill_bad.json"), "{broken").await?;
        assert!(BufferStore::new(primary(true, 0), 2, 10, dir.path().into())
            .await
            .is_err());
        Ok(())
    }
    #[tokio::test]
    async fn file_rotation_is_unique_bounded_and_does_not_remove_unrelated_logs() -> Result<()> {
        let dir = tempdir()?;
        fs::write(dir.path().join("unrelated.log"), "keep").await?;
        let store = Arc::new(
            FileStore::new(&StoreConfig::File {
                path: dir.path().into(),
                max_file_size: 64,
                max_files: 3,
            })
            .await?,
        );
        for _ in 0..20 {
            assert_eq!(store.append(&[entry("line\nwith\ttabs")]).await?, 1);
        }
        let paths = std::fs::read_dir(dir.path())?
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name()
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with("scribe_")
            })
            .collect::<Vec<_>>();
        assert_eq!(paths.len(), 3);
        assert!(dir.path().join("unrelated.log").exists());
        for p in paths {
            let text = fs::read_to_string(p).await?;
            assert_eq!(text.lines().count(), 1);
            assert!(text.contains("line\\nwith\\ttabs"));
            assert!(text.contains("source"));
        }
        Ok(())
    }
    #[test]
    fn tsv_keeps_utf8_payloads_readable_and_escapes_other_bytes() {
        let line = |bytes: &[u8]| {
            Entry {
                category: "c".into(),
                message: String::new(),
                message_bytes: bytes.into(),
                metadata: HashMap::new(),
                timestamp_ms: 1,
            }
            .line()
        };
        assert_eq!(line(b"GET /api 200"), "1\tc\tGET /api 200\t{}\n");
        assert_eq!(line("xin chào".as_bytes()), "1\tc\txin chào\t{}\n");
        // A literal backslash sequence and an escaped raw byte stay distinguishable.
        assert_eq!(line(b"\\xff\xff\t"), "1\tc\t\\\\xff\\xff\\t\t{}\n");
    }
    #[tokio::test]
    async fn concurrent_file_appends_do_not_interleave_records() -> Result<()> {
        let dir = tempdir()?;
        let store = Arc::new(
            FileStore::new(&StoreConfig::File {
                path: dir.path().into(),
                max_file_size: 1024 * 1024,
                max_files: 3,
            })
            .await?,
        );
        let mut tasks = tokio::task::JoinSet::new();
        for n in 0..32 {
            let store = store.clone();
            tasks.spawn(async move { store.append(&[entry(&format!("record-{n}"))]).await });
        }
        while let Some(result) = tasks.join_next().await {
            assert_eq!(result??, 1);
        }
        let path = std::fs::read_dir(dir.path())?
            .map(|e| e.unwrap().path())
            .find(|p| p.extension().is_some_and(|s| s == "log"))
            .unwrap();
        assert_eq!(fs::read_to_string(path).await?.lines().count(), 32);
        Ok(())
    }
}
