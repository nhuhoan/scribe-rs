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
                self.message_bytes
                    .iter()
                    .map(|b| format!("\\x{b:02x}"))
                    .collect()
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
    async fn maintenance(&self) -> Result<()> {
        Ok(())
    }
    fn pending(&self) -> u64 {
        0
    }
    fn pending_bytes(&self) -> u64 {
        0
    }
    fn counters(&self) -> HashMap<String, u64> {
        HashMap::new()
    }
    fn written(&self) -> u64 {
        0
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
            let mut config = ClientTlsConfig::new();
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
}
struct BufferState {
    pending: VecDeque<SpoolBatch>,
    count: usize,
    dirty: bool,
    next_retry: std::time::Instant,
    retry_secs: u64,
}
/// Failed writes are journaled before ACK. Only a bounded batch is loaded into RAM.
/// Successful replay deletes its journal; a crash before deletion can cause duplicates.
pub struct BufferStore {
    primary: Arc<dyn Store>,
    _lock: std::fs::File,
    state: Mutex<BufferState>,
    chunk_size: usize,
    max_total: usize,
    spill_dir: PathBuf,
    buffered: AtomicU64,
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
            chunk_size: max_memory.clamp(1, 256),
            max_total,
            spill_dir,
            buffered: AtomicU64::new(count as u64),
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
            let entries: Vec<Entry> = serde_json::from_slice(&fs::read(&path).await?)
                .with_context(|| format!("invalid spool {}", path.display()))?;
            if entries.is_empty() {
                bail!("empty spool {}", path.display());
            }
            count += entries.len();
            pending.push_back(SpoolBatch {
                path,
                count: entries.len(),
            });
        }
        Ok((pending, count))
    }
    async fn reconcile(&self, state: &mut BufferState) -> Result<()> {
        if state.dirty {
            let (pending, count) = Self::scan(&self.spill_dir).await?;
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
        if self.primary.written() > 0 {
            self.primary.written()
        } else {
            self.flushed.load(Ordering::Relaxed)
        }
    }
    fn retry_later(&self, state: &mut BufferState, success: bool) {
        let policy = &self.retry;
        let interval = if policy.adaptive {
            let old = state.retry_secs.max(policy.min_secs);
            if success {
                old.saturating_sub(2).max(policy.min_secs)
            } else {
                old.saturating_mul(1414).div_ceil(1000).min(policy.max_secs)
            }
        } else {
            policy.interval_secs
        };
        state.retry_secs = interval;
        let jitter = if policy.jitter_secs > 0 {
            rand::random::<u64>() % (policy.jitter_secs + 1)
        } else {
            0
        };
        state.next_retry =
            std::time::Instant::now() + Duration::from_secs(interval.saturating_add(jitter));
    }
    pub async fn try_flush(&self) -> Result<usize> {
        self.primary.maintenance().await?;
        let mut state = self.state.lock().await;
        self.reconcile(&mut state).await?;
        let mut flushed = 0;
        if std::time::Instant::now() < state.next_retry {
            return Ok(0);
        }
        // Bound one flush pass; do not monopolize a recovered destination.
        for _ in 0..self.retry.max_batches {
            let Some(front) = state.pending.front() else {
                state.dirty = false;
                break;
            };
            let path = front.path.clone();
            let entries: Vec<Entry> = serde_json::from_slice(&fs::read(&path).await?)?;
            self.replay_attempts.fetch_add(1, Ordering::Relaxed);
            let n = match self.primary.append(&entries).await {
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
                state.dirty = false;
                break;
            }
            state.dirty = true;
            if n == entries.len() {
                fs::remove_file(&path).await?;
                sync_directory(&self.spill_dir).await?;
                state.pending.pop_front();
            } else {
                atomic_json(&path, &entries[n..]).await?;
                state.pending.front_mut().expect("front exists").count -= n;
            }
            state.count -= n;
            state.dirty = false;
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
        self.primary.pending_bytes()
            + self.state.try_lock().map_or(0, |s| {
                s.pending
                    .iter()
                    .filter_map(|b| std::fs::metadata(&b.path).ok().map(|m| m.len()))
                    .sum()
            })
    }
    fn written(&self) -> u64 {
        self.flushed_count()
    }
    async fn maintenance(&self) -> Result<()> {
        self.try_flush().await?;
        Ok(())
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut state = self.state.lock().await;
        self.reconcile(&mut state).await?;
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
        let available = self.max_total.saturating_sub(state.count);
        let queue_end = entries.len().min(accepted.saturating_add(available));
        for chunk in entries[accepted..queue_end].chunks(self.chunk_size) {
            let path = self.spill_dir.join(unique_name("spill", "json"));
            state.dirty = true;
            if let Err(e) = atomic_json(&path, chunk).await {
                warn!(error = %e, "spool write failed; records not acknowledged");
                break;
            }
            state.pending.push_back(SpoolBatch {
                path,
                count: chunk.len(),
            });
            state.count += chunk.len();
            state.dirty = false;
            self.buffered
                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
            accepted += chunk.len();
            self.requeues
                .fetch_add(chunk.len() as u64, Ordering::Relaxed);
        }
        let rejected = entries.len() - accepted;
        self.dropped.fetch_add(rejected as u64, Ordering::Relaxed);

        Ok(accepted)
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
async fn atomic_json(path: &Path, entries: &[Entry]) -> Result<()> {
    let temp = path.with_extension(unique_name("tmp", "pending"));
    let result = async {
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp)
            .await?;
        f.write_all(&serde_json::to_vec(entries)?).await?;
        f.sync_all().await?;
        fs::rename(&temp, path).await?;
        sync_directory(path.parent().context("spool parent missing")?).await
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
                Arc::new(crate::legacy_file::LegacyFileStore::new(options.clone()).await?)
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
