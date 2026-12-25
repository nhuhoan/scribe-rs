//! Additional Scribe store implementations. Composite stores return accepted prefixes.
use crate::config::StoreConfig;
use crate::store::{build_store, Entry, Store};
use anyhow::{bail, Result};
use async_trait::async_trait;
use reqwest::Client;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

/// WebHDFS appends batches to one file until max_size. A lost response is ambiguous;
/// the outer journal retries at least once. No fallback CREATE after failed APPEND.
pub fn hdfs_bytes(entry: &Entry, newlines: bool, category: bool) -> Vec<u8> {
    let mut bytes = Vec::new();
    if category {
        bytes.extend_from_slice(entry.category.as_bytes());
        bytes.push(b'\n');
    }
    bytes.extend_from_slice(entry.payload());
    if newlines {
        bytes.push(b'\n');
    }
    bytes
}
pub struct HdfsStore {
    client: Client,
    endpoint: reqwest::Url,
    path: String,
    max_size: u64,
    max_files: usize,
    add_newlines: bool,
    write_category: bool,
    serial: Mutex<()>,
    legacy: Option<crate::legacy_file::LegacyFileConfig>,
    remote: Mutex<Option<crate::hdfs_layout::RemoteFile>>,
    /// Modern output file still below max_size: (name, size).
    open: Mutex<Option<(String, u64)>>,
}
impl HdfsStore {
    pub fn new(
        url: String,
        path: String,
        max_size: u64,
        max_files: usize,
        add_newlines: bool,
        write_category: bool,
        legacy: Option<crate::legacy_file::LegacyFileConfig>,
    ) -> Result<Self> {
        Ok(Self {
            client: Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(std::time::Duration::from_secs(30))
                .build()?,
            endpoint: reqwest::Url::parse(&url)?,
            path,
            max_size,
            max_files,
            add_newlines,
            write_category,
            serial: Mutex::new(()),
            legacy,
            remote: Mutex::new(None),
            open: Mutex::new(None),
        })
    }
    fn url(&self, name: &str, op: &str) -> reqwest::Url {
        let mut url = self.endpoint.clone();
        url.set_path(&format!(
            "/webhdfs/v1/{}/{}",
            self.path.trim_matches('/'),
            name
        ));
        url.query_pairs_mut().append_pair("op", op);
        url
    }
    async fn append_remote(&self, name: &str, bytes: Vec<u8>, exists: bool) -> Result<()> {
        let mut url = self.url(name, if exists { "APPEND" } else { "CREATE" });
        if !exists {
            url.query_pairs_mut().append_pair("overwrite", "false");
        }
        let request = if exists {
            self.client.post(url.clone())
        } else {
            self.client.put(url.clone())
        };
        let response = request.send().await?.error_for_status()?;
        if response.status() != reqwest::StatusCode::TEMPORARY_REDIRECT {
            bail!("WebHDFS did not redirect");
        }
        let target = url.join(
            response
                .headers()
                .get(reqwest::header::LOCATION)
                .ok_or_else(|| anyhow::anyhow!("missing Location"))?
                .to_str()?,
        )?;
        if !matches!(target.scheme(), "http" | "https") {
            bail!("invalid DataNode URL");
        }
        let request = if exists {
            self.client.post(target)
        } else {
            self.client.put(target)
        };
        let status = request
            .body(bytes)
            .send()
            .await?
            .error_for_status()?
            .status();
        if status
            != if exists {
                reqwest::StatusCode::OK
            } else {
                reqwest::StatusCode::CREATED
            }
        {
            bail!("DataNode did not confirm write: {status}");
        }
        Ok(())
    }
    async fn write_legacy(
        &self,
        bytes: Vec<u8>,
        events: u64,
        cfg: &crate::legacy_file::LegacyFileConfig,
    ) -> Result<()> {
        let result: serde_json::Value = self
            .client
            .put(self.url("", "MKDIRS"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if result["boolean"] != true {
            bail!("WebHDFS MKDIRS failed");
        }
        let listing: serde_json::Value = self
            .client
            .get(self.url("", "LISTSTATUS"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let files: Vec<(String, u64)> = listing["FileStatuses"]["FileStatus"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("invalid LISTSTATUS"))?
            .iter()
            .filter_map(|v| Some((v["pathSuffix"].as_str()?.into(), v["length"].as_u64()?)))
            .collect();
        let mut remote = self.remote.lock().await;
        if remote
            .as_ref()
            .is_none_or(|f| crate::hdfs_layout::due(f, cfg))
        {
            let next = crate::hdfs_layout::select(cfg, &files, remote.is_some());
            if let Some(old) = remote.as_ref() {
                if cfg.write_stats {
                    self.append_remote(
                        "scribe_stats",
                        crate::hdfs_layout::stats(&self.path, old),
                        files.iter().any(|(name, _)| name == "scribe_stats"),
                    )
                    .await?;
                }
                if cfg.write_meta {
                    self.append_remote(
                        &old.name,
                        crate::hdfs_layout::meta(&self.path, &next, cfg.add_newlines),
                        true,
                    )
                    .await?;
                }
            }
            *remote = Some(next);
        }
        let file = remote.as_mut().unwrap();
        let exists = files.iter().any(|(n, _)| n == &file.name);
        let len = bytes.len();
        self.append_remote(&file.name, bytes, exists).await?;
        file.size += len as u64;
        file.events += events;
        if let Err(e) = self.cleanup().await {
            tracing::warn!(error=%e,"WebHDFS retention failed");
        }
        Ok(())
    }
    async fn write_file(&self, bytes: Vec<u8>, events: u64) -> Result<()> {
        if let Some(cfg) = &self.legacy {
            return self.write_legacy(bytes, events, cfg).await;
        }
        let size = bytes.len() as u64;
        let mut open = self.open.lock().await;
        // Taken before I/O: after an ambiguous failure the retry starts a fresh file.
        if let Some((name, old)) = open.take() {
            if old + size <= self.max_size {
                self.append_remote(&name, bytes, true).await?;
                *open = Some((name, old + size));
                return Ok(());
            }
        }
        let name = format!(
            "scribe_{}_{:020}.log",
            chrono::Utc::now().format("%Y%m%d_%H%M%S_%9f"),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        self.append_remote(&name, bytes, false).await?;
        *open = Some((name, size));
        if let Err(e) = self.cleanup().await {
            tracing::warn!(error = %e, "WebHDFS retention failed after successful write");
        }
        Ok(())
    }
    async fn cleanup(&self) -> Result<()> {
        let value: serde_json::Value = self
            .client
            .get(self.url("", "LISTSTATUS"))
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let statuses = value["FileStatuses"]["FileStatus"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("invalid WebHDFS LISTSTATUS"))?;
        let mut names: Vec<&str> = statuses
            .iter()
            .filter(|v| v["type"] == "FILE")
            .filter_map(|v| v["pathSuffix"].as_str())
            .filter(|s| {
                !s.contains('/')
                    && self.legacy.as_ref().map_or_else(
                        || s.starts_with("scribe_") && s.ends_with(".log"),
                        |cfg| crate::hdfs_layout::owned(cfg, s),
                    )
            })
            .collect();
        names.sort();
        let excess = if self.max_files == 0 {
            0
        } else {
            names.len().saturating_sub(self.max_files)
        };
        for name in names.into_iter().take(excess) {
            let result: serde_json::Value = self
                .client
                .delete(self.url(name, "DELETE"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            if result["boolean"] != true {
                bail!("HDFS retention deletion failed");
            }
        }
        Ok(())
    }
}
#[async_trait]
impl Store for HdfsStore {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let _guard = self.serial.lock().await;
        let mut accepted = 0;
        while accepted < entries.len() {
            let mut data = Vec::new();
            let mut end = accepted;
            while end < entries.len() {
                let line = hdfs_bytes(&entries[end], self.add_newlines, self.write_category);
                if !data.is_empty() && data.len() as u64 + line.len() as u64 > self.max_size {
                    break;
                }
                data.extend_from_slice(&line);
                end += 1;
            }
            if let Err(e) = self.write_file(data, (end - accepted) as u64).await {
                if accepted == 0 {
                    return Err(e);
                }
                break;
            }
            accepted = end;
        }
        Ok(accepted)
    }
}

async fn drain_children(children: Vec<Arc<dyn Store>>) -> Vec<Entry> {
    let mut left = Vec::new();
    for child in children {
        left.extend(child.drain().await);
    }
    left
}
fn child_counters(children: impl IntoIterator<Item = Arc<dyn Store>>) -> HashMap<String, u64> {
    let mut result = HashMap::new();
    for child in children {
        for (key, value) in child.counters() {
            *result.entry(key).or_default() += value;
        }
    }
    result
}
/// Attributes the counters of a store to `category`, unless they already name one.
pub fn labelled(
    category: &str,
    counters: HashMap<String, u64>,
) -> impl Iterator<Item = (String, u64)> + '_ {
    counters.into_iter().map(move |(key, value)| {
        if key.contains('\0') {
            (key, value)
        } else {
            (format!("{category}\0{key}"), value)
        }
    })
}
fn category_counters(children: &HashMap<String, Arc<dyn Store>>) -> HashMap<String, u64> {
    let mut result = HashMap::new();
    for (category, child) in children {
        for (key, value) in labelled(category, child.counters()) {
            *result.entry(key).or_default() += value;
        }
    }
    result
}
async fn maintain_children(children: Vec<Arc<dyn Store>>) -> Result<()> {
    let mut error = None;
    for child in children {
        if let Err(e) = child.maintenance().await {
            tracing::warn!(error=%e,"child maintenance failed");
            error = Some(e);
        }
    }
    if let Some(error) = error {
        return Err(error);
    }
    Ok(())
}
/// Records for one child, with their positions in the batch.
type Group = (Arc<dyn Store>, Vec<usize>, Vec<Entry>);
async fn deliver_groups(groups: Vec<Group>, mut failed: Vec<usize>) -> Vec<usize> {
    for (child, positions, entries) in groups {
        let left = crate::store::deliver(&child, &entries).await;
        failed.extend(left.into_iter().map(|n| positions[n]));
    }
    failed.sort_unstable();
    failed
}
/// append() can only report a prefix, so records delivered after a failed one repeat. Once a
/// child fails, stop at the first failure instead, or a dead child would repeat them forever.
#[derive(Default)]
struct Degraded(std::sync::atomic::AtomicBool);
impl Degraded {
    fn get(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Relaxed)
    }
    fn set(&self, value: bool) {
        self.0.store(value, std::sync::atomic::Ordering::Relaxed)
    }
    fn prefix(&self, failed: Vec<usize>, total: usize) -> usize {
        self.set(!failed.is_empty());
        failed.first().copied().unwrap_or(total)
    }
}
#[derive(Default)]
pub struct NullStore {
    ignored: std::sync::atomic::AtomicU64,
}
#[async_trait]
impl Store for NullStore {
    fn counters(&self) -> HashMap<String, u64> {
        HashMap::from([(
            "ignored".into(),
            self.ignored.load(std::sync::atomic::Ordering::Relaxed),
        )])
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        self.ignored
            .fetch_add(entries.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(entries.len())
    }
}

pub struct MultiStore {
    children: Vec<Arc<dyn Store>>,
    all: bool,
}
impl MultiStore {
    pub async fn new(children: &[StoreConfig], all: bool) -> Result<Self> {
        let mut stores = Vec::new();
        for child in children {
            stores.push(build_store(child).await?);
        }
        Ok(Self {
            children: stores,
            all,
        })
    }
}
#[async_trait]
impl Store for MultiStore {
    fn alert(&self) -> bool {
        self.children.iter().any(|c| c.alert())
    }
    fn overloaded(&self, limit: u64) -> Option<String> {
        self.children.iter().find_map(|c| c.overloaded(limit))
    }
    async fn drain(&self) -> Vec<Entry> {
        drain_children(self.children.clone()).await
    }
    fn counters(&self) -> HashMap<String, u64> {
        child_counters(self.children.clone())
    }
    fn pending(&self) -> u64 {
        self.children.iter().map(|c| c.pending()).sum()
    }
    fn pending_bytes(&self) -> u64 {
        self.children.iter().map(|c| c.pending_bytes()).sum()
    }
    async fn maintenance(&self) -> Result<()> {
        maintain_children(self.children.clone()).await
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        // Each child acknowledges a contiguous prefix, so all = shortest, any = longest.
        // A retry can duplicate writes to children that succeeded before another failed.
        let mut shortest = entries.len();
        let mut longest = 0;
        for child in &self.children {
            let n = match child.append(entries).await {
                Ok(n) if n <= entries.len() => n,
                Ok(_) => 0,
                Err(e) => {
                    tracing::warn!(error = %e, "multi child failed");
                    0
                }
            };
            shortest = shortest.min(n);
            longest = longest.max(n);
        }
        Ok(if self.all { shortest } else { longest })
    }
}

pub struct CategoryStore {
    root: PathBuf,
    max_size: u64,
    max_files: usize,
    thrift: bool,
    children: Mutex<HashMap<String, Arc<dyn Store>>>,
}
impl CategoryStore {
    pub fn new(root: PathBuf, max_size: u64, max_files: usize, thrift: bool) -> Self {
        Self {
            root,
            max_size,
            max_files,
            thrift,
            children: Mutex::new(HashMap::new()),
        }
    }
}
/// Preserve ordinary legacy category names, encode unsafe path bytes deterministically.
pub fn safe_category(category: &str) -> String {
    if !category.starts_with("encoded_")
        && category.len() <= 120
        && !category.is_empty()
        && category != "."
        && category != ".."
        && category
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        return category.into();
    }
    if category.len() > 120 {
        use sha2::{Digest, Sha256};
        return format!("encoded_hash_{:x}", Sha256::digest(category.as_bytes()));
    }
    format!(
        "encoded_{}",
        category
            .as_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    )
}
#[async_trait]
impl Store for CategoryStore {
    fn counters(&self) -> HashMap<String, u64> {
        self.children
            .try_lock()
            .map_or_else(|_| HashMap::new(), |children| category_counters(&children))
    }
    fn pending(&self) -> u64 {
        self.children
            .try_lock()
            .map_or(0, |children| children.values().map(|c| c.pending()).sum())
    }
    fn pending_bytes(&self) -> u64 {
        self.children.try_lock().map_or(0, |children| {
            children.values().map(|c| c.pending_bytes()).sum()
        })
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut accepted = 0;
        // Runs of one category share a write; the ACK remains an ordered prefix.
        for run in entries.chunk_by(|a, b| a.category == b.category) {
            let entry = &run[0];
            let attempt = async {
                let child = {
                    let mut children = self.children.lock().await;
                    if let Some(child) = children.get(&entry.category) {
                        child.clone()
                    } else {
                        if children.len() >= 4096 {
                            return Ok(0);
                        }
                        let path = self.root.join(safe_category(&entry.category));
                        let child: Arc<dyn Store> = if self.thrift {
                            Arc::new(
                                ThriftFileStore::new(
                                    path,
                                    self.max_size,
                                    self.max_files,
                                    16 * 1024 * 1024,
                                )
                                .await?,
                            )
                        } else {
                            Arc::new(
                                crate::store::FileStore::new(&StoreConfig::File {
                                    path,
                                    max_file_size: self.max_size,
                                    max_files: self.max_files,
                                })
                                .await?,
                            )
                        };
                        children.insert(entry.category.clone(), child.clone());
                        child
                    }
                };
                child.append(run).await
            }
            .await;
            match attempt {
                Ok(n) if n == run.len() => accepted += n,
                Ok(n) => {
                    accepted += n.min(run.len());
                    break;
                }
                Err(e) if accepted == 0 => return Err(e),
                Err(_) => break,
            }
        }
        Ok(accepted)
    }
}

struct ThriftCurrent {
    file: tokio::fs::File,
    size: u64,
}
pub struct ThriftFileStore {
    path: PathBuf,
    max_size: u64,
    max_files: usize,
    chunk: usize,
    current: Mutex<Option<ThriftCurrent>>,
    _lock: std::fs::File,
}
impl ThriftFileStore {
    pub async fn new(path: PathBuf, max_size: u64, max_files: usize, chunk: usize) -> Result<Self> {
        tokio::fs::create_dir_all(&path).await?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.join(".scribe.lock"))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        Ok(Self {
            path,
            max_size,
            max_files,
            chunk: if chunk == 0 { 16 * 1024 * 1024 } else { chunk },
            current: Mutex::new(None),
            _lock: lock,
        })
    }
    async fn rotate(&self) -> Result<ThriftCurrent> {
        let name = format!(
            "thrift_{}_{:020}.log",
            chrono::Utc::now().format("%Y%m%d_%H%M%S_%9f"),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let file = tokio::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(self.path.join(name))
            .await?;
        sync_dir(&self.path).await?;
        let mut rd = tokio::fs::read_dir(&self.path).await?;
        let mut files = Vec::new();
        while let Some(e) = rd.next_entry().await? {
            if e.file_name()
                .to_str()
                .is_some_and(|s| s.starts_with("thrift_") && s.ends_with(".log"))
            {
                files.push(e.path());
            }
        }
        files.sort();
        let remove = files.len().saturating_sub(self.max_files);
        for file in files.into_iter().take(remove) {
            tokio::fs::remove_file(file).await?;
        }
        Ok(ThriftCurrent { file, size: 0 })
    }
}
static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
async fn sync_dir(path: &Path) -> Result<()> {
    tokio::fs::File::open(path).await?.sync_all().await?;
    Ok(())
}
#[async_trait]
impl Store for ThriftFileStore {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut current = self.current.lock().await;
        let mut accepted = 0;
        let valid = |payload: &[u8]| {
            !payload.is_empty()
                && payload.len() <= u32::MAX as usize
                && payload.len() + 4 <= self.chunk
        };
        while accepted < entries.len() {
            // TFileTransport writes native-endian uint32 event length, raw payload,
            // zero-padding to prevent events crossing 16 MiB chunk boundaries.
            if !valid(entries[accepted].payload()) {
                break;
            }
            let length = entries[accepted].payload().len() + 4;
            let result = async {
                if current
                    .as_ref()
                    .is_none_or(|f| f.size > 0 && f.size + length as u64 > self.max_size)
                {
                    *current = Some(self.rotate().await?);
                }
                let f = current.as_mut().unwrap();
                let old = f.size;
                let mut bytes = Vec::new();
                let mut n = 0;
                // One durable sync per batch/file, not one per record.
                for entry in &entries[accepted..] {
                    let payload = entry.payload();
                    let size = old + bytes.len() as u64;
                    if !valid(payload)
                        || (size > 0 && size + payload.len() as u64 + 4 > self.max_size)
                    {
                        break;
                    }
                    let remaining = self.chunk - size as usize % self.chunk;
                    if remaining < payload.len() + 4 {
                        bytes.resize(bytes.len() + remaining, 0);
                    }
                    bytes.extend_from_slice(&(payload.len() as u32).to_ne_bytes());
                    bytes.extend_from_slice(payload);
                    n += 1;
                }
                if let Err(e) = async {
                    f.file.write_all(&bytes).await?;
                    f.file.sync_data().await
                }
                .await
                {
                    let _ = f.file.set_len(old).await;
                    *current = None;
                    return Err(anyhow::anyhow!(e));
                }
                f.size += bytes.len() as u64;
                Ok::<_, anyhow::Error>(n)
            }
            .await;
            match result {
                Ok(n) => accepted += n,
                Err(e) if accepted == 0 => return Err(e),
                Err(_) => break,
            }
        }
        Ok(accepted)
    }
}

pub struct BucketStore {
    children: Vec<Arc<dyn Store>>,
    kind: String,
    delimiter: String,
    remove: bool,
    range: u64,
    degraded: Degraded,
}
impl BucketStore {
    pub async fn new(
        path: &Path,
        count: usize,
        kind: String,
        delimiter: String,
        remove: bool,
        max_size: u64,
        max_files: usize,
    ) -> Result<Self> {
        let mut children = Vec::new();
        for n in 0..=count {
            children.push(
                build_store(&StoreConfig::File {
                    path: path.join(format!("bucket{n:03}")),
                    max_file_size: max_size,
                    max_files,
                })
                .await?,
            );
        }
        Ok(Self {
            children,
            kind,
            delimiter,
            remove,
            range: 0,
            degraded: Degraded::default(),
        })
    }
    pub async fn from_configs(
        configs: &[StoreConfig],
        kind: String,
        delimiter: String,
        remove: bool,
        range: u64,
    ) -> Result<Self> {
        let mut children = Vec::new();
        for cfg in configs {
            children.push(build_store(cfg).await?);
        }
        Ok(Self {
            children,
            kind,
            delimiter,
            remove,
            range,
            degraded: Degraded::default(),
        })
    }
    fn bucket(&self, message: &[u8]) -> usize {
        let count = self.children.len() - 1;
        if self.kind == "random" {
            return rand::random::<u64>() as usize % count + 1;
        }
        let number = |bytes: &[u8]| -> u64 {
            // atol semantics: optional sign, saturating, negative values wrap to unsigned.
            let key = String::from_utf8_lossy(bytes);
            let key = key.trim_start();
            let (negative, digits) = match key.as_bytes().first() {
                Some(b'-') => (true, &key[1..]),
                Some(b'+') => (false, &key[1..]),
                _ => (false, key),
            };
            let digits = digits.split(|c: char| !c.is_ascii_digit()).next().unwrap();
            let value = if digits.is_empty() {
                0
            } else {
                digits.parse::<i64>().unwrap_or(i64::MAX)
            };
            (if negative { -value } else { value }) as u64
        };
        // strtoul semantics: a larger range than atol.
        let unsigned = |bytes: &[u8]| -> u64 {
            let key = String::from_utf8_lossy(bytes);
            let digits = key.trim_start().trim_start_matches('+');
            let digits = digits.split(|c: char| !c.is_ascii_digit()).next().unwrap();
            match digits.parse::<u64>() {
                Ok(value) => value,
                Err(_) if digits.is_empty() => number(bytes),
                Err(_) => u64::MAX,
            }
        };
        if self.kind == "context_log" {
            let key = message.split(|b| *b == 1).nth(3).map(unsigned).unwrap_or(0) as u32;
            return if key == 0 {
                0
            } else {
                key as usize % count + 1
            };
        }
        let delimiter = self.delimiter.as_bytes();
        let Some(end) = message
            .windows(delimiter.len())
            .position(|window| window == delimiter)
        else {
            return 0;
        };
        // A C string: it ends at the first NUL.
        let key = message[..end].split(|b| *b == 0).next().unwrap();
        if key.is_empty() {
            return 0;
        }
        if self.kind == "key_range" {
            // In floating point like the original, whose rounding decides at range boundaries.
            let position = (number(key) % self.range) as f64 / self.range as f64;
            return (position * count as f64) as usize + 1;
        }
        if self.kind == "key_modulo" {
            return (number(key) % count as u64) as usize + 1;
        }
        let hash = key.iter().copied().fold(5381u32, |h, b| {
            h.wrapping_mul(33).wrapping_add(b as i8 as i32 as u32)
        });
        hash as usize % count + 1
    }
}
impl BucketStore {
    /// The bucket of each record, and the record as that bucket stores it.
    fn route(&self, entries: &[Entry]) -> Vec<(usize, Entry)> {
        let mut routed = Vec::with_capacity(entries.len());
        for entry in entries {
            let n = self.bucket(entry.payload());
            let mut entry = entry.clone();
            if self.remove {
                let delimiter = self.delimiter.as_bytes();
                if let Some(end) = entry
                    .payload()
                    .windows(delimiter.len())
                    .position(|w| w == delimiter)
                {
                    let bytes = entry.payload()[end + delimiter.len()..].to_vec();
                    entry.set_payload(bytes);
                }
            }
            routed.push((n, entry));
        }
        routed
    }
}
#[async_trait]
impl Store for BucketStore {
    fn alert(&self) -> bool {
        self.children.iter().any(|c| c.alert())
    }
    fn overloaded(&self, limit: u64) -> Option<String> {
        self.children.iter().find_map(|c| c.overloaded(limit))
    }
    async fn drain(&self) -> Vec<Entry> {
        drain_children(self.children.clone()).await
    }
    fn counters(&self) -> HashMap<String, u64> {
        child_counters(self.children.clone())
    }
    fn pending(&self) -> u64 {
        self.children.iter().map(|c| c.pending()).sum()
    }
    fn pending_bytes(&self) -> u64 {
        self.children.iter().map(|c| c.pending_bytes()).sum()
    }
    async fn maintenance(&self) -> Result<()> {
        maintain_children(self.children.clone()).await
    }
    fn composite(&self) -> bool {
        true
    }
    async fn append_each(&self, entries: &[Entry]) -> Vec<usize> {
        let mut groups: Vec<Group> = self
            .children
            .iter()
            .map(|child| (child.clone(), Vec::new(), Vec::new()))
            .collect();
        for (position, (bucket, entry)) in self.route(entries).into_iter().enumerate() {
            groups[bucket].1.push(position);
            groups[bucket].2.push(entry);
        }
        groups.retain(|group| !group.1.is_empty());
        deliver_groups(groups, Vec::new()).await
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        if !self.degraded.get() {
            let failed = self.append_each(entries).await;
            return Ok(self.degraded.prefix(failed, entries.len()));
        }
        let routed = self.route(entries);
        let mut accepted = 0;
        // Runs for one bucket share a write while the ACK remains an ordered prefix.
        for run in routed.chunk_by(|a, b| a.0 == b.0) {
            let batch: Vec<Entry> = run.iter().map(|(_, e)| e.clone()).collect();
            match self.children[run[0].0].append(&batch).await {
                Ok(n) if n == batch.len() => accepted += n,
                Ok(n) if n < batch.len() => {
                    accepted += n;
                    break;
                }
                _ => break,
            }
        }
        self.degraded.set(accepted < entries.len());
        Ok(accepted)
    }
}

pub struct DynamicStore {
    model: StoreConfig,
    limit: usize,
    /// Never held across I/O, so counters stay accurate while a child is created.
    children: parking_lot::RwLock<HashMap<String, Arc<dyn Store>>>,
    create: Mutex<()>,
    degraded: Degraded,
}
impl DynamicStore {
    pub async fn new(model: StoreConfig, limit: usize) -> Result<Self> {
        let mut children = HashMap::new();
        for root in dynamic_spools(&model) {
            tokio::fs::create_dir_all(&root).await?;
            let mut rd = tokio::fs::read_dir(&root).await?;
            while let Some(file) = rd.next_entry().await? {
                if !file.file_type().await?.is_dir() {
                    continue;
                }
                let manifest = file.path().join("category.json");
                let category: String = if tokio::fs::try_exists(&manifest).await? {
                    serde_json::from_slice(&tokio::fs::read(&manifest).await?)?
                } else if has_legacy_secondary(&model) {
                    // Original Scribe category buffers have no manifest; the directory
                    // and base filename are the category itself. Do not miss old backlog.
                    let category = file
                        .file_name()
                        .into_string()
                        .map_err(|_| anyhow::anyhow!("legacy category directory is not UTF8"))?;
                    if safe_category(&category) != category {
                        bail!("legacy category requires explicit safe path migration: {category}");
                    }
                    let dir = legacy_sub_directory(&model)
                        .map_or_else(|| file.path(), |sub| file.path().join(sub));
                    if !tokio::fs::try_exists(&dir).await? {
                        continue;
                    }
                    let mut data = tokio::fs::read_dir(dir).await?;
                    let mut found = false;
                    while let Some(child) = data.next_entry().await? {
                        if child.file_name().to_str().is_some_and(|n| {
                            n.starts_with(&format!("{category}_"))
                                && n.rsplit('_')
                                    .next()
                                    .is_some_and(|s| s.parse::<u64>().is_ok())
                        }) {
                            found = true;
                            break;
                        }
                    }
                    if !found {
                        continue;
                    }
                    category
                } else {
                    continue;
                };
                if file.file_name() != std::ffi::OsStr::new(&safe_category(&category)) {
                    bail!("category manifest does not match directory");
                }
                if children.contains_key(&category) {
                    continue;
                }
                if children.len() >= limit {
                    bail!("recovered categories exceed max_categories");
                }
                children.insert(
                    category.clone(),
                    build_store(&category_model(&model, &category)).await?,
                );
            }
        }
        Ok(Self {
            model,
            limit,
            children: parking_lot::RwLock::new(children),
            create: Mutex::new(()),
            degraded: Degraded::default(),
        })
    }
}
/// Category copies keep `sub_directory` below the category directory.
fn legacy_sub_directory(model: &StoreConfig) -> Option<String> {
    match model {
        StoreConfig::LegacyBuffer { options, .. } => Some(options.secondary.sub_directory.clone()),
        StoreConfig::Queue { store, .. } | StoreConfig::BestEffort { store, .. } => {
            legacy_sub_directory(store)
        }
        StoreConfig::Multi { stores, .. } => stores.iter().find_map(legacy_sub_directory),
        StoreConfig::BucketTree { buckets, .. } => buckets.iter().find_map(legacy_sub_directory),
        _ => None,
    }
}
fn writes_legacy_files(model: &StoreConfig) -> bool {
    match model {
        StoreConfig::LegacyFile { .. } | StoreConfig::LegacyBuffer { .. } => true,
        StoreConfig::Category { model, .. } => writes_legacy_files(model),
        StoreConfig::Failover {
            primary, secondary, ..
        } => writes_legacy_files(primary) || writes_legacy_files(secondary),
        StoreConfig::Multi { stores, .. }
        | StoreConfig::BucketTree {
            buckets: stores, ..
        } => stores.iter().any(writes_legacy_files),
        _ => false,
    }
}
fn has_legacy_secondary(model: &StoreConfig) -> bool {
    match model {
        StoreConfig::LegacyBuffer { .. } => true,
        StoreConfig::Queue { store, .. }
        | StoreConfig::BestEffort { store, .. }
        | StoreConfig::Shared { store, .. } => has_legacy_secondary(store),
        StoreConfig::Failover {
            primary, secondary, ..
        } => has_legacy_secondary(primary) || has_legacy_secondary(secondary),
        StoreConfig::Multi { stores, .. } => stores.iter().any(has_legacy_secondary),
        StoreConfig::BucketTree { buckets, .. } => buckets.iter().any(has_legacy_secondary),
        _ => false,
    }
}
fn dynamic_spools(model: &StoreConfig) -> Vec<PathBuf> {
    match model {
        StoreConfig::Buffered { spill_dir, .. } => vec![spill_dir.clone()],
        StoreConfig::Queue { store, .. }
        | StoreConfig::BestEffort { store, .. }
        | StoreConfig::Shared { store, .. } => dynamic_spools(store),
        StoreConfig::LegacyBuffer { options, .. } => vec![options.secondary.path.clone()],
        StoreConfig::Failover {
            primary, secondary, ..
        } => [primary, secondary]
            .iter()
            .flat_map(|s| dynamic_spools(s))
            .collect(),
        StoreConfig::Multi { stores, .. } => stores.iter().flat_map(dynamic_spools).collect(),
        StoreConfig::BucketTree { buckets, .. } => {
            buckets.iter().flat_map(dynamic_spools).collect()
        }
        _ => Vec::new(),
    }
}
async fn persist_category(model: &StoreConfig, category: &str) -> Result<()> {
    for root in dynamic_spools(model) {
        let dir = root.join(safe_category(category));
        tokio::fs::create_dir_all(&dir).await?;
        let path = dir.join("category.json");
        let temp = dir.join("category.pending");
        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&temp)
            .await?;
        file.write_all(&serde_json::to_vec(category)?).await?;
        file.sync_all().await?;
        tokio::fs::rename(temp, path).await?;
        sync_dir(&dir).await?;
        sync_dir(&root).await?;
    }
    Ok(())
}
pub fn category_model(model: &StoreConfig, category: &str) -> StoreConfig {
    let mut model = model.clone();
    let safe = safe_category(category);
    match &mut model {
        StoreConfig::LegacyFile { options } => {
            options.path.push(&safe);
            options.base_filename = safe;
        }
        StoreConfig::File { path, .. } | StoreConfig::ThriftFile { path, .. } => path.push(safe),
        StoreConfig::Hdfs { path, legacy, .. } => {
            path.push_str(&format!("/{safe}"));
            if let Some(options) = legacy {
                options.base_filename = safe;
            }
        }
        StoreConfig::LegacyBuffer { primary, options } => {
            **primary = category_model(primary, category);
            options.category = category.into();
            options.secondary.path.push(&safe);
            options.secondary.base_filename = safe;
        }
        StoreConfig::Buffered {
            primary, spill_dir, ..
        } => {
            **primary = category_model(primary, category);
            spill_dir.push(&safe);
        }
        StoreConfig::Queue { store, .. }
        | StoreConfig::BestEffort { store, .. }
        | StoreConfig::Shared { store, .. } => **store = category_model(store, category),
        StoreConfig::Failover {
            primary, secondary, ..
        } => {
            **primary = category_model(primary, category);
            **secondary = category_model(secondary, category);
        }
        // A category store inside a category copy nests both directories in the original.
        StoreConfig::Category { model, .. } if writes_legacy_files(model) => {
            **model = category_model(model, category)
        }
        StoreConfig::ThriftNetwork { options, .. } => {
            if let Some(updater) = &mut options.updater {
                updater.category = category.into();
            }
        }
        StoreConfig::BucketTree { buckets, .. } => {
            for child in buckets {
                *child = category_model(child, category);
            }
        }
        StoreConfig::Multi { stores, .. } => {
            for child in stores {
                *child = category_model(child, category);
            }
        }
        _ => {}
    }
    model
}
impl DynamicStore {
    /// The store of a category, created on first use; None above the category limit.
    async fn child(&self, category: &str) -> Result<Option<Arc<dyn Store>>> {
        let known = self.children.read().get(category).cloned();
        if known.is_some() {
            return Ok(known);
        }
        let _create = self.create.lock().await;
        let known = self.children.read().get(category).cloned();
        if known.is_some() {
            return Ok(known);
        }
        if self.children.read().len() >= self.limit {
            return Ok(None);
        }
        persist_category(&self.model, category).await?;
        let child = build_store(&category_model(&self.model, category)).await?;
        self.children.write().insert(category.into(), child.clone());
        Ok(Some(child))
    }
}
#[async_trait]
impl Store for DynamicStore {
    fn alert(&self) -> bool {
        self.children.read().values().any(|c| c.alert())
    }
    fn overloaded(&self, limit: u64) -> Option<String> {
        self.children.read().iter().find_map(|(name, child)| {
            let inner = child.overloaded(limit)?;
            Some(if inner.is_empty() {
                name.clone()
            } else {
                inner
            })
        })
    }
    fn written(&self) -> Option<u64> {
        // Children share one model, so either all of them report or none does.
        let children = self.children.read();
        children
            .values()
            .filter_map(|c| c.written())
            .reduce(|a, b| a + b)
    }
    async fn drain(&self) -> Vec<Entry> {
        let children: Vec<_> = self.children.read().values().cloned().collect();
        drain_children(children).await
    }
    fn counters(&self) -> HashMap<String, u64> {
        category_counters(&self.children.read())
    }
    fn pending(&self) -> u64 {
        self.children.read().values().map(|c| c.pending()).sum()
    }
    fn pending_bytes(&self) -> u64 {
        self.children
            .read()
            .values()
            .map(|c| c.pending_bytes())
            .sum()
    }
    async fn maintenance(&self) -> Result<()> {
        let children: Vec<_> = self.children.read().values().cloned().collect();
        maintain_children(children).await
    }
    fn composite(&self) -> bool {
        true
    }
    async fn append_each(&self, entries: &[Entry]) -> Vec<usize> {
        let mut order: Vec<&str> = Vec::new();
        let mut positions: HashMap<&str, Vec<usize>> = HashMap::new();
        for (position, entry) in entries.iter().enumerate() {
            let known = positions.entry(&entry.category).or_insert_with(|| {
                order.push(&entry.category);
                Vec::new()
            });
            known.push(position);
        }
        let mut groups = Vec::new();
        let mut failed = Vec::new();
        for category in order {
            let positions = positions.remove(category).unwrap_or_default();
            match self.child(category).await {
                Ok(Some(child)) => {
                    let batch = positions.iter().map(|&n| entries[n].clone()).collect();
                    groups.push((child, positions, batch));
                }
                Ok(None) => failed.extend(positions),
                Err(e) => {
                    tracing::warn!(error = %format!("{e:#}"), category, "category store failed");
                    failed.extend(positions);
                }
            }
        }
        deliver_groups(groups, failed).await
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        if !self.degraded.get() && entries.iter().any(|e| e.category != entries[0].category) {
            let failed = self.append_each(entries).await;
            return Ok(self.degraded.prefix(failed, entries.len()));
        }
        let mut accepted = 0;
        // Runs of one category share a write; the ACK remains an ordered prefix.
        for run in entries.chunk_by(|a, b| a.category == b.category) {
            let attempt = async {
                match self.child(&run[0].category).await? {
                    Some(child) => child.append(run).await,
                    None => Ok(0),
                }
            }
            .await;
            match attempt {
                Ok(n) if n == run.len() => accepted += n,
                Ok(n) => {
                    accepted += n.min(run.len());
                    break;
                }
                Err(e) if accepted == 0 => return Err(e),
                Err(_) => break,
            }
        }
        self.degraded.set(accepted < entries.len());
        Ok(accepted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn entry(cat: &str, msg: &str) -> Entry {
        Entry {
            category: cat.into(),
            message: msg.into(),
            metadata: Default::default(),
            timestamp_ms: 1,
            message_bytes: Vec::new(),
        }
    }
    #[tokio::test]
    async fn multi_fanout_and_category_store_create_expected_payloads() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let model = crate::legacy_file::LegacyFileConfig {
            path: dir.path().join("dynamic"),
            add_newlines: true,
            ..Default::default()
        };
        let cfg = StoreConfig::Multi {
            report_all: true,
            stores: vec![
                StoreConfig::Null,
                StoreConfig::Category {
                    model: Box::new(StoreConfig::LegacyFile { options: model }),
                    max_categories: 2,
                },
            ],
        };
        let store = build_store(&cfg).await?;
        assert_eq!(
            store
                .append(&[entry("access", "one"), entry("error", "two")])
                .await?,
            2
        );
        assert_eq!(
            tokio::fs::read(dir.path().join("dynamic/access/access_00000")).await?,
            b"one\n"
        );
        assert_eq!(
            tokio::fs::read(dir.path().join("dynamic/error/error_00000")).await?,
            b"two\n"
        );
        Ok(())
    }
    #[tokio::test]
    async fn bucket_hash_matches_original_djb2_and_modulo() -> Result<()> {
        let configs = vec![StoreConfig::Null; 6];
        let store =
            BucketStore::from_configs(&configs, "key_hash".into(), ":".into(), false, 0).await?;
        let hash = b"123"
            .iter()
            .fold(5381u32, |h, b| h.wrapping_mul(33).wrapping_add(*b as u32));
        assert_eq!(store.bucket(b"123:payload"), hash as usize % 5 + 1);
        assert_eq!(store.bucket(b"missing"), 0);
        let modulo =
            BucketStore::from_configs(&configs, "key_modulo".into(), ":".into(), false, 0).await?;
        assert_eq!(modulo.bucket(b"123:payload"), 4);
        assert_eq!(modulo.bucket(b"\x00123:payload"), 0);
        let configs = vec![StoreConfig::Null; 101];
        let range =
            BucketStore::from_configs(&configs, "key_range".into(), ":".into(), false, 100).await?;
        assert_eq!(range.bucket(b"28:x"), 29);
        assert_eq!(range.bucket(b"29:x"), 29); // 0.29 * 100 is below 29 in the original.
        Ok(())
    }
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    #[tokio::test]
    async fn dynamic_buffer_backlog_recovers_without_new_client_traffic() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("logs");
        tokio::fs::create_dir_all(&path).await?;
        let cfg = StoreConfig::Category {
            max_categories: 100,
            model: Box::new(StoreConfig::Buffered {
                primary: Box::new(StoreConfig::LegacyFile {
                    options: crate::legacy_file::LegacyFileConfig {
                        path: path.clone(),
                        base_filename: "test".into(),
                        add_newlines: true,
                        ..Default::default()
                    },
                }),
                spill_dir: dir.path().join("spool"),
                max_entries: 100,
                retry: Default::default(),
            }),
        };
        // Create a child first, then break its destination to force durable retry.
        let store = build_store(&cfg).await?;
        let e = Entry {
            category: "access".into(),
            message: "first".into(),
            metadata: Default::default(),
            timestamp_ms: 1,
            message_bytes: Vec::new(),
        };
        assert_eq!(store.append(std::slice::from_ref(&e)).await?, 1);
        drop(store);
        // Block the directory before the next server's lazy child is constructed.
        // Instead use a network primary whose refusal can recover after restart.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        drop(listener);
        let primary = StoreConfig::ThriftNetwork {
            servers: vec![addr.to_string()],
            options: Default::default(),
            timeout_secs: 1,
        };
        let cfg = StoreConfig::Category {
            max_categories: 100,
            model: Box::new(StoreConfig::Buffered {
                primary: Box::new(primary),
                spill_dir: dir.path().join("network-spool"),
                max_entries: 100,
                retry: Default::default(),
            }),
        };
        let store = build_store(&cfg).await?;
        assert_eq!(store.append(std::slice::from_ref(&e)).await?, 1);
        assert_eq!(store.pending(), 1);
        drop(store);
        let recovered = build_store(&cfg).await?;
        assert_eq!(recovered.pending(), 1);
        Ok(())
    }
}

#[cfg(test)]
mod original_secondary_recovery {
    use super::*;
    #[tokio::test]
    async fn discovers_original_category_directories_without_rust_manifest() -> Result<()> {
        let root = tempfile::tempdir()?;
        let secondary = root.path().join("secondary");
        let dir = secondary.join("access");
        tokio::fs::create_dir_all(&dir).await?;
        let mut data = 3u32.to_le_bytes().to_vec();
        data.extend_from_slice(b"old");
        tokio::fs::write(dir.join("access_00000"), data).await?;
        let cfg = StoreConfig::Category {
            max_categories: 10,
            model: Box::new(StoreConfig::LegacyBuffer {
                primary: Box::new(StoreConfig::Null),
                options: crate::legacy_buffer::Options {
                    secondary: crate::legacy_file::LegacyFileConfig {
                        path: secondary,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            }),
        };
        let store = build_store(&cfg).await?;
        assert_eq!(store.pending(), 1);
        store.maintenance().await?;
        assert_eq!(store.pending(), 0);
        Ok(())
    }
}
