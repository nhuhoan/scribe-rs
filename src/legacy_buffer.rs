//! Original Scribe secondary-file framing, with atomic partial-replay checkpoints.
use crate::{
    config::{RetryConfig, StoreConfig},
    legacy_file::LegacyFileConfig,
    store::{build_store, Entry, Store},
};
use anyhow::{bail, Context, Result};
use async_trait::async_trait;
use std::{
    collections::VecDeque,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    fs::{self, File, OpenOptions},
    io::AsyncWriteExt,
    sync::Mutex,
};

#[derive(Debug, Clone, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    pub secondary: LegacyFileConfig,
    pub category: String,
    pub max_entries: usize,
    pub flush_streaming: bool,
    pub bypass_ratio: f64,
    pub send_buffer: bool,
    pub retry: RetryConfig,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            secondary: LegacyFileConfig::default(),
            category: "default".into(),
            max_entries: 100000,
            flush_streaming: false,
            bypass_ratio: 0.75,
            send_buffer: true,
            retry: RetryConfig::default(),
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<()> {
        self.secondary.validate()?;
        self.retry.validate()?;
        if !self.bypass_ratio.is_finite() || !(0.0..=1.0).contains(&self.bypass_ratio) {
            bail!("bypass_maxqsize_ratio must be between 0 and 1");
        }
        Ok(())
    }
}
struct State {
    files: VecDeque<PathBuf>,
    next: Instant,
    retry_secs: u64,
    dirty: bool,
}
pub struct LegacyBuffer {
    primary: Arc<dyn Store>,
    options: Options,
    state: Mutex<State>,
    _lock: std::fs::File,
    pending: AtomicU64,
    bytes: AtomicU64,
    written: AtomicU64,
    errors: AtomicU64,
}
impl LegacyBuffer {
    pub async fn new(primary: &StoreConfig, options: Options) -> Result<Self> {
        options.validate()?;
        fs::create_dir_all(&options.secondary.path).await?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(
                options
                    .secondary
                    .path
                    .join(format!(".{}.buffer.lock", options.secondary.base_filename)),
            )?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        let (files, count, bytes) = scan(&options).await?;
        Ok(Self {
            primary: build_store(primary).await?,
            options,
            state: Mutex::new(State {
                files,
                next: Instant::now(),
                retry_secs: 0,
                dirty: false,
            }),
            _lock: lock,
            pending: AtomicU64::new(count),
            bytes: AtomicU64::new(bytes),
            written: AtomicU64::new(0),
            errors: AtomicU64::new(0),
        })
    }
    async fn reconcile(&self, state: &mut State) -> Result<()> {
        if state.dirty {
            let (files, count, bytes) = scan(&self.options).await?;
            state.files = files;
            self.pending.store(count, Ordering::Relaxed);
            self.bytes.store(bytes, Ordering::Relaxed);
            state.dirty = false;
        }
        Ok(())
    }
    fn retry(&self, state: &mut State, success: bool) {
        let p = &self.options.retry;
        let old = state.retry_secs.max(p.min_secs);
        let secs = if p.adaptive {
            if success {
                old.saturating_sub(2).max(p.min_secs)
            } else {
                old.saturating_mul(1414).div_ceil(1000).min(p.max_secs)
            }
        } else {
            p.interval_secs
        };
        let jitter = if p.jitter_secs == 0 {
            0
        } else {
            rand::random::<u64>() % (p.jitter_secs + 1)
        };
        state.retry_secs = secs;
        state.next = Instant::now() + Duration::from_secs(secs + jitter);
    }
    async fn journal(&self, state: &mut State, entries: &[Entry]) -> Result<usize> {
        let mut accepted = 0;
        for entry in entries {
            if self.options.max_entries > 0
                && self.pending.load(Ordering::Relaxed) >= self.options.max_entries as u64
            {
                break;
            }
            let data = encode(
                std::slice::from_ref(entry),
                self.options.secondary.write_category,
            )?;
            let path = if let Some(last) = state.files.back() {
                let size = fs::metadata(last).await?.len();
                if self.options.secondary.max_size == 0
                    || size == 0
                    || size + data.len() as u64 <= self.options.secondary.max_size
                {
                    last.clone()
                } else {
                    next_file(&self.options, &state.files)?
                }
            } else {
                next_file(&self.options, &state.files)?
            };
            let old = fs::metadata(&path).await.map(|m| m.len()).unwrap_or(0);
            let result = async {
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .await?;
                if let Err(e) = async {
                    file.write_all(&data).await?;
                    file.sync_all().await
                }
                .await
                {
                    let _ = file.set_len(old).await;
                    return Err(anyhow::anyhow!(e));
                }
                sync_dir(&self.options.secondary.path).await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(e) = result {
                state.dirty = true;
                if accepted == 0 {
                    return Err(e);
                }
                break;
            }
            if state.files.back() != Some(&path) {
                state.files.push_back(path);
            }
            self.pending.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
            accepted += 1;
        }
        Ok(accepted)
    }
    async fn replay(&self, state: &mut State) -> Result<()> {
        if !self.options.send_buffer || Instant::now() < state.next {
            return Ok(());
        }
        for _ in 0..self.options.retry.max_batches {
            let Some(path) = state.files.front().cloned() else {
                break;
            };
            let old = fs::read(&path).await?;
            let entries = decode(&old, &self.options)?;
            let n = match self.primary.append(&entries).await {
                Ok(n) if n <= entries.len() => n,
                Ok(_) => bail!("invalid primary ACK"),
                Err(e) => {
                    self.errors.fetch_add(1, Ordering::Relaxed);
                    self.retry(state, false);
                    return Err(e);
                }
            };
            if n == 0 {
                self.retry(state, false);
                break;
            }
            state.dirty = true;
            let remaining = encode(&entries[n..], self.options.secondary.write_category)?;
            if n == entries.len() {
                fs::remove_file(&path).await?;
                sync_dir(&self.options.secondary.path).await?;
                state.files.pop_front();
            } else {
                let temp = path.with_extension("replay.pending");
                let mut f = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .open(&temp)
                    .await?;
                f.write_all(&remaining).await?;
                f.sync_all().await?;
                fs::rename(temp, &path).await?;
                sync_dir(&self.options.secondary.path).await?;
            }
            self.pending.fetch_sub(n as u64, Ordering::Relaxed);
            self.bytes
                .fetch_sub((old.len() - remaining.len()) as u64, Ordering::Relaxed);
            self.written.fetch_add(n as u64, Ordering::Relaxed);
            state.dirty = false;
            self.retry(state, true);
        }
        Ok(())
    }
}
#[async_trait]
impl Store for LegacyBuffer {
    fn counters(&self) -> std::collections::HashMap<String, u64> {
        let mut c = self.primary.counters();
        *c.entry("retries".into()).or_default() += self.errors.load(Ordering::Relaxed);
        c
    }
    fn pending(&self) -> u64 {
        self.pending.load(Ordering::Relaxed) + self.primary.pending()
    }
    fn pending_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed) + self.primary.pending_bytes()
    }
    fn written(&self) -> u64 {
        self.written.load(Ordering::Relaxed)
    }
    async fn maintenance(&self) -> Result<()> {
        let primary = self.primary.maintenance().await;
        let mut state = self.state.lock().await;
        self.reconcile(&mut state).await?;
        self.replay(&mut state).await?;
        primary
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut state = self.state.lock().await;
        self.reconcile(&mut state).await?;
        let bypass = self.options.max_entries > 0
            && (self.pending.load(Ordering::Relaxed) as f64
                >= self.options.max_entries as f64 * self.options.bypass_ratio);
        let mut accepted = 0;
        if state.files.is_empty() || self.options.flush_streaming || bypass {
            match self.primary.append(entries).await {
                Ok(n) if n <= entries.len() => {
                    accepted = n;
                    self.written.fetch_add(n as u64, Ordering::Relaxed);
                }
                _ => {
                    self.errors.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        match self.journal(&mut state, &entries[accepted..]).await {
            Ok(n) => Ok(accepted + n),
            Err(e) if accepted == 0 => Err(e),
            Err(e) => {
                tracing::warn!(error=%e,"partial secondary write");
                Ok(accepted)
            }
        }
    }
}
pub fn decode(bytes: &[u8], options: &Options) -> Result<Vec<Entry>> {
    let mut cursor = 0;
    let mut entries = Vec::new();
    fn frame<'a>(bytes: &'a [u8], cursor: &mut usize) -> Result<&'a [u8]> {
        if bytes.len() - *cursor < 4 {
            bail!("truncated Scribe buffer header at {}", *cursor);
        }
        let size = u32::from_le_bytes(bytes[*cursor..*cursor + 4].try_into()?) as usize;
        *cursor += 4;
        if size == 0 || size > bytes.len() - *cursor {
            bail!("invalid Scribe buffer frame at {}", *cursor - 4);
        }
        let data = &bytes[*cursor..*cursor + size];
        *cursor += size;
        Ok(data)
    }
    while cursor < bytes.len() {
        let category = if options.secondary.write_category {
            {
                let raw = frame(bytes, &mut cursor)?;
                String::from_utf8(raw.strip_suffix(b"\n").unwrap_or(raw).to_vec())
            }
            .context("buffer category UTF8")?
        } else {
            options.category.clone()
        };
        let payload = frame(bytes, &mut cursor)?.to_vec();
        entries.push(Entry {
            category,
            message: String::from_utf8_lossy(&payload).into_owned(),
            message_bytes: payload,
            metadata: Default::default(),
            timestamp_ms: 0,
        });
    }
    Ok(entries)
}
fn encode(entries: &[Entry], category: bool) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    for e in entries {
        if category {
            let s = format!("{}\n", e.category);
            bytes.extend_from_slice(&u32::try_from(s.len())?.to_le_bytes());
            bytes.extend_from_slice(s.as_bytes());
        }
        if e.payload().is_empty() {
            bail!(
                "original Scribe buffer cannot encode an empty message without a length sentinel"
            );
        }
        bytes.extend_from_slice(&u32::try_from(e.payload().len())?.to_le_bytes());
        bytes.extend_from_slice(e.payload());
    }
    Ok(bytes)
}
fn next_file(options: &Options, files: &VecDeque<PathBuf>) -> Result<PathBuf> {
    let suffix = files
        .back()
        .and_then(|p| {
            p.file_name()?
                .to_str()?
                .rsplit('_')
                .next()?
                .parse::<u64>()
                .ok()
        })
        .map_or(Ok(0), |n| {
            n.checked_add(1).context("buffer suffix overflow")
        })?;
    Ok(options
        .secondary
        .path
        .join(format!("{}_{suffix:05}", options.secondary.base_filename)))
}
async fn scan(options: &Options) -> Result<(VecDeque<PathBuf>, u64, u64)> {
    let mut rd = fs::read_dir(&options.secondary.path).await?;
    let mut files = Vec::new();
    let mut count = 0;
    let mut bytes = 0;
    while let Some(e) = rd.next_entry().await? {
        if e.file_type().await?.is_file()
            && e.file_name()
                .to_str()
                .is_some_and(|s| crate::hdfs_layout::owned(&options.secondary, s))
        {
            let data = fs::read(e.path()).await?;
            let decoded = decode(&data, options)?;
            if decoded.is_empty() {
                continue;
            }
            count += decoded.len() as u64;
            bytes += data.len() as u64;
            files.push(e.path());
        }
    }
    files.sort_by_key(|p| {
        p.file_name()
            .and_then(|s| s.to_str())
            .and_then(|s| s.rsplit('_').next())
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0)
    });
    Ok((files.into(), count, bytes))
}
async fn sync_dir(path: &Path) -> Result<()> {
    File::open(path).await?.sync_all().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn e(message: &[u8]) -> Entry {
        Entry {
            category: "access".into(),
            message: String::from_utf8_lossy(message).into_owned(),
            message_bytes: message.into(),
            metadata: Default::default(),
            timestamp_ms: 0,
        }
    }
    #[tokio::test]
    async fn old_secondary_replays_in_place_and_partial_ack_checkpoints_suffix() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let secondary = LegacyFileConfig {
            path: dir.path().join("spool"),
            base_filename: "access".into(),
            max_size: 16,
            ..Default::default()
        };
        fs::create_dir_all(&secondary.path).await?;
        let path = secondary.path.join("access_00000");
        fs::write(&path, encode(&[e(b"old"), e(b"\xff\x00payload")], false)?).await?;
        let options = Options {
            secondary: secondary.clone(),
            category: "access".into(),
            retry: RetryConfig {
                interval_secs: 0,
                ..Default::default()
            },
            ..Default::default()
        };
        let primary = StoreConfig::LegacyFile {
            options: LegacyFileConfig {
                path: dir.path().join("output"),
                base_filename: "access".into(),
                add_newlines: true,
                ..Default::default()
            },
        };
        let store = LegacyBuffer::new(&primary, options).await?;
        assert_eq!(store.pending(), 2);
        store.maintenance().await?;
        assert_eq!(store.pending(), 0);
        assert!(!path.exists());
        assert_eq!(
            fs::read(dir.path().join("output/access_00000")).await?,
            b"old\n\xff\x00payload\n"
        );
        Ok(())
    }
    #[test]
    fn category_frames_are_little_endian_and_binary_payloads_survive() -> Result<()> {
        let options = Options {
            secondary: LegacyFileConfig {
                write_category: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let encoded = encode(&[e(b"\xffbinary")], true)?;
        assert_eq!(&encoded[..4], &7u32.to_le_bytes());
        let decoded = decode(&encoded, &options)?;
        assert_eq!(decoded[0].category, "access");
        assert_eq!(decoded[0].payload(), b"\xffbinary");
        assert!(decode(&encoded[..encoded.len() - 1], &options).is_err());
        Ok(())
    }
    #[tokio::test]
    async fn failed_primary_uses_original_secondary_and_recovers_after_restart() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let blocked = dir.path().join("blocked");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        drop(listener);
        let down = StoreConfig::ThriftNetwork {
            servers: vec![addr.to_string()],
            timeout_secs: 1,
            options: Default::default(),
        };
        let options = Options {
            secondary: LegacyFileConfig {
                path: blocked.clone(),
                base_filename: "access".into(),
                max_size: 8,
                ..Default::default()
            },
            category: "access".into(),
            max_entries: 2,
            bypass_ratio: 1.0,
            ..Default::default()
        };
        let store = LegacyBuffer::new(&down, options.clone()).await?;
        assert_eq!(store.append(&[e(b"one"), e(b"two"), e(b"three")]).await?, 2);
        assert_eq!(store.pending(), 2);
        drop(store);
        let primary = StoreConfig::Null;
        let recovered = LegacyBuffer::new(&primary, options).await?;
        assert_eq!(recovered.pending(), 2);
        recovered.maintenance().await?;
        assert_eq!(recovered.pending(), 0);
        Ok(())
    }
}

#[cfg(test)]
mod partial_tests {
    use super::*;
    struct One;
    #[async_trait]
    impl Store for One {
        async fn append(&self, entries: &[Entry]) -> Result<usize> {
            Ok(entries.len().min(1))
        }
    }
    #[tokio::test]
    async fn partial_replay_rewrites_only_unaccepted_original_frames() -> Result<()> {
        let root = tempfile::tempdir()?;
        let options = Options {
            secondary: LegacyFileConfig {
                path: root.path().into(),
                base_filename: "partial".into(),
                ..Default::default()
            },
            category: "access".into(),
            retry: RetryConfig {
                max_batches: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let make = |text: &str| Entry {
            category: "access".into(),
            message: text.into(),
            message_bytes: Vec::new(),
            metadata: Default::default(),
            timestamp_ms: 0,
        };
        let file = root.path().join("partial_00000");
        fs::write(&file, encode(&[make("one"), make("two")], false)?).await?;
        let mut store = LegacyBuffer::new(&StoreConfig::Null, options.clone()).await?;
        store.primary = Arc::new(One);
        store.maintenance().await?;
        assert_eq!(store.pending(), 1);
        let remaining = decode(&fs::read(&file).await?, &options)?;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].payload(), b"two");
        store.maintenance().await?;
        assert_eq!(store.pending(), 0);
        assert!(!file.exists());
        Ok(())
    }
}
