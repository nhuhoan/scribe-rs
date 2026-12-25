//! Original Scribe secondary-file framing, with atomic partial-replay checkpoints.
use crate::{
    config::{RetryConfig, StoreConfig},
    legacy_file::LegacyFileConfig,
    store::{build_store, deliver, Entry, Store},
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
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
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
    /// Do not report WARNING while the primary is unreachable.
    pub quiet: bool,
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
            quiet: false,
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
    /// File being replayed without holding the state lock; never append to it.
    replaying: Option<PathBuf>,
    /// Last delivery failed: streaming/bypass must not stall on the destination again.
    failing: bool,
    /// Delivered prefix of `files.front()`: records and bytes. In memory only until
    /// checkpoint(), so a crash repeats it (at-least-once).
    done: (u64, u64),
}
/// One replay request, and how long a pass may run before other work gets its turn.
const MAX_REPLAY_ENTRIES: usize = 4096;
const MAX_REPLAY_BYTES: u64 = 2 * 1024 * 1024;
const MAX_PASS: Duration = Duration::from_secs(5);
pub struct LegacyBuffer {
    primary: Arc<dyn Store>,
    options: Options,
    state: Mutex<State>,
    replay: Mutex<()>,
    _lock: std::fs::File,
    pending: AtomicU64,
    bytes: AtomicU64,
    written: AtomicU64,
    errors: AtomicU64,
    lost: AtomicU64,
    bytes_lost: AtomicU64,
}
impl LegacyBuffer {
    pub async fn new(primary: &StoreConfig, mut options: Options) -> Result<Self> {
        options.secondary = options.secondary.resolve();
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
        let (files, count, bytes, bytes_lost) = scan(&options).await?;
        Ok(Self {
            primary: build_store(primary).await?,
            options,
            state: Mutex::new(State {
                files,
                next: Instant::now(),
                retry_secs: 0,
                dirty: false,
                replaying: None,
                failing: false,
                done: (0, 0),
            }),
            replay: Mutex::new(()),
            _lock: lock,
            pending: AtomicU64::new(count),
            bytes: AtomicU64::new(bytes),
            written: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            lost: AtomicU64::new(0),
            bytes_lost: AtomicU64::new(bytes_lost),
        })
    }
    async fn reconcile(&self, state: &mut State) -> Result<()> {
        if state.dirty {
            let front = state.files.front().cloned();
            let (files, count, bytes, lost) = scan(&self.options).await?;
            state.files = files;
            if state.files.front() != front.as_ref() {
                state.done = (0, 0);
            }
            let (count_done, bytes_done) = state.done;
            self.pending
                .store(count.saturating_sub(count_done), Ordering::Relaxed);
            self.bytes
                .store(bytes.saturating_sub(bytes_done), Ordering::Relaxed);
            self.bytes_lost.fetch_add(lost, Ordering::Relaxed);
            state.dirty = false;
        }
        Ok(())
    }
    fn retry(&self, state: &mut State, success: bool) {
        state.failing = !success;
        let delay = self
            .options
            .retry
            .next_delay(&mut state.retry_secs, success);
        state.next = Instant::now() + Duration::from_secs(delay);
    }
    async fn journal(&self, state: &mut State, entries: &[Entry]) -> Result<usize> {
        let mut accepted = 0;
        let max_size = self.options.secondary.max_size;
        let limit = match max_size {
            0 => self.options.secondary.max_write_size,
            n => n.min(self.options.secondary.max_write_size),
        };
        while accepted < entries.len() {
            let mut room = entries.len() - accepted;
            if self.options.max_entries > 0 {
                let free = (self.options.max_entries as u64)
                    .saturating_sub(self.pending.load(Ordering::Relaxed));
                room = room.min(usize::try_from(free).unwrap_or(usize::MAX));
            }
            if room == 0 {
                break;
            }
            if !self.options.secondary.sync && entries[accepted].payload().is_empty() {
                // The framing has no empty records. Memory mode has no journal to fall back
                // on, and an empty message must not block the queue behind it.
                self.lost.fetch_add(1, Ordering::Relaxed);
                accepted += 1;
                continue;
            }
            let first = match self.encode_one(&entries[accepted]) {
                Ok(data) => data,
                Err(e) if accepted == 0 => return Err(e),
                // Earlier records are already durable: acknowledge them, or they duplicate.
                Err(e) => {
                    tracing::warn!(error=%e,"record cannot be journaled");
                    break;
                }
            };
            let mut path = None;
            if let Some(last) = state.files.back() {
                let size = fs::metadata(last).await?.len();
                if state.replaying.as_ref() != Some(last) && (max_size == 0 || size <= max_size) {
                    path = Some(last.clone());
                }
            }
            let path = match path {
                Some(path) => path,
                None => next_file(&self.options, &state.files)?,
            };
            let old = fs::metadata(&path).await.map(|m| m.len()).unwrap_or(0);
            // One durable sync per file and batch, not one per record.
            let mut data = first;
            let mut n = 1;
            while n < room {
                let Ok(next) = self.encode_one(&entries[accepted + n]) else {
                    break;
                };
                // Same split as the original: files rotate after exceeding max_size.
                if data.len() as u64 > limit {
                    break;
                }
                data.extend_from_slice(&next);
                n += 1;
            }
            let result = async {
                let mut file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .await?;
                if let Err(e) = async {
                    file.write_all(&data).await?;
                    file.flush().await?;
                    if self.options.secondary.sync {
                        file.sync_all().await?;
                    }
                    Ok::<_, std::io::Error>(())
                }
                .await
                {
                    let _ = file.set_len(old).await;
                    return Err(anyhow::anyhow!(e));
                }
                if self.options.secondary.sync {
                    sync_dir(&self.options.secondary.path).await?;
                }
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
            self.pending.fetch_add(n as u64, Ordering::Relaxed);
            self.bytes.fetch_add(data.len() as u64, Ordering::Relaxed);
            accepted += n;
        }
        Ok(accepted)
    }
    fn encode_one(&self, entry: &Entry) -> Result<Vec<u8>> {
        encode(
            std::slice::from_ref(entry),
            self.options.secondary.write_category,
        )
    }
    async fn replay(&self) -> Result<()> {
        let _replay = self.replay.lock().await;
        let result = self.replay_pass().await;
        self.state.lock().await.replaying = None;
        result
    }
    async fn replay_pass(&self) -> Result<()> {
        let started = Instant::now();
        // buffer_send_rate counts files, however many requests each of them takes.
        for pass in 0..self.options.retry.max_batches {
            let (path, offset) = {
                let mut state = self.state.lock().await;
                self.reconcile(&mut state).await?;
                if pass == 0 && Instant::now() < state.next {
                    return Ok(());
                }
                let Some(path) = state.files.front().cloned() else {
                    break;
                };
                // From here until the file is finished, appends go to a newer one.
                state.replaying = Some(path.clone());
                (path, state.done.1)
            };
            let mut reader = Reader::open(&path, offset, &self.options).await?;
            loop {
                let mut entries = Vec::new();
                let mut sizes = Vec::new();
                while entries.len() < MAX_REPLAY_ENTRIES
                    && sizes.iter().sum::<u64>() < MAX_REPLAY_BYTES
                {
                    let Some((entry, size)) = reader.next().await? else {
                        break;
                    };
                    entries.push(entry);
                    sizes.push(size);
                }
                if entries.is_empty() {
                    break;
                }
                let result = self.primary.append(&entries).await;
                let mut state = self.state.lock().await;
                let n = match result {
                    Ok(n) if n <= entries.len() => n,
                    Ok(_) => bail!("invalid primary ACK"),
                    Err(e) => {
                        self.errors.fetch_add(1, Ordering::Relaxed);
                        self.retry(&mut state, false);
                        self.checkpoint(&mut state).await?;
                        return Err(e);
                    }
                };
                self.reconcile(&mut state).await?;
                let bytes = sizes[..n].iter().sum::<u64>();
                state.done.0 += n as u64;
                state.done.1 += bytes;
                self.pending.fetch_sub(n as u64, Ordering::Relaxed);
                self.bytes.fetch_sub(bytes, Ordering::Relaxed);
                self.written.fetch_add(n as u64, Ordering::Relaxed);
                self.retry(&mut state, n == entries.len());
                if n < entries.len() {
                    return self.checkpoint(&mut state).await;
                }
                if started.elapsed() >= MAX_PASS && !reader.finished() {
                    return Ok(()); // The next check continues at `done`.
                }
            }
            let mut state = self.state.lock().await;
            self.reconcile(&mut state).await?;
            if reader.corrupt {
                let lost = salvage(&path, reader.offset).await?;
                self.bytes_lost.fetch_add(lost, Ordering::Relaxed);
            }
            state.dirty = true;
            fs::remove_file(&path).await?;
            if self.options.secondary.sync {
                sync_dir(&self.options.secondary.path).await?;
            }
            state.files.retain(|f| f != &path);
            state.done = (0, 0);
            state.dirty = false;
            if started.elapsed() >= MAX_PASS {
                break;
            }
        }
        Ok(())
    }
    /// Drops the delivered prefix of the oldest file from disk.
    async fn checkpoint(&self, state: &mut State) -> Result<()> {
        let (Some(path), true) = (state.files.front().cloned(), state.done.1 > 0) else {
            return Ok(());
        };
        let temp = path.with_extension("replay.pending");
        let mut source = File::open(&path).await?;
        source.seek(std::io::SeekFrom::Start(state.done.1)).await?;
        let mut target = File::create(&temp).await?;
        tokio::io::copy(&mut source, &mut target).await?;
        target.flush().await?;
        if self.options.secondary.sync {
            target.sync_all().await?;
        }
        fs::rename(temp, &path).await?;
        state.done = (0, 0);
        if self.options.secondary.sync {
            sync_dir(&self.options.secondary.path).await?;
        }
        Ok(())
    }
}
/// Streams the records of one buffer file, which may be far larger than memory.
struct Reader {
    file: tokio::io::BufReader<File>,
    /// Bytes after `offset`, the end of the last complete record.
    left: u64,
    offset: u64,
    with_category: bool,
    category: String,
    corrupt: bool,
}
impl Reader {
    async fn open(path: &Path, offset: u64, options: &Options) -> Result<Self> {
        let mut file = File::open(path).await?;
        let left = file.metadata().await?.len().saturating_sub(offset);
        file.seek(std::io::SeekFrom::Start(offset)).await?;
        Ok(Self {
            file: tokio::io::BufReader::with_capacity(256 * 1024, file),
            left,
            offset,
            with_category: options.secondary.write_category,
            category: options.category.clone(),
            corrupt: false,
        })
    }
    fn finished(&self) -> bool {
        self.left == 0 || self.corrupt
    }
    /// Reads a frame at `used` bytes past `offset`; None when it is torn or invalid.
    async fn frame(&mut self, used: &mut u64) -> Result<Option<Vec<u8>>> {
        let left = self.left - *used;
        if left < 4 {
            return Ok(None);
        }
        let size = u64::from(self.file.read_u32_le().await?);
        if size == 0 || size > left - 4 {
            return Ok(None);
        }
        let mut data = vec![0; size as usize];
        self.file.read_exact(&mut data).await?;
        *used += 4 + size;
        Ok(Some(data))
    }
    async fn next(&mut self) -> Result<Option<(Entry, u64)>> {
        if self.finished() {
            return Ok(None);
        }
        self.corrupt = true;
        let mut used = 0;
        let mut category = self.category.clone();
        if self.with_category {
            let Some(mut raw) = self.frame(&mut used).await? else {
                return Ok(None);
            };
            raw.pop_if(|b| *b == b'\n');
            let Ok(name) = String::from_utf8(raw) else {
                return Ok(None);
            };
            category = name;
        }
        let Some(payload) = self.frame(&mut used).await? else {
            return Ok(None);
        };
        self.corrupt = false;
        self.offset += used;
        self.left -= used;
        let entry = Entry {
            category,
            message: String::from_utf8_lossy(&payload).into_owned(),
            message_bytes: payload,
            metadata: Default::default(),
            timestamp_ms: 0,
        };
        Ok(Some((entry, used)))
    }
}
/// Moves an unreadable tail, usually a write torn by a crash, to `<file>.corrupt`.
async fn salvage(path: &Path, offset: u64) -> Result<u64> {
    let mut name = path.as_os_str().to_owned();
    name.push(".corrupt");
    let mut source = OpenOptions::new().read(true).write(true).open(path).await?;
    source.seek(std::io::SeekFrom::Start(offset)).await?;
    let mut target = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&name)
        .await?;
    let lost = tokio::io::copy(&mut source, &mut target).await?;
    target.sync_all().await?;
    source.set_len(offset).await?;
    source.sync_all().await?;
    tracing::error!(bytes = lost, file = %name.to_string_lossy(), "unreadable buffer data set aside");
    Ok(lost)
}
#[async_trait]
impl Store for LegacyBuffer {
    fn counters(&self) -> std::collections::HashMap<String, u64> {
        let mut c = self.primary.counters();
        for (name, value) in [
            ("retries", &self.errors),
            ("lost", &self.lost),
            ("bytes lost", &self.bytes_lost),
        ] {
            *c.entry(name.into()).or_default() += value.load(Ordering::Relaxed);
        }
        c
    }
    fn pending(&self) -> u64 {
        self.pending.load(Ordering::Relaxed) + self.primary.pending()
    }
    fn pending_bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed) + self.primary.pending_bytes()
    }
    fn written(&self) -> Option<u64> {
        Some(self.written.load(Ordering::Relaxed))
    }
    fn alert(&self) -> bool {
        (self.pending.load(Ordering::Relaxed) > 0 && !self.options.quiet) || self.primary.alert()
    }
    fn overloaded(&self, limit: u64) -> Option<String> {
        self.primary.overloaded(limit)
    }
    async fn drain(&self) -> Vec<Entry> {
        let _replay = self.replay.lock().await;
        if let Err(e) = self.checkpoint(&mut *self.state.lock().await).await {
            tracing::warn!(error = %e, "replay checkpoint failed; delivered records will repeat");
        }
        self.primary.drain().await
    }
    async fn maintenance(&self) -> Result<()> {
        let primary = self.primary.maintenance().await;
        self.replay().await?;
        primary
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut state = self.state.lock().await;
        self.reconcile(&mut state).await?;
        let bypass = self.options.max_entries > 0
            && (self.pending.load(Ordering::Relaxed) as f64
                >= self.options.max_entries as f64 * self.options.bypass_ratio);
        // While replay is retrying a failed destination, journal instead of stalling on it.
        // Replay may be paused, so new records probe the destination once the interval is over.
        let reachable = !state.failing || Instant::now() >= state.next;
        let stream = (self.options.flush_streaming || bypass) && reachable;
        if !state.files.is_empty() && !stream {
            return self.journal(&mut state, entries).await;
        }
        let failed = deliver(&self.primary, entries).await;
        self.retry(&mut state, failed.is_empty());
        self.written
            .fetch_add((entries.len() - failed.len()) as u64, Ordering::Relaxed);
        let Some(&first) = failed.first() else {
            return Ok(entries.len());
        };
        self.errors.fetch_add(1, Ordering::Relaxed);
        let rest: Vec<Entry> = failed.iter().map(|&n| entries[n].clone()).collect();
        match self.journal(&mut state, &rest).await {
            // Delivered records after the first unsaved one will repeat.
            Ok(n) => Ok(failed.get(n).copied().unwrap_or(entries.len())),
            Err(e) if first == 0 => Err(e),
            Err(e) => {
                tracing::warn!(error=%e,"partial secondary write");
                Ok(first)
            }
        }
    }
}
#[cfg(test)]
fn decode(bytes: &[u8], options: &Options) -> Result<Vec<Entry>> {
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
/// Returns the buffer files, their records and bytes, and the unreadable bytes set aside.
async fn scan(options: &Options) -> Result<(VecDeque<PathBuf>, u64, u64, u64)> {
    let mut rd = fs::read_dir(&options.secondary.path).await?;
    let mut files = Vec::new();
    let mut count = 0;
    let mut bytes = 0;
    let mut lost = 0;
    while let Some(e) = rd.next_entry().await? {
        if e.file_type().await?.is_file()
            && e.file_name()
                .to_str()
                .is_some_and(|s| crate::hdfs_layout::owned(&options.secondary, s))
        {
            let mut reader = Reader::open(&e.path(), 0, options).await?;
            while reader.next().await?.is_some() {
                count += 1;
            }
            if reader.corrupt {
                lost += salvage(&e.path(), reader.offset).await?;
            }
            if reader.offset == 0 {
                continue;
            }
            bytes += reader.offset;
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
    Ok((files.into(), count, bytes, lost))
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

#[cfg(test)]
mod concurrency_tests {
    use super::*;
    use tokio::sync::Semaphore;
    struct Gate {
        calls: Semaphore,
        release: Semaphore,
        seen: parking_lot::Mutex<Vec<String>>,
    }
    #[async_trait]
    impl Store for Gate {
        async fn append(&self, entries: &[Entry]) -> Result<usize> {
            self.calls.add_permits(1);
            self.release.acquire().await?.forget();
            self.seen
                .lock()
                .extend(entries.iter().map(|e| e.message.clone()));
            Ok(entries.len())
        }
    }
    fn e(message: &str) -> Entry {
        Entry {
            category: "access".into(),
            message: message.into(),
            message_bytes: Vec::new(),
            metadata: Default::default(),
            timestamp_ms: 0,
        }
    }
    fn options(path: &Path) -> Options {
        Options {
            secondary: LegacyFileConfig {
                path: path.into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }
    #[tokio::test]
    async fn records_journaled_during_a_slow_replay_are_not_lost() -> Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("scribe_00000"), encode(&[e("old")], false)?)?;
        let gate = Arc::new(Gate {
            calls: Semaphore::new(0),
            release: Semaphore::new(0),
            seen: Default::default(),
        });
        let mut store = LegacyBuffer::new(&StoreConfig::Null, options(dir.path())).await?;
        store.primary = gate.clone();
        let store = Arc::new(store);
        let replay = tokio::spawn({
            let store = store.clone();
            async move { store.maintenance().await }
        });
        gate.calls.acquire().await?.forget(); // Replay of the only file is in flight.
        let batch = [e("new-1"), e("new-2")];
        let append = tokio::time::timeout(Duration::from_secs(5), store.append(&batch));
        assert_eq!(append.await??, 2);
        assert_eq!(store.pending(), 3);
        gate.release.add_permits(10);
        replay.await??;
        store.maintenance().await?;
        assert_eq!(*gate.seen.lock(), ["old", "new-1", "new-2"]);
        assert_eq!((store.pending(), store.pending_bytes()), (0, 0));
        Ok(())
    }
    #[tokio::test]
    async fn torn_tail_is_set_aside_and_later_records_survive() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("scribe_00000");
        let mut data = encode(&[e("one"), e("two")], false)?;
        data.extend_from_slice(&[200, 0, 0, 0, b'x']); // Crash inside a write.
        std::fs::write(&path, data)?;
        let target = Arc::new(Gate {
            calls: Semaphore::new(0),
            release: Semaphore::new(100),
            seen: Default::default(),
        });
        let mut store = LegacyBuffer::new(&StoreConfig::Null, options(dir.path())).await?;
        store.primary = target.clone();
        assert_eq!((store.pending(), store.counters()["bytes lost"]), (2, 5));
        assert_eq!(store.append(&[e("three")]).await?, 1);
        store.maintenance().await?;
        assert_eq!(*target.seen.lock(), ["one", "two", "three"]);
        assert_eq!(
            std::fs::read(dir.path().join("scribe_00000.corrupt"))?.len(),
            5
        );
        assert!(!path.exists());
        Ok(())
    }
    #[tokio::test]
    async fn one_large_buffer_file_is_sent_in_bounded_requests() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let entries: Vec<_> = (0..MAX_REPLAY_ENTRIES + 5)
            .map(|n| e(&n.to_string()))
            .collect();
        std::fs::write(dir.path().join("scribe_00000"), encode(&entries, false)?)?;
        let target = Arc::new(Gate {
            calls: Semaphore::new(0),
            release: Semaphore::new(100),
            seen: Default::default(),
        });
        let mut options = options(dir.path());
        options.retry.max_batches = 1;
        let mut store = LegacyBuffer::new(&StoreConfig::Null, options).await?;
        store.primary = target.clone();
        store.maintenance().await?;
        assert_eq!(target.calls.available_permits(), 2);
        assert_eq!((store.pending(), store.pending_bytes()), (0, 0));
        assert_eq!(target.seen.lock().len(), entries.len());
        Ok(())
    }
    #[tokio::test]
    async fn unencodable_record_does_not_unacknowledge_durable_ones() -> Result<()> {
        let dir = tempfile::tempdir()?;
        std::fs::write(dir.path().join("scribe_00000"), encode(&[e("old")], false)?)?;
        let store = LegacyBuffer::new(&StoreConfig::Null, options(dir.path())).await?;
        assert_eq!(store.append(&[e("a"), e("b"), e(""), e("c")]).await?, 2);
        assert_eq!(store.pending(), 3);
        Ok(())
    }
}
