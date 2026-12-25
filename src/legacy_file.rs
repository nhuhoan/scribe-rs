//! Scribe-compatible file naming, raw payloads, time rotation and TFileTransport framing.
use crate::store::{Entry, Store};
use anyhow::{bail, Result};
use async_trait::async_trait;
use chrono::{Datelike, Local, Timelike};
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::{
    fs::{self, File, OpenOptions},
    io::AsyncWriteExt,
    sync::Mutex,
};

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LegacyFileConfig {
    pub path: PathBuf,
    /// Appended to `path`, below any category directory.
    pub sub_directory: String,
    pub base_filename: String,
    pub max_size: u64,
    /// A batch is split into writes of about this many bytes; files rotate between writes.
    /// 0 treats every record as a write.
    pub max_write_size: u64,
    pub max_files: usize,
    pub rotate_period: String,
    pub rotate_hour: u32,
    pub rotate_minute: u32,
    pub create_symlink: bool,
    pub base_symlink_name: String,
    pub add_newlines: bool,
    pub write_category: bool,
    pub write_meta: bool,
    pub write_stats: bool,
    pub thrift: bool,
    pub use_simple_file: bool,
    pub chunk_size: usize,
    pub sync: bool,
    pub rotate_on_reopen: bool,
}
impl Default for LegacyFileConfig {
    fn default() -> Self {
        Self {
            path: "/tmp".into(),
            sub_directory: String::new(),
            base_filename: "scribe".into(),
            max_size: 1_000_000_000,
            max_write_size: 1_000_000,
            max_files: 0,
            rotate_period: "never".into(),
            rotate_hour: 1,
            rotate_minute: 15,
            create_symlink: true,
            base_symlink_name: String::new(),
            add_newlines: false,
            write_category: false,
            write_meta: false,
            write_stats: false,
            thrift: false,
            use_simple_file: false,
            chunk_size: 0,
            sync: true,
            rotate_on_reopen: false,
        }
    }
}
impl LegacyFileConfig {
    /// Moves `sub_directory` into `path` once the category directory is known.
    pub fn resolve(mut self) -> Self {
        let sub = std::mem::take(&mut self.sub_directory);
        if !sub.is_empty() {
            self.path.push(sub);
        }
        self
    }
    pub fn validate(&self) -> Result<()> {
        for name in [&self.base_filename, &self.base_symlink_name] {
            if name.contains('/') || name.contains('\\') || name == "." || name == ".." {
                bail!("unsafe legacy filename");
            }
        }
        if self.path.as_os_str().is_empty()
            || self.base_filename.is_empty()
            || self.rotate_hour > 23
            || self.rotate_minute > 59
        {
            bail!("invalid legacy file options");
        }
        period_seconds(&self.rotate_period)?;
        if self.thrift && !self.use_simple_file && self.chunk_size > 0 && self.chunk_size < 5 {
            bail!("thrift chunk_size must be >= 5");
        }
        Ok(())
    }
}
pub fn period_seconds(period: &str) -> Result<Option<i64>> {
    if matches!(period, "never" | "hourly" | "daily") {
        return Ok(None);
    }
    let (value, factor) = match period.as_bytes().last() {
        Some(b'w') => (&period[..period.len() - 1], 604800),
        Some(b'd') => (&period[..period.len() - 1], 86400),
        Some(b'h') => (&period[..period.len() - 1], 3600),
        Some(b'm') => (&period[..period.len() - 1], 60),
        Some(b's') => (&period[..period.len() - 1], 1),
        _ => (period, 1),
    };
    let n: i64 = value.parse()?;
    let seconds = n
        .checked_mul(factor)
        .filter(|n| *n > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid rotate_period"))?;
    Ok(Some(seconds))
}
/// Most bytes held in memory for one write.
const MAX_BUFFER: usize = 1024 * 1024;
struct Current {
    file: Arc<std::fs::File>,
    len: u64,
    /// What max_size applies to: ThriftFile counts payloads only.
    size: u64,
    opened: chrono::DateTime<Local>,
    name: String,
    events: u64,
}
/// Writes in one blocking call, and returns the buffer for reuse. Tokio's own file type would
/// copy the data once more and switch threads for every 2 MiB.
async fn write(file: &Arc<std::fs::File>, bytes: Vec<u8>, sync: bool) -> Result<Vec<u8>> {
    let file = file.clone();
    tokio::task::spawn_blocking(move || {
        std::io::Write::write_all(&mut &*file, &bytes)?;
        if sync {
            file.sync_data()?;
        }
        Ok(bytes)
    })
    .await?
}
pub struct LegacyFileStore {
    cfg: LegacyFileConfig,
    current: Mutex<Option<Current>>,
    _lock: std::fs::File,
    lost: std::sync::atomic::AtomicU64,
}
impl LegacyFileStore {
    pub async fn new(cfg: LegacyFileConfig) -> Result<Self> {
        let cfg = cfg.resolve();
        cfg.validate()?;
        fs::create_dir_all(&cfg.path).await?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(cfg.path.join(format!(".{}.lock", cfg.base_filename)))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        let store = Self {
            cfg,
            current: Mutex::new(None),
            _lock: lock,
            lost: Default::default(),
        };
        // The file and its symlink exist from the start, even before the first record.
        let first = store.open(false).await?;
        *store.current.lock().await = Some(first);
        Ok(store)
    }
    fn full(&self, size: u64) -> bool {
        self.cfg.max_size > 0 && size > self.cfg.max_size
    }
    fn timed_out(&self, cur: &Current, now: chrono::DateTime<Local>) -> bool {
        let cfg = &self.cfg;
        match cfg.rotate_period.as_str() {
            "never" => false,
            "hourly" => {
                (now.date_naive(), now.hour()) != (cur.opened.date_naive(), cur.opened.hour())
                    && now.minute() >= cfg.rotate_minute
            }
            "daily" => {
                now.date_naive() != cur.opened.date_naive()
                    && now.hour() >= cfg.rotate_hour
                    && now.minute() >= cfg.rotate_minute // Both separately, as in the original.
            }
            _ => {
                now.timestamp() - cur.opened.timestamp()
                    >= period_seconds(&cfg.rotate_period)
                        .ok()
                        .flatten()
                        .unwrap_or(i64::MAX)
            }
        }
    }
    async fn open(&self, rotating: bool) -> Result<Current> {
        let now = Local::now();
        let base = if self.cfg.rotate_period == "never" {
            self.cfg.base_filename.clone()
        } else {
            format!(
                "{}-{:04}-{:02}-{:02}",
                self.cfg.base_filename,
                now.year(),
                now.month(),
                now.day()
            )
        };
        let prefix = format!("{base}_");
        let mut rd = fs::read_dir(&self.cfg.path).await?;
        let mut suffix = None;
        while let Some(e) = rd.next_entry().await? {
            if let Some(n) = e
                .file_name()
                .to_str()
                .and_then(|s| s.strip_prefix(&prefix))
                .and_then(|s| s.parse::<u64>().ok())
            {
                suffix = Some(suffix.map_or(n, |old: u64| old.max(n)));
            }
        }
        let n = if rotating || self.cfg.rotate_on_reopen || self.cfg.thrift {
            suffix.map_or(0, |n| n + 1)
        } else {
            suffix.unwrap_or(if self.cfg.rotate_period == "hourly" {
                now.hour() as u64
            } else {
                0
            })
        };
        let name = format!("{base}_{n:05}");
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(self.cfg.path.join(&name))
            .await?;
        let size = file.metadata().await?.len();
        #[cfg(unix)]
        if self.cfg.create_symlink {
            let base = if self.cfg.base_symlink_name.is_empty() {
                &self.cfg.base_filename
            } else {
                &self.cfg.base_symlink_name
            };
            let link = self.cfg.path.join(format!("{base}_current"));
            let temp = link.with_extension("new");
            let _ = fs::remove_file(&temp).await;
            tokio::fs::symlink(&name, &temp).await?;
            fs::rename(temp, link).await?;
        }
        if self.cfg.max_files > 0 {
            let mut rd = fs::read_dir(&self.cfg.path).await?;
            let mut files = Vec::new();
            while let Some(e) = rd.next_entry().await? {
                let name = e.file_name();
                if e.file_type().await?.is_file()
                    && name
                        .to_str()
                        .is_some_and(|n| crate::hdfs_layout::owned(&self.cfg, n))
                {
                    files.push(e.path());
                }
            }
            files.sort();
            let excess = files.len().saturating_sub(self.cfg.max_files);
            for file in files.into_iter().take(excess) {
                fs::remove_file(file).await?;
            }
        }
        if self.cfg.sync {
            File::open(&self.cfg.path).await?.sync_all().await?;
        }
        Ok(Current {
            file: Arc::new(file.into_std().await),
            len: size,
            size,
            opened: now,
            name,
            events: 0,
        })
    }
    async fn rotate(&self, current: &mut Option<Current>) -> Result<()> {
        if self.cfg.write_stats {
            if let Some(previous) = current.as_ref() {
                let mut stats = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(self.cfg.path.join("scribe_stats"))
                    .await?;
                stats
                    .write_all(
                        format!(
                            "{} wrote <{}> bytes in <{}> events to file <{}>\n",
                            Local::now().format("%Y-%m-%d-%H:%M"),
                            previous.size,
                            previous.events,
                            self.cfg.path.join(&previous.name).display()
                        )
                        .as_bytes(),
                    )
                    .await?;
            }
        }
        let next = self.open(current.is_some()).await?;
        if self.cfg.write_meta && !self.cfg.thrift {
            if let Some(previous) = current.as_mut() {
                let mut meta = format!(
                    "scribe_meta<new_logfile>: {}",
                    self.cfg.path.join(&next.name).display()
                );
                if self.cfg.add_newlines {
                    meta.push('\n');
                }
                write(&previous.file, meta.into_bytes(), true).await?;
            }
        }
        *current = Some(next);
        Ok(())
    }
    /// Appends the stored form of `entry` to `out`.
    fn encode(&self, entry: &Entry, offset: u64, out: &mut Vec<u8>) -> Result<()> {
        let payload = entry.payload();
        if self.cfg.thrift && !self.cfg.use_simple_file {
            let chunk = if self.cfg.chunk_size == 0 {
                16 * 1024 * 1024
            } else {
                self.cfg.chunk_size
            };
            if payload.is_empty() {
                return Ok(());
            }
            if payload.len() + 4 > chunk {
                // TFileTransport skips such events; failing would block the queue forever.
                tracing::warn!(
                    bytes = payload.len(),
                    "event larger than the ThriftFile chunk skipped"
                );
                self.lost.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Ok(());
            }
            let length = u32::try_from(payload.len())?;
            let remain = chunk - offset as usize % chunk;
            if remain < payload.len() + 4 {
                out.resize(out.len() + remain, 0);
            }
            out.extend_from_slice(&length.to_ne_bytes());
            out.extend_from_slice(payload);
            return Ok(());
        }
        if self.cfg.thrift {
            out.extend_from_slice(payload);
            return Ok(());
        }
        if self.cfg.chunk_size > 0 {
            let mut length = payload.len() + usize::from(self.cfg.add_newlines);
            if self.cfg.write_category {
                length += entry.category.len() + 1;
            }
            let remaining = self.cfg.chunk_size - offset as usize % self.cfg.chunk_size;
            // `offset` counts from the start of the write, not of the file, and a message larger
            // than a chunk is preceded by a whole empty one: that is what the original writes.
            if length > remaining {
                out.resize(out.len() + remaining, 0);
            }
        }
        if self.cfg.write_category {
            out.extend_from_slice(entry.category.as_bytes());
            out.push(b'\n');
        }
        out.extend_from_slice(payload);
        if self.cfg.add_newlines {
            out.push(b'\n');
        }
        Ok(())
    }
}
#[async_trait]
impl Store for LegacyFileStore {
    fn counters(&self) -> std::collections::HashMap<String, u64> {
        match self.lost.load(std::sync::atomic::Ordering::Relaxed) {
            0 => Default::default(),
            lost => [("lost".into(), lost)].into(),
        }
    }
    async fn maintenance(&self) -> Result<()> {
        let mut current = self.current.lock().await;
        if current
            .as_ref()
            .is_some_and(|f| self.full(f.size) || self.timed_out(f, Local::now()))
        {
            self.rotate(&mut current).await?;
        }
        Ok(())
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut current = self.current.lock().await;
        let mut accepted = 0;
        let mut buffer = Vec::new();
        let limit = match self.cfg.max_write_size {
            0 => 0,
            _ if self.cfg.thrift || self.cfg.max_size == 0 => u64::MAX,
            n => n.min(self.cfg.max_size),
        };
        while accepted < entries.len() {
            let result = async {
                if current
                    .as_ref()
                    .is_none_or(|f| self.full(f.size) || self.timed_out(f, Local::now()))
                {
                    self.rotate(&mut current).await?;
                }
                let cur = current.as_mut().unwrap();
                let old = cur.len;
                let mut size = cur.size;
                let mut bytes = std::mem::take(&mut buffer);
                bytes.clear();
                let mut n = 0;
                let mut part = 0; // Bytes since the original would have issued a write.
                for entry in &entries[accepted..] {
                    let offset = if self.cfg.thrift {
                        old + bytes.len() as u64
                    } else {
                        part
                    };
                    let start = bytes.len();
                    match self.encode(entry, offset, &mut bytes) {
                        Ok(()) => {}
                        Err(e) if n == 0 => return Err(e),
                        Err(_) => break, // Commit earlier records first.
                    }
                    let record = (bytes.len() - start) as u64;
                    part += record;
                    size += if self.cfg.thrift {
                        entry.payload().len() as u64
                    } else {
                        record
                    };
                    n += 1;
                    // Only after one of its writes does the original look at max_size, and
                    // start a new padding offset.
                    if limit == 0 || part > limit {
                        part = 0;
                        if self.full(size) || bytes.len() > MAX_BUFFER {
                            break;
                        }
                    }
                }
                let written = bytes.len() as u64;
                match write(&cur.file, bytes, self.cfg.sync).await {
                    Ok(bytes) => buffer = bytes,
                    Err(e) => {
                        let _ = cur.file.set_len(old);
                        *current = None;
                        return Err(e);
                    }
                }
                cur.len += written;
                cur.size = size;
                cur.events += n as u64;
                // The next file appears at once, not with the next record.
                if self.full(size) {
                    if let Err(e) = self.rotate(&mut current).await {
                        tracing::warn!(error = %format!("{e:#}"), "rotation failed; will retry");
                    }
                }
                Ok(n)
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

#[cfg(test)]
mod tests {
    use super::*;
    fn entry(message: &str) -> Entry {
        Entry {
            category: "test".into(),
            message: message.into(),
            metadata: Default::default(),
            timestamp_ms: 0,
            message_bytes: Vec::new(),
        }
    }
    #[tokio::test]
    async fn batch_append_rotates_at_the_same_record_as_single_appends() -> Result<()> {
        let entries: Vec<_> = (0..7).map(|n| entry(&format!("m{n}"))).collect();
        let mut results = Vec::new();
        for batch in [1, entries.len()] {
            let dir = tempfile::tempdir()?;
            let store = LegacyFileStore::new(LegacyFileConfig {
                path: dir.path().into(),
                add_newlines: true,
                create_symlink: false,
                max_size: 5,
                ..Default::default()
            })
            .await?;
            for chunk in entries.chunks(batch) {
                assert_eq!(store.append(chunk).await?, chunk.len());
            }
            let mut files = Vec::new();
            for n in 0..4 {
                files.push(std::fs::read_to_string(dir.path().join(format!("scribe_{n:05}"))).ok());
            }
            results.push(files);
        }
        assert_eq!(results[0][0].as_deref(), Some("m0\nm1\n"));
        assert_eq!(results[0], results[1]);
        Ok(())
    }
    #[tokio::test]
    async fn raw_file_names_symlink_and_restart_append_match_scribe() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let cfg = LegacyFileConfig {
            path: dir.path().into(),
            base_filename: "test".into(),
            add_newlines: true,
            ..Default::default()
        };
        let store = LegacyFileStore::new(cfg.clone()).await?;
        store.append(&[entry("one"), entry("two")]).await?;
        drop(store);
        let store = LegacyFileStore::new(cfg).await?;
        store.append(&[entry("three")]).await?;
        assert_eq!(
            fs::read(dir.path().join("test_00000")).await?,
            b"one\ntwo\nthree\n"
        );
        #[cfg(unix)]
        assert_eq!(
            fs::read_link(dir.path().join("test_current")).await?,
            PathBuf::from("test_00000")
        );
        Ok(())
    }
    #[tokio::test]
    async fn thrift_event_bytes_and_chunk_padding_match_native_transport() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = LegacyFileStore::new(LegacyFileConfig {
            path: dir.path().into(),
            base_filename: "events".into(),
            thrift: true,
            chunk_size: 16,
            ..Default::default()
        })
        .await?;
        store.append(&[entry("abcdef"), entry("ghijkl")]).await?;
        let bytes = fs::read(dir.path().join("events_00000")).await?;
        let mut expected = 6u32.to_ne_bytes().to_vec();
        expected.extend_from_slice(b"abcdef");
        expected.extend_from_slice(&[0; 6]);
        expected.extend_from_slice(&6u32.to_ne_bytes());
        expected.extend_from_slice(b"ghijkl");
        assert_eq!(bytes, expected);
        Ok(())
    }
}

#[cfg(test)]
mod rotation_tests {
    use super::*;
    #[tokio::test]
    async fn idle_time_rotation_emits_old_file_metadata_and_stats() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let store = LegacyFileStore::new(LegacyFileConfig {
            path: dir.path().into(),
            base_filename: "time".into(),
            rotate_period: "1s".into(),
            write_meta: true,
            write_stats: true,
            add_newlines: true,
            ..Default::default()
        })
        .await?;
        let entry = Entry {
            category: "test".into(),
            message: "line".into(),
            message_bytes: Vec::new(),
            metadata: Default::default(),
            timestamp_ms: 0,
        };
        store.append(&[entry]).await?;
        // Move only the observed opening timestamp back; no wall-clock sleeps.
        {
            let mut current = store.current.lock().await;
            current.as_mut().unwrap().opened -= chrono::Duration::seconds(2);
        }
        store.maintenance().await?;
        let mut rd = fs::read_dir(dir.path()).await?;
        let mut files = Vec::new();
        while let Some(e) = rd.next_entry().await? {
            if e.file_name()
                .to_str()
                .is_some_and(|s| s.starts_with("time-") && !s.ends_with("current"))
            {
                files.push(e.path());
            }
        }
        files.sort();
        assert_eq!(files.len(), 2);
        assert!(fs::read_to_string(&files[0])
            .await?
            .contains("scribe_meta<new_logfile>:"));
        assert!(fs::read_to_string(dir.path().join("scribe_stats"))
            .await?
            .contains("events to file"));
        Ok(())
    }
}
