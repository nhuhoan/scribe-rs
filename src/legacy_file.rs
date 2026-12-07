//! Scribe-compatible file naming, raw payloads, time rotation and TFileTransport framing.
use crate::store::{Entry, Store};
use anyhow::{bail, Result};
use async_trait::async_trait;
use chrono::{Datelike, Local, Timelike};
use serde::Deserialize;
use std::path::PathBuf;
use tokio::{
    fs::{self, File, OpenOptions},
    io::AsyncWriteExt,
    sync::Mutex,
};

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LegacyFileConfig {
    pub path: PathBuf,
    pub base_filename: String,
    pub max_size: u64,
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
            base_filename: "scribe".into(),
            max_size: 1_000_000_000,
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
struct Current {
    file: File,
    size: u64,
    opened: chrono::DateTime<Local>,
    name: String,
    events: u64,
}
pub struct LegacyFileStore {
    cfg: LegacyFileConfig,
    current: Mutex<Option<Current>>,
    _lock: std::fs::File,
}
impl LegacyFileStore {
    pub async fn new(cfg: LegacyFileConfig) -> Result<Self> {
        cfg.validate()?;
        fs::create_dir_all(&cfg.path).await?;
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(cfg.path.join(format!(".{}.lock", cfg.base_filename)))?;
        fs2::FileExt::try_lock_exclusive(&lock)?;
        Ok(Self {
            cfg,
            current: Mutex::new(None),
            _lock: lock,
        })
    }
    fn timed_out(&self, cur: &Current, now: chrono::DateTime<Local>) -> bool {
        let cfg = &self.cfg;
        match cfg.rotate_period.as_str() {
            "never" => false,
            "hourly" => {
                now.timestamp() / 3600 != cur.opened.timestamp() / 3600
                    && now.minute() >= cfg.rotate_minute
            }
            "daily" => {
                now.date_naive() != cur.opened.date_naive()
                    && (now.hour(), now.minute()) >= (cfg.rotate_hour, cfg.rotate_minute)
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
        let mut n = suffix.unwrap_or_else(|| {
            if self.cfg.rotate_period == "hourly" {
                now.hour() as u64
            } else {
                0
            }
        });
        if suffix.is_some() && (rotating || self.cfg.rotate_on_reopen || self.cfg.thrift) {
            n += 1;
        }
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
        File::open(&self.cfg.path).await?.sync_all().await?;
        Ok(Current {
            file,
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
        if self.cfg.write_meta {
            if let Some(previous) = current.as_mut() {
                let mut meta = format!(
                    "scribe_meta<new_logfile>: {}",
                    self.cfg.path.join(&next.name).display()
                );
                if self.cfg.add_newlines {
                    meta.push('\n');
                }
                previous.file.write_all(meta.as_bytes()).await?;
                previous.file.sync_data().await?;
            }
        }
        *current = Some(next);
        Ok(())
    }
    fn encode(&self, entry: &Entry, offset: u64) -> Result<Vec<u8>> {
        if self.cfg.thrift && !self.cfg.use_simple_file {
            let chunk = if self.cfg.chunk_size == 0 {
                16 * 1024 * 1024
            } else {
                self.cfg.chunk_size
            };
            if entry.payload().is_empty() {
                return Ok(Vec::new());
            }
            if entry.payload().len() + 4 > chunk {
                bail!("event exceeds TFileTransport chunk size");
            }
            let remain = chunk - offset as usize % chunk;
            let mut bytes = if remain < entry.payload().len() + 4 {
                vec![0; remain]
            } else {
                Vec::new()
            };
            bytes.extend_from_slice(&u32::try_from(entry.payload().len())?.to_ne_bytes());
            bytes.extend_from_slice(entry.payload());
            return Ok(bytes);
        }
        let mut bytes = Vec::new();
        if self.cfg.write_category {
            bytes.extend_from_slice(entry.category.as_bytes());
            bytes.push(b'\n');
        }
        bytes.extend_from_slice(entry.payload());
        if self.cfg.add_newlines {
            bytes.push(b'\n');
        }
        if self.cfg.chunk_size > 0 {
            if bytes.len() > self.cfg.chunk_size {
                bail!("message exceeds chunk_size");
            }
            let remaining = self.cfg.chunk_size - offset as usize % self.cfg.chunk_size;
            if bytes.len() > remaining {
                let mut padded = vec![0; remaining];
                padded.extend(bytes);
                bytes = padded;
            }
        }
        Ok(bytes)
    }
}
#[async_trait]
impl Store for LegacyFileStore {
    async fn maintenance(&self) -> Result<()> {
        let mut current = self.current.lock().await;
        if current
            .as_ref()
            .is_some_and(|f| self.timed_out(f, Local::now()))
        {
            self.rotate(&mut current).await?;
        }
        Ok(())
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let mut current = self.current.lock().await;
        let mut accepted = 0;
        for entry in entries {
            let result = async {
                if current.as_ref().is_none_or(|f| {
                    (self.cfg.max_size > 0 && f.size > self.cfg.max_size)
                        || self.timed_out(f, Local::now())
                }) {
                    self.rotate(&mut current).await?;
                }
                let cur = current.as_mut().unwrap();
                let bytes = self.encode(entry, cur.size)?;
                let old = cur.size;
                if let Err(e) = async {
                    cur.file.write_all(&bytes).await?;
                    cur.file.flush().await?;
                    if self.cfg.sync {
                        cur.file.sync_data().await?;
                    }
                    Ok::<_, anyhow::Error>(())
                }
                .await
                {
                    let _ = cur.file.set_len(old).await;
                    *current = None;
                    return Err(e);
                }
                cur.size += bytes.len() as u64;
                cur.events += 1;
                Ok(())
            }
            .await;
            if let Err(e) = result {
                if accepted == 0 {
                    return Err(e);
                }
                break;
            }
            accepted += 1;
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
