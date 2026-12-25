//! Native Hadoop RPC/DataTransfer client: no libhdfs/JVM dependency.
use crate::store::{Entry, Store};
use anyhow::Result;
use async_trait::async_trait;
use hdfs_native::{Client, ClientBuilder, WriteOptions};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Mutex;
static SEQUENCE: AtomicU64 = AtomicU64::new(0);
pub struct NativeHdfsStore {
    client: Client,
    path: String,
    max_size: u64,
    max_files: usize,
    newlines: bool,
    category: bool,
    serial: Mutex<()>,
    legacy: Option<crate::legacy_file::LegacyFileConfig>,
    remote: Mutex<Option<crate::hdfs_layout::RemoteFile>>,
    /// Modern output file still below max_size: (path, size).
    open: Mutex<Option<(String, u64)>>,
}
impl NativeHdfsStore {
    pub fn new(
        url: &str,
        path: &str,
        max_size: u64,
        max_files: usize,
        newlines: bool,
        category: bool,
        legacy: Option<crate::legacy_file::LegacyFileConfig>,
    ) -> Result<Self> {
        Ok(Self {
            client: ClientBuilder::new().with_url(url).build()?,
            path: path.into(),
            max_size,
            max_files,
            newlines,
            category,
            serial: Mutex::new(()),
            legacy,
            remote: Mutex::new(None),
            open: Mutex::new(None),
        })
    }
    async fn append_remote(&self, name: &str, data: Vec<u8>) -> Result<()> {
        let path = format!("{}/{}", self.path.trim_end_matches('/'), name);
        let exists = self
            .client
            .list_status(&self.path, false)
            .await?
            .iter()
            .any(|f| f.path == path);
        let mut writer = if exists {
            self.client.append(&path).await?
        } else {
            self.client.create(&path, WriteOptions::default()).await?
        };
        writer.write_bytes(data.into()).await?;
        writer.close().await?;
        Ok(())
    }
    async fn write_legacy(
        &self,
        data: Vec<u8>,
        events: u64,
        cfg: &crate::legacy_file::LegacyFileConfig,
    ) -> Result<()> {
        self.client.mkdirs(&self.path, 0o755, true).await?;
        let mut remote = self.remote.lock().await;
        if remote
            .as_ref()
            .is_none_or(|f| crate::hdfs_layout::due(f, cfg))
        {
            let files: Vec<_> = self
                .client
                .list_status(&self.path, false)
                .await?
                .into_iter()
                .filter(|f| !f.isdir)
                .map(|f| {
                    (
                        f.path.rsplit('/').next().unwrap_or("").into(),
                        f.length as u64,
                    )
                })
                .collect();
            let next = crate::hdfs_layout::select(cfg, &files, remote.is_some());
            if let Some(old) = remote.as_ref() {
                if cfg.write_stats {
                    self.append_remote("scribe_stats", crate::hdfs_layout::stats(&self.path, old))
                        .await?;
                }
                if cfg.write_meta {
                    self.append_remote(
                        &old.name,
                        crate::hdfs_layout::meta(&self.path, &next, cfg.add_newlines),
                    )
                    .await?;
                }
            }
            *remote = Some(next);
        }
        let current = remote.as_mut().unwrap();
        let len = data.len();
        self.append_remote(&current.name, data).await?;
        current.size += len as u64;
        current.events += events;
        if self.max_files > 0 {
            if let Err(e) = self.cleanup().await {
                tracing::warn!(error=%e,"HDFS retention failed");
            }
        }
        Ok(())
    }
    async fn write(&self, data: Vec<u8>, events: u64) -> Result<()> {
        if let Some(cfg) = &self.legacy {
            return self.write_legacy(data, events, cfg).await;
        }
        let size = data.len() as u64;
        let mut open = self.open.lock().await;
        // Taken before I/O: after an ambiguous failure or timeout the retry starts a fresh file.
        if let Some((name, old)) = open.take() {
            if old + size <= self.max_size {
                let mut writer = self.client.append(&name).await?;
                writer.write_bytes(data.into()).await?;
                writer.close().await?;
                *open = Some((name, old + size));
                return Ok(());
            }
        }
        let name = format!(
            "{}/scribe_{}_{:020}.log",
            self.path.trim_end_matches('/'),
            chrono::Utc::now().format("%Y%m%d_%H%M%S_%9f"),
            SEQUENCE.fetch_add(1, Ordering::Relaxed)
        );
        let temporary = format!("{name}.pending");
        let mut writer = self
            .client
            .create(&temporary, WriteOptions::default())
            .await?;
        writer.write_bytes(data.into()).await?;
        writer.close().await?;
        self.client.rename(&temporary, &name, false).await?;
        *open = Some((name, size));
        if self.max_files > 0 {
            // Retention errors after commit are warnings, not false negative ACKs.
            if let Err(e) = self.cleanup().await {
                tracing::warn!(error=%e,"HDFS retention failed");
            }
        }
        Ok(())
    }
    async fn cleanup(&self) -> Result<()> {
        let mut files: Vec<_> = self
            .client
            .list_status(&self.path, false)
            .await?
            .into_iter()
            .filter(|f| {
                !f.isdir
                    && f.path.rsplit('/').next().is_some_and(|n| {
                        self.legacy.as_ref().map_or_else(
                            || n.starts_with("scribe_") && n.ends_with(".log"),
                            |cfg| crate::hdfs_layout::owned(cfg, n),
                        )
                    })
            })
            .collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        let excess = files.len().saturating_sub(self.max_files);
        for f in files.into_iter().take(excess) {
            self.client.delete(&f.path, false).await?;
        }
        Ok(())
    }
}
#[async_trait]
impl Store for NativeHdfsStore {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        let _guard = self.serial.lock().await;
        let mut accepted = 0;
        while accepted < entries.len() {
            let mut bytes = Vec::new();
            let mut end = accepted;
            while end < entries.len() {
                let line =
                    crate::compat_store::hdfs_bytes(&entries[end], self.newlines, self.category);
                if !bytes.is_empty() && bytes.len() as u64 + line.len() as u64 > self.max_size {
                    break;
                }
                bytes.extend_from_slice(&line);
                end += 1;
            }
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(30),
                self.write(bytes, (end - accepted) as u64),
            )
            .await
            .map_err(|_| anyhow::anyhow!("HDFS write timeout; retry may duplicate committed data"))
            .and_then(|r| r);
            if let Err(e) = result {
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
