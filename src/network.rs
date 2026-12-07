//! Bounded shared Thrift connection pools and the original BucketStoreMapping client.
use crate::{
    store::{Entry, Store},
    thrift_server,
};
use anyhow::{bail, Result};
use async_trait::async_trait;
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, OnceLock, Weak,
    },
    time::{Duration, Instant},
};
use tokio::{
    net::TcpStream,
    sync::{Mutex, Semaphore},
};
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    pub pool: bool,
    pub pool_size: usize,
    pub idle_secs: u64,
    pub updater: Option<Updater>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            pool: true,
            pool_size: 4,
            idle_secs: 60,
            updater: None,
        }
    }
}
impl Options {
    pub fn validate(&self) -> Result<()> {
        if self.pool_size == 0 || self.pool_size > 1024 || self.idle_secs == 0 {
            bail!("invalid Thrift pool bounds");
        }
        if let Some(u) = &self.updater {
            if u.addr.is_empty() || u.ttl_secs == 0 {
                bail!("invalid bucket updater");
            }
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Updater {
    pub addr: String,
    pub category: String,
    pub bucket_id: i32,
    #[serde(default = "ttl")]
    pub ttl_secs: u64,
}
fn ttl() -> u64 {
    60
}
struct Pool {
    slots: Arc<Semaphore>,
    idle: Mutex<Vec<(Instant, TcpStream)>>,
    idle_secs: u64,
}
impl Pool {
    async fn send(&self, addr: &str, entries: &[Entry]) -> Result<usize> {
        let _slot = self.slots.acquire().await?;
        let stream = {
            let mut idle = self.idle.lock().await;
            idle.retain(|(t, _)| t.elapsed().as_secs() < self.idle_secs);
            idle.pop().map(|(_, s)| s)
        };
        let mut stream = match stream {
            Some(s) => s,
            None => TcpStream::connect(addr).await?,
        };
        stream.set_nodelay(true)?;
        let n = thrift_server::forward_stream(&mut stream, entries).await?;
        self.idle.lock().await.push((Instant::now(), stream));
        Ok(n)
    }
}
static POOLS: OnceLock<parking_lot::Mutex<HashMap<String, Weak<Pool>>>> = OnceLock::new();
fn shared_pool(addr: &str, options: &Options) -> Arc<Pool> {
    let key = format!("{addr}/{}/{}", options.pool_size, options.idle_secs);
    let mut pools = POOLS.get_or_init(Default::default).lock();
    pools.retain(|_, p| p.strong_count() > 0);
    if let Some(pool) = pools.get(&key).and_then(Weak::upgrade) {
        return pool;
    }
    let pool = Arc::new(Pool {
        slots: Arc::new(Semaphore::new(options.pool_size)),
        idle: Mutex::new(Vec::new()),
        idle_secs: options.idle_secs,
    });
    pools.insert(key, Arc::downgrade(&pool));
    pool
}
pub struct ThriftNetworkStore {
    servers: Vec<String>,
    timeout: Duration,
    options: Options,
    next: AtomicUsize,
    pools: Mutex<HashMap<String, Arc<Pool>>>,
    mapping: Mutex<Option<(Instant, String)>>,
}
impl ThriftNetworkStore {
    pub fn new(servers: Vec<String>, timeout: u64, options: Options) -> Self {
        Self {
            servers,
            timeout: Duration::from_secs(timeout),
            options,
            next: AtomicUsize::new(0),
            pools: Mutex::new(HashMap::new()),
            mapping: Mutex::new(None),
        }
    }
    async fn targets(&self) -> Result<Vec<String>> {
        let Some(updater) = &self.options.updater else {
            return Ok(self.servers.clone());
        };
        let mut cached = self.mapping.lock().await;
        if let Some((t, addr)) = &*cached {
            if t.elapsed().as_secs() < updater.ttl_secs {
                return Ok(vec![addr.clone()]);
            }
        }
        let mappings = thrift_server::bucket_mapping(&updater.addr, &updater.category).await?;
        let addr = mappings
            .get(&updater.bucket_id)
            .ok_or_else(|| anyhow::anyhow!("bucket updater missing bucket {}", updater.bucket_id))?
            .clone();
        *cached = Some((Instant::now(), addr.clone()));
        Ok(vec![addr])
    }
}
#[async_trait]
impl Store for ThriftNetworkStore {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        let targets = tokio::time::timeout(self.timeout, self.targets()).await??;
        let start = self.next.fetch_add(1, Ordering::Relaxed);
        let mut last = None;
        for offset in 0..targets.len() {
            let addr = &targets[start.wrapping_add(offset) % targets.len()];
            let result = async {
                if !self.options.pool {
                    return thrift_server::forward(addr, entries).await;
                }
                let pool = {
                    let mut pools = self.pools.lock().await;
                    if pools.len() > 1024 {
                        pools.clear();
                    }
                    pools
                        .entry(addr.clone())
                        .or_insert_with(|| shared_pool(addr, &self.options))
                        .clone()
                };
                pool.send(addr, entries).await
            };
            match tokio::time::timeout(self.timeout, result).await {
                Ok(Ok(n)) => return Ok(n),
                Ok(Err(e)) => last = Some(e),
                Err(_) => last = Some(anyhow::anyhow!("Thrift timeout")),
            }
        }
        Err(last.unwrap_or_else(|| anyhow::anyhow!("no Thrift targets")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn frame(s: &mut TcpStream) -> Result<Vec<u8>> {
        let len = s.read_u32().await?;
        let mut data = vec![0; len as usize];
        s.read_exact(&mut data).await?;
        Ok(data)
    }
    fn message(name: &str) -> BytesMut {
        let mut bytes = BytesMut::new();
        bytes.put_u32(0x80010002);
        bytes.put_i32(name.len() as i32);
        bytes.extend_from_slice(name.as_bytes());
        bytes.put_i32(1);
        bytes
    }
    fn entry() -> Entry {
        Entry {
            category: "test".into(),
            message: "payload".into(),
            message_bytes: Vec::new(),
            metadata: Default::default(),
            timestamp_ms: 0,
        }
    }
    #[tokio::test]
    async fn successive_logs_reuse_one_connection_and_shared_pool() -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await?;
            for _ in 0..3 {
                frame(&mut stream).await?;
                let mut response = message("Log");
                response.put_u8(8);
                response.put_i16(0);
                response.put_i32(0);
                response.put_u8(0);
                stream.write_u32(response.len() as u32).await?;
                stream.write_all(&response).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let first = ThriftNetworkStore::new(vec![addr.clone()], 2, Default::default());
        let second = ThriftNetworkStore::new(vec![addr], 2, Default::default());
        for store in [&first, &second, &first] {
            assert_eq!(store.append(&[entry()]).await?, 1);
        }
        server.await??;
        Ok(())
    }
    #[tokio::test]
    async fn bucket_updater_protocol_and_ttl_mapping_drive_forwarding() -> Result<()> {
        let target = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = target.local_addr()?.port();
        let updater = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = updater.local_addr()?.to_string();
        let update = tokio::spawn(async move {
            let (mut stream, _) = updater.accept().await?;
            let request = frame(&mut stream).await?;
            assert!(request.windows(10).any(|s| s == b"getMapping"));
            let mut response = message("getMapping");
            response.put_u8(13);
            response.put_i16(0);
            response.put_u8(8);
            response.put_u8(12);
            response.put_i32(1);
            response.put_i32(3);
            response.put_u8(11);
            response.put_i16(2);
            response.put_i32(9);
            response.extend_from_slice(b"127.0.0.1");
            response.put_u8(8);
            response.put_i16(3);
            response.put_i32(port as i32);
            response.put_u8(0);
            response.put_u8(0);
            stream.write_u32(response.len() as u32).await?;
            stream.write_all(&response).await?;
            Ok::<_, anyhow::Error>(())
        });
        let sink = tokio::spawn(async move {
            let (mut stream, _) = target.accept().await?;
            for _ in 0..2 {
                frame(&mut stream).await?;
                let mut response = message("Log");
                response.put_u8(8);
                response.put_i16(0);
                response.put_i32(0);
                response.put_u8(0);
                stream.write_u32(response.len() as u32).await?;
                stream.write_all(&response).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let store = ThriftNetworkStore::new(
            Vec::new(),
            3,
            Options {
                updater: Some(Updater {
                    addr,
                    category: "test".into(),
                    bucket_id: 3,
                    ttl_secs: 60,
                }),
                ..Default::default()
            },
        );
        assert_eq!(store.append(&[entry()]).await?, 1);
        update.await??;
        assert_eq!(store.append(&[entry()]).await?, 1);
        sink.await??;
        Ok(())
    }
}
