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
    /// Share connections with other stores that use the same upstream.
    pub shared: bool,
    /// Overrides timeout_secs when positive.
    pub timeout_ms: u64,
    pub updater: Option<Updater>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            pool: true,
            pool_size: 4,
            idle_secs: 60,
            shared: true,
            timeout_ms: 0,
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
            // An upstream may have closed it meanwhile; that must not count as a failure.
            std::iter::from_fn(|| idle.pop())
                .map(|(_, s)| s)
                .find(|s| matches!(s.try_read(&mut [0; 1]), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock))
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
fn new_pool(options: &Options) -> Arc<Pool> {
    Arc::new(Pool {
        slots: Arc::new(Semaphore::new(options.pool_size)),
        idle: Mutex::new(Vec::new()),
        idle_secs: options.idle_secs,
    })
}
fn shared_pool(addr: &str, options: &Options) -> Arc<Pool> {
    if !options.shared {
        return new_pool(options);
    }
    let key = format!("{addr}/{}/{}", options.pool_size, options.idle_secs);
    let mut pools = POOLS.get_or_init(Default::default).lock();
    pools.retain(|_, p| p.strong_count() > 0);
    if let Some(pool) = pools.get(&key).and_then(Weak::upgrade) {
        return pool;
    }
    let pool = new_pool(options);
    pools.insert(key, Arc::downgrade(&pool));
    pool
}
pub struct ThriftNetworkStore {
    servers: Vec<String>,
    timeout: Duration,
    options: Options,
    next: AtomicUsize,
    sent: std::sync::atomic::AtomicU64,
    pools: Mutex<HashMap<String, Arc<Pool>>>,
    mapping: Mutex<Option<(Instant, String)>>,
}
impl ThriftNetworkStore {
    pub fn new(servers: Vec<String>, timeout: u64, options: Options) -> Self {
        Self {
            servers,
            timeout: match options.timeout_ms {
                0 => Duration::from_secs(timeout),
                ms => Duration::from_millis(ms),
            },
            sent: Default::default(),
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
        let lookup = thrift_server::bucket_mapping(&updater.addr, &updater.category);
        let found = match tokio::time::timeout(self.timeout, lookup).await {
            Ok(Ok(mappings)) => mappings
                .get(&updater.bucket_id)
                .cloned()
                .ok_or_else(|| anyhow::anyhow!("missing bucket {}", updater.bucket_id)),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(anyhow::anyhow!("timeout")),
        };
        let addr = match (found, &*cached) {
            (Ok(addr), _) => addr,
            // Like the original, keep the last known destination.
            (Err(e), Some((_, addr))) => {
                tracing::warn!(error = %e, "bucket updater failed; keeping {addr}");
                addr.clone()
            }
            (Err(e), None) => return Err(e.context("bucket updater failed")),
        };
        *cached = Some((Instant::now(), addr.clone()));
        Ok(vec![addr])
    }
}
#[async_trait]
impl Store for ThriftNetworkStore {
    fn counters(&self) -> HashMap<String, u64> {
        HashMap::from([("sent".into(), self.sent.load(Ordering::Relaxed))])
    }
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        if entries.is_empty() {
            return Ok(0);
        }
        let targets = self.targets().await?;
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
                Ok(Ok(n)) => {
                    self.sent.fetch_add(n as u64, Ordering::Relaxed);
                    return Ok(n);
                }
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
    async fn connections_closed_while_idle_are_replaced_without_an_error() -> Result<()> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?.to_string();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut stream, _) = listener.accept().await?;
                frame(&mut stream).await?;
                let mut response = message("Log");
                response.extend_from_slice(&[8, 0, 0, 0, 0, 0, 0, 0]);
                stream.write_u32(response.len() as u32).await?;
                stream.write_all(&response).await?;
            }
            Ok::<_, anyhow::Error>(())
        });
        let options = Options {
            shared: false,
            pool_size: 1,
            ..Default::default()
        };
        let store = ThriftNetworkStore::new(vec![addr], 2, options);
        assert_eq!(store.append(&[entry()]).await?, 1);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(store.append(&[entry()]).await?, 1);
        assert_eq!(store.counters()["sent"], 2);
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
