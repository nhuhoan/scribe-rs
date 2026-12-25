//! Full Apache Thrift support for scribe-rs.
//!
//! Wire format: **TBinaryProtocol** + **TFramedTransport**
//! (the same combination the original Facebook Scribe used).
//!
//! IDL: `thrift/scribe.thrift`
//!
//! This module implements:
//! - Thrift types (`LogEntry`, `ResultCode`)
//! - Binary protocol encode/decode
//! - Framed transport
//! - Service processor for `Scribe.Log`
//! - Async TCP server that feeds the shared Router
//!
//! Clients that speak standard Thrift (Python, C++, Java, Go, …) can talk
//! to this listener without any custom protocol.

use crate::router::Router;
use crate::store::Entry;
use anyhow::{bail, Context, Result};
use bytes::{Buf, BufMut, BytesMut};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{watch, Semaphore};
use tracing::{debug, error, info, warn};

// ---------------------------------------------------------------------------
// Thrift types (from scribe.thrift)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum ResultCode {
    Ok = 0,
    TryLater = 1,
}

#[derive(Debug, Clone)]
pub struct LogEntry {
    pub category: String,
    pub message: Vec<u8>,
}

// ---------------------------------------------------------------------------
// TBinaryProtocol primitives
// ---------------------------------------------------------------------------

/// Thrift type tags used in the binary protocol
mod ttype {
    pub const STOP: u8 = 0;
    pub const BOOL: u8 = 2;
    pub const BYTE: u8 = 3;
    pub const I16: u8 = 6;
    pub const I32: u8 = 8;
    pub const I64: u8 = 10;
    pub const DOUBLE: u8 = 4;
    pub const MAP: u8 = 13;
    pub const SET: u8 = 14;
    pub const STRING: u8 = 11;
    pub const STRUCT: u8 = 12;
    pub const LIST: u8 = 15;
}

/// Message type
mod mtype {
    pub const CALL: u8 = 1;
    pub const REPLY: u8 = 2;
    pub const EXCEPTION: u8 = 3;
    pub const ONEWAY: u8 = 4;
}

struct BinaryProtocol;

impl BinaryProtocol {
    fn write_message_begin(buf: &mut BytesMut, name: &str, msg_type: u8, seqid: i32) {
        // Strict binary: version | type, then name, then seqid
        // version = 0x80010000 | msg_type
        let version: u32 = 0x8001_0000 | (msg_type as u32);
        buf.put_i32(version as i32);
        Self::write_string(buf, name);
        buf.put_i32(seqid);
    }

    fn write_struct_begin(_buf: &mut BytesMut, _name: &str) {}
    fn write_struct_end(buf: &mut BytesMut) {
        buf.put_u8(ttype::STOP);
    }

    fn write_field_begin(buf: &mut BytesMut, _name: &str, field_type: u8, field_id: i16) {
        buf.put_u8(field_type);
        buf.put_i16(field_id);
    }

    fn write_field_end(_buf: &mut BytesMut) {}

    fn write_string(buf: &mut BytesMut, s: &str) {
        let bytes = s.as_bytes();
        buf.put_i32(bytes.len() as i32);
        buf.put_slice(bytes);
    }

    fn write_i32(buf: &mut BytesMut, v: i32) {
        buf.put_i32(v);
    }

    // ---- readers ----

    fn read_message_begin(buf: &mut BytesMut) -> Result<(String, u8, i32)> {
        if buf.remaining() < 4 {
            bail!("short message header");
        }
        let size_or_version = buf.get_i32();
        if size_or_version < 0 {
            // Strict protocol
            let version = (size_or_version as u32) & 0xFFFF_0000;
            if version != 0x8001_0000 {
                bail!("bad thrift version: {:#x}", version);
            }
            let msg_type = (size_or_version & 0xFF) as u8;
            let name = Self::read_string(buf)?;
            if buf.remaining() < 4 {
                bail!("short seqid");
            }
            let seqid = buf.get_i32();
            Ok((name, msg_type, seqid))
        } else {
            // Old non-strict: first field was name length
            let name_len = size_or_version as usize;
            if buf.remaining() < name_len + 1 + 4 {
                bail!("short non-strict message");
            }
            let name = {
                let s = std::str::from_utf8(&buf[..name_len])
                    .context("message name utf8")?
                    .to_string();
                buf.advance(name_len);
                s
            };
            let msg_type = buf.get_u8();
            let seqid = buf.get_i32();
            Ok((name, msg_type, seqid))
        }
    }

    fn read_binary(buf: &mut BytesMut) -> Result<Vec<u8>> {
        if buf.remaining() < 4 {
            bail!("short binary length");
        }
        let n = buf.get_i32();
        if n < 0 || n as usize > buf.remaining() {
            bail!("invalid binary length");
        }
        // A plain copy: splitting the shared frame costs more than these short strings.
        let bytes = buf[..n as usize].to_vec();
        buf.advance(n as usize);
        Ok(bytes)
    }
    fn read_string(buf: &mut BytesMut) -> Result<String> {
        Ok(String::from_utf8(Self::read_binary(buf)?)?)
    }
    fn read_field_begin(buf: &mut BytesMut) -> Result<(u8, i16)> {
        if buf.remaining() < 1 {
            bail!("short field type");
        }
        let field_type = buf.get_u8();
        if field_type == ttype::STOP {
            return Ok((ttype::STOP, 0));
        }
        if buf.remaining() < 2 {
            bail!("short field id");
        }
        let field_id = buf.get_i16();
        Ok((field_type, field_id))
    }

    fn skip(buf: &mut BytesMut, field_type: u8) -> Result<()> {
        Self::skip_depth(buf, field_type, 0)
    }
    fn skip_depth(buf: &mut BytesMut, field_type: u8, depth: usize) -> Result<()> {
        if depth >= 32 {
            bail!("thrift nesting limit");
        }
        match field_type {
            ttype::BOOL | ttype::BYTE => {
                if buf.remaining() < 1 {
                    bail!("skip byte");
                }
                buf.advance(1);
            }
            ttype::I16 => {
                if buf.remaining() < 2 {
                    bail!("skip i16");
                }
                buf.advance(2);
            }
            ttype::I32 => {
                if buf.remaining() < 4 {
                    bail!("skip i32");
                }
                buf.advance(4);
            }
            ttype::I64 | ttype::DOUBLE => {
                if buf.remaining() < 8 {
                    bail!("skip i64");
                }
                buf.advance(8);
            }
            ttype::STRING => {
                if buf.remaining() < 4 {
                    bail!("short skipped string");
                }
                let len = buf.get_i32();
                if len < 0 || len as usize > buf.remaining() {
                    bail!("invalid skipped string length");
                }
                buf.advance(len as usize);
            }
            ttype::STRUCT => loop {
                let (ft, _) = Self::read_field_begin(buf)?;
                if ft == ttype::STOP {
                    break;
                }
                Self::skip_depth(buf, ft, depth + 1)?;
            },
            ttype::LIST | ttype::SET => {
                if buf.remaining() < 5 {
                    bail!("skip list header");
                }
                let et = buf.get_u8();
                let size = buf.get_i32();
                if size < 0 || size as usize > buf.remaining() {
                    bail!("invalid container length");
                }
                for _ in 0..size {
                    Self::skip_depth(buf, et, depth + 1)?;
                }
            }
            ttype::MAP => {
                if buf.remaining() < 6 {
                    bail!("short map header");
                }
                let kt = buf.get_u8();
                let vt = buf.get_u8();
                let size = buf.get_i32();
                if size < 0 || size as usize > buf.remaining() / 2 {
                    bail!("invalid map length");
                }
                for _ in 0..size {
                    Self::skip_depth(buf, kt, depth + 1)?;
                    Self::skip_depth(buf, vt, depth + 1)?;
                }
            }
            _ => bail!("unsupported skip type {}", field_type),
        }
        Ok(())
    }

    fn read_log_entry(buf: &mut BytesMut) -> Result<LogEntry> {
        let mut category = None;
        let mut message = None;
        loop {
            let (ft, fid) = Self::read_field_begin(buf)?;
            if ft == ttype::STOP {
                break;
            }
            match (ft, fid) {
                (ttype::STRING, 1) => category = Some(Self::read_string(buf)?),
                (ttype::STRING, 2) => message = Some(Self::read_binary(buf)?),
                _ => Self::skip(buf, ft)?,
            }
        }
        Ok(LogEntry {
            category: category.unwrap_or_default(),
            message: message.unwrap_or_default(),
        })
    }

    fn read_log_args(buf: &mut BytesMut, max_entries: usize) -> Result<Vec<LogEntry>> {
        // Log_args struct { 1: list<LogEntry> messages }
        let mut messages = Vec::new();
        let mut seen = false;
        loop {
            let (ft, fid) = Self::read_field_begin(buf)?;
            if ft == ttype::STOP {
                break;
            }
            if ft == ttype::LIST && fid == 1 {
                if seen {
                    bail!("duplicate messages field");
                }
                seen = true;
                if buf.remaining() < 5 {
                    bail!("short list header");
                }
                let elem = buf.get_u8();
                let size = buf.get_i32();
                if elem != ttype::STRUCT {
                    bail!("expected list of struct");
                }
                if size < 0
                    || size as usize > max_entries.saturating_sub(messages.len())
                    || size as usize > buf.remaining()
                {
                    bail!("invalid messages length or batch limit exceeded");
                }
                for _ in 0..size {
                    messages.push(Self::read_log_entry(buf)?);
                }
            } else {
                Self::skip(buf, ft)?;
            }
        }
        if buf.has_remaining() {
            bail!("trailing bytes after Log args");
        }
        Ok(messages)
    }

    fn write_log_result(buf: &mut BytesMut, code: ResultCode, seqid: i32) {
        // Reply message
        Self::write_message_begin(buf, "Log", mtype::REPLY, seqid);
        // Log_result struct { 0: ResultCode success }
        Self::write_struct_begin(buf, "Log_result");
        Self::write_field_begin(buf, "success", ttype::I32, 0);
        Self::write_i32(buf, code as i32);
        Self::write_field_end(buf);
        Self::write_struct_end(buf);
    }

    fn write_exception(buf: &mut BytesMut, name: &str, seqid: i32, message: &str) {
        Self::write_message_begin(buf, name, mtype::EXCEPTION, seqid);
        // TApplicationException { 1: string message, 2: i32 type }
        Self::write_struct_begin(buf, "TApplicationException");
        Self::write_field_begin(buf, "message", ttype::STRING, 1);
        Self::write_string(buf, message);
        Self::write_field_end(buf);
        Self::write_field_begin(buf, "type", ttype::I32, 2);
        Self::write_i32(buf, 6); // INTERNAL_ERROR
        Self::write_field_end(buf);
        Self::write_struct_end(buf);
    }
}

// ---------------------------------------------------------------------------
// TFramedTransport: 4-byte big-endian length prefix + payload
// ---------------------------------------------------------------------------

async fn read_frame(stream: &mut TcpStream, max_bytes: usize) -> Result<BytesMut> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .context("read frame length")?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 {
        bail!("empty frame");
    }
    if len > max_bytes {
        bail!("frame too large: {} bytes", len);
    }
    let mut body = BytesMut::zeroed(len);
    stream
        .read_exact(&mut body)
        .await
        .context("read frame body")?;
    Ok(body)
}

/// Waits for a request up to the idle limit; once it starts, every read must make progress.
async fn read_request(stream: &mut TcpStream, limits: &crate::config::Limits) -> Result<BytesMut> {
    if limits.thrift_idle_timeout_secs == 0 {
        stream.readable().await?;
    } else {
        let idle = Duration::from_secs(limits.thrift_idle_timeout_secs);
        tokio::time::timeout(idle, stream.readable())
            .await
            .context("idle connection")??;
    }
    let stall = Duration::from_secs(limits.request_timeout_secs);
    let mut len_buf = [0u8; 4];
    tokio::time::timeout(stall, stream.read_exact(&mut len_buf))
        .await
        .context("stalled frame length")??;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > limits.max_frame_bytes {
        bail!("invalid frame length {len}");
    }
    let mut body = BytesMut::zeroed(len);
    let mut read = 0;
    while read < len {
        let n = tokio::time::timeout(stall, stream.read(&mut body[read..]))
            .await
            .context("stalled frame")??;
        if n == 0 {
            bail!("connection closed inside a frame");
        }
        read += n;
    }
    Ok(body)
}

async fn write_frame(stream: &mut TcpStream, payload: &[u8]) -> Result<()> {
    // One write: a separate length segment stalls on Nagle plus the peer's delayed ACK.
    let mut frame = BytesMut::with_capacity(payload.len() + 4);
    frame.put_u32(u32::try_from(payload.len())?);
    frame.put_slice(payload);
    stream.write_all(&frame).await.context("write frame")?;
    stream.flush().await.context("flush frame")?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Connection handler
// ---------------------------------------------------------------------------

/// Counters record every denial; under overload the log gets only a sample.
fn warn_denied(error: &anyhow::Error) {
    static LAST: parking_lot::Mutex<Option<std::time::Instant>> = parking_lot::Mutex::new(None);
    let mut last = LAST.lock();
    if last.is_none_or(|t| t.elapsed() >= Duration::from_secs(5)) {
        *last = Some(std::time::Instant::now());
        warn!(%error, "Thrift Log denied (reported at most every 5 s)");
    }
}

async fn handle_connection(mut stream: TcpStream, router: Arc<Router>) -> Result<()> {
    let peer = stream.peer_addr().ok();
    debug!(?peer, "thrift client connected");

    loop {
        let mut frame = match read_request(&mut stream, &router.limits).await {
            Ok(f) => f,
            Err(e) => {
                // client disconnected, idle or stalled for too long, or bad frame
                debug!(?peer, error = %e, "thrift connection closed");
                break;
            }
        };

        let (name, msg_type, seqid) = match BinaryProtocol::read_message_begin(&mut frame) {
            Ok(v) => v,
            Err(e) => {
                warn!(error = %e, "bad thrift message header");
                break;
            }
        };

        if msg_type != mtype::CALL && msg_type != mtype::ONEWAY {
            warn!(msg_type, "expected CALL");
            break;
        }

        let mut out = BytesMut::new();

        if name == "Log" {
            match BinaryProtocol::read_log_args(&mut frame, router.limits.max_batch_entries) {
                Ok(entries) => {
                    let store_entries: Vec<Entry> = entries
                        .into_iter()
                        .filter(|e| {
                            if e.category.is_empty() {
                                router.event(None, "received blank category", 1);
                                false
                            } else {
                                true
                            }
                        }) // original Scribe skips blank categories.
                        .map(|e| {
                            let mut entry = Entry {
                                category: e.category,
                                message: String::new(),
                                message_bytes: Vec::new(),
                                metadata: HashMap::new(),
                                timestamp_ms: 0,
                            };
                            entry.set_payload(e.message);
                            entry
                        })
                        .collect();

                    let count = store_entries.len();
                    let code = match router.append(store_entries).await {
                        Ok(n) if n == count => ResultCode::Ok,
                        Ok(_) => ResultCode::TryLater,
                        Err(e) => {
                            warn_denied(&e);
                            ResultCode::TryLater
                        }
                    };
                    BinaryProtocol::write_log_result(&mut out, code, seqid);
                }
                Err(e) => {
                    error!(error = %e, "decode Log args");
                    BinaryProtocol::write_exception(&mut out, "Log", seqid, &e.to_string());
                }
            }
        } else {
            let admin = router.thrift_admin().allows(peer.map(|p| p.ip()));
            match management(&router, admin, &name, seqid, &mut frame).await {
                Ok(reply) => out = reply,
                Err(e) => {
                    tracing::warn!(method = %name,error = %e,"fb303 method failed");
                    BinaryProtocol::write_exception(&mut out, &name, seqid, &e.to_string());
                }
            }
        }
        if msg_type == mtype::ONEWAY {
            continue;
        }

        if let Err(e) = tokio::time::timeout(
            Duration::from_secs(router.limits.request_timeout_secs),
            write_frame(&mut stream, &out),
        )
        .await
        .context("Thrift write timeout")?
        {
            debug!(error = %e, "write reply failed");
            break;
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Public server entry
// ---------------------------------------------------------------------------

/// Run a full Thrift server (TBinaryProtocol + TFramedTransport) on `addr`.
pub async fn serve(
    listener: TcpListener,
    router: Arc<Router>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    info!(addr = %listener.local_addr()?, "Thrift listening (plaintext)");
    let permits = Arc::new(Semaphore::new(router.limits.max_connections));
    let mut clients = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            _ = crate::stopped(&mut shutdown) => break,
            Some(result) = clients.join_next(), if !clients.is_empty() => { if let Err(e) = result { warn!(error = %e, "Thrift task failed"); } },
            connection = listener.accept() => {
                let (socket, _) = match connection {
                    Ok(connection) => connection,
                    Err(e) => {
                        // EMFILE, ECONNABORTED, ... are transient; never stop the daemon.
                        warn!(error = %e, "Thrift accept failed; retrying");
                        tokio::time::sleep(crate::incoming::ACCEPT_RETRY).await;
                        continue;
                    }
                };
                let _ = socket.set_nodelay(true);
                // Idle clients may stay connected; detect the ones that vanished.
                #[cfg(unix)]
                let _ = rustix::net::sockopt::set_socket_keepalive(&socket, true);
                let Ok(permit) = permits.clone().try_acquire_owned() else { drop(socket); continue; };
                let router = router.clone();
                let mut stop = shutdown.clone();
                clients.spawn(async move {
                    let _permit = permit;
                    tokio::select! {
                        _ = crate::stopped(&mut stop) => {},
                        result = handle_connection(socket, router) => { if let Err(e) = result { debug!(error = %e, "Thrift connection closed"); } }
                    }
                });
            }
        }
    }
    clients.abort_all();
    while clients.join_next().await.is_some() {}
    Ok(())
}

/// Forward standard Scribe Log over strict TBinaryProtocol/TFramedTransport.
pub async fn forward(addr: &str, entries: &[Entry]) -> Result<usize> {
    let mut stream = TcpStream::connect(addr).await?;
    forward_stream(&mut stream, entries).await
}
pub async fn forward_stream(stream: &mut TcpStream, entries: &[Entry]) -> Result<usize> {
    let mut payload = BytesMut::new();
    BinaryProtocol::write_message_begin(&mut payload, "Log", mtype::CALL, 1);
    BinaryProtocol::write_field_begin(&mut payload, "messages", ttype::LIST, 1);
    payload.put_u8(ttype::STRUCT);
    payload.put_i32(i32::try_from(entries.len())?);
    for entry in entries {
        BinaryProtocol::write_field_begin(&mut payload, "category", ttype::STRING, 1);
        BinaryProtocol::write_string(&mut payload, &entry.category);
        BinaryProtocol::write_field_begin(&mut payload, "message", ttype::STRING, 2);
        payload.put_i32(i32::try_from(entry.payload().len())?);
        payload.extend_from_slice(entry.payload());
        BinaryProtocol::write_struct_end(&mut payload);
    }
    BinaryProtocol::write_struct_end(&mut payload);
    if payload.len() > 256 * 1024 * 1024 {
        bail!("Thrift forward frame exceeds 256 MiB");
    }
    write_frame(stream, &payload).await?;
    let mut response = read_frame(stream, 1024 * 1024).await?;
    let (name, kind, seq) = BinaryProtocol::read_message_begin(&mut response)?;
    if name != "Log" || kind != mtype::REPLY || seq != 1 {
        bail!("unexpected Thrift reply");
    }
    let mut result = None;
    loop {
        let (kind, field) = BinaryProtocol::read_field_begin(&mut response)?;
        if kind == ttype::STOP {
            break;
        }
        if kind == ttype::I32 && field == 0 {
            if response.remaining() < 4 {
                bail!("short ResultCode");
            }
            result = Some(response.get_i32());
        } else {
            BinaryProtocol::skip(&mut response, kind)?;
        }
    }
    match result {
        Some(0) => Ok(entries.len()),
        Some(1) => bail!("upstream TRY_LATER"),
        _ => bail!("invalid upstream ResultCode"),
    }
}

async fn management(
    router: &Arc<Router>,
    admin: bool,
    name: &str,
    seq: i32,
    args: &mut BytesMut,
) -> Result<BytesMut> {
    if !admin && matches!(name, "setOption" | "reinitialize" | "shutdown") {
        bail!("{name} is not permitted from this address; see thrift_admin");
    }
    let mut strings = HashMap::new();
    loop {
        let (kind, id) = BinaryProtocol::read_field_begin(args)?;
        if kind == ttype::STOP {
            break;
        }
        if kind == ttype::STRING {
            strings.insert(id, BinaryProtocol::read_string(args)?);
        } else {
            BinaryProtocol::skip(args, kind)?;
        }
    }
    let mut out = BytesMut::new();
    BinaryProtocol::write_message_begin(&mut out, name, mtype::REPLY, seq);
    let string_result = |out: &mut BytesMut, s: &str| {
        BinaryProtocol::write_field_begin(out, "success", ttype::STRING, 0);
        BinaryProtocol::write_string(out, s);
    };
    match name {
        "getName" => string_result(&mut out, "Scribe"),
        "getVersion" => string_result(&mut out, env!("CARGO_PKG_VERSION")),
        "getStatus" => {
            BinaryProtocol::write_field_begin(&mut out, "success", ttype::I32, 0);
            out.put_i32(if router.alert() { 5 } else { 2 });
        }
        "getStatusDetails" => string_result(
            &mut out,
            // Empty when healthy, as in the original.
            if router.alert() {
                "undelivered records are waiting for retry"
            } else {
                ""
            },
        ),
        "aliveSince" => {
            BinaryProtocol::write_field_begin(&mut out, "success", ttype::I64, 0);
            out.put_i64(router.started_unix);
        }
        "getCounter" => {
            let counters = router.counters();
            BinaryProtocol::write_field_begin(&mut out, "success", ttype::I64, 0);
            out.put_i64(
                *counters
                    .get(strings.get(&1).context("missing key")?)
                    .unwrap_or(&0),
            );
        }
        "getCounters" => {
            let counters = router.counters();
            BinaryProtocol::write_field_begin(&mut out, "success", ttype::MAP, 0);
            out.put_u8(ttype::STRING);
            out.put_u8(ttype::I64);
            out.put_i32(counters.len() as i32);
            for (k, v) in counters {
                BinaryProtocol::write_string(&mut out, &k);
                out.put_i64(v);
            }
        }
        "getOptions" => {
            let options = router.options.lock();
            BinaryProtocol::write_field_begin(&mut out, "success", ttype::MAP, 0);
            out.put_u8(ttype::STRING);
            out.put_u8(ttype::STRING);
            out.put_i32(options.len() as i32);
            for (k, v) in options.iter() {
                BinaryProtocol::write_string(&mut out, k);
                BinaryProtocol::write_string(&mut out, v);
            }
        }
        "getOption" => string_result(
            &mut out,
            router
                .options
                .lock()
                .get(strings.get(&1).context("missing key")?)
                .map_or("", String::as_str),
        ),
        "setOption" => {
            let mut options = router.options.lock();
            if options.len() >= 1024 {
                bail!("option limit reached");
            }
            options.insert(
                strings.remove(&1).context("missing key")?,
                strings.remove(&2).context("missing value")?,
            );
        }
        "getCpuProfile" => string_result(&mut out, ""), // fb303's default implementation returns empty profile.
        "reinitialize" => router.reinitialize().await?,
        "shutdown" => router.request_shutdown()?,
        _ => bail!("unknown method: {name}"),
    }
    BinaryProtocol::write_struct_end(&mut out);
    Ok(out)
}

pub async fn bucket_mapping(addr: &str, category: &str) -> Result<HashMap<i32, String>> {
    let mut stream = TcpStream::connect(addr).await?;
    let mut request = BytesMut::new();
    BinaryProtocol::write_message_begin(&mut request, "getMapping", mtype::CALL, 1);
    BinaryProtocol::write_field_begin(&mut request, "category", ttype::STRING, 1);
    BinaryProtocol::write_string(&mut request, category);
    BinaryProtocol::write_struct_end(&mut request);
    write_frame(&mut stream, &request).await?;
    let mut response = read_frame(&mut stream, 4 * 1024 * 1024).await?;
    let (name, kind, seq) = BinaryProtocol::read_message_begin(&mut response)?;
    if name != "getMapping" || kind != mtype::REPLY || seq != 1 {
        bail!("invalid bucket updater response");
    }
    let mut mapping = HashMap::new();
    let mut found = false;
    loop {
        let (kind, id) = BinaryProtocol::read_field_begin(&mut response)?;
        if kind == ttype::STOP {
            break;
        }
        if kind == ttype::MAP && id == 0 {
            if response.remaining() < 6 {
                bail!("short mapping header");
            }
            let key = response.get_u8();
            let value = response.get_u8();
            let count = response.get_i32();
            if key != ttype::I32 || value != ttype::STRUCT || !(0..=100000).contains(&count) {
                bail!("invalid mapping map");
            }
            found = true;
            for _ in 0..count {
                if response.remaining() < 4 {
                    bail!("short bucket id");
                }
                let bucket = response.get_i32();
                let mut host = None;
                let mut port = None;
                loop {
                    let (kind, id) = BinaryProtocol::read_field_begin(&mut response)?;
                    if kind == ttype::STOP {
                        break;
                    }
                    match (kind, id) {
                        (ttype::STRING, 2) => {
                            host = Some(BinaryProtocol::read_string(&mut response)?)
                        }
                        (ttype::I32, 3) => {
                            if response.remaining() < 4 {
                                bail!("short mapping port");
                            }
                            port = Some(response.get_i32());
                        }
                        _ => BinaryProtocol::skip(&mut response, kind)?,
                    }
                }
                let host = host.context("missing mapping host")?;
                let port = u16::try_from(port.context("missing mapping port")?)?;
                if host.is_empty() || port == 0 {
                    bail!("invalid mapped address");
                }
                let addr = if host.contains(':') {
                    format!("[{host}]:{port}")
                } else {
                    format!("{host}:{port}")
                };
                mapping.insert(bucket, addr);
            }
        } else if id == 1 {
            bail!("bucket updater returned BucketStoreMappingException");
        } else {
            BinaryProtocol::skip(&mut response, kind)?;
        }
    }
    if !found || mapping.is_empty() {
        bail!("bucket updater returned no mapping");
    }
    Ok(mapping)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_negative_lists_and_deep_nesting_but_accepts_default_fields() {
        let mut negative = BytesMut::from(
            &[
                ttype::LIST,
                0,
                1,
                ttype::STRUCT,
                255,
                255,
                255,
                255,
                ttype::STOP,
            ][..],
        );
        assert!(BinaryProtocol::read_log_args(&mut negative, 10).is_err());
        assert!(BinaryProtocol::read_log_entry(&mut BytesMut::from(&[ttype::STOP][..])).is_ok());
        let mut nested = BytesMut::new();
        for _ in 0..40 {
            nested.put_u8(ttype::STRUCT);
            nested.put_i16(1);
        }
        for _ in 0..41 {
            nested.put_u8(ttype::STOP);
        }
        assert!(BinaryProtocol::skip(&mut nested, ttype::STRUCT).is_err());
    }
    #[tokio::test]
    async fn thrift_wire_reply_reports_try_later_for_partial_acceptance() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut cfg: crate::config::Config =
            serde_yaml::from_str(include_str!("../config/scribe.yaml"))?;
        cfg.categories.clear();
        cfg.default_store = crate::config::StoreConfig::File {
            path: dir.path().join("logs"),
            max_file_size: 1024,
            max_files: 2,
        };
        cfg.buffer.spill_dir = dir.path().join("spool");
        cfg.buffer.max_total_entries = 1;
        let router = Arc::new(Router::new(&cfg).await?);
        tokio::fs::remove_dir_all(dir.path().join("logs")).await?;
        tokio::fs::write(dir.path().join("logs"), "blocked").await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = watch::channel(false);
        let r = router.clone();
        let server = tokio::spawn(serve(listener, r, rx));
        let mut stream = TcpStream::connect(addr).await?;
        let mut payload = BytesMut::new();
        BinaryProtocol::write_message_begin(&mut payload, "Log", mtype::CALL, 42);
        BinaryProtocol::write_field_begin(&mut payload, "messages", ttype::LIST, 1);
        payload.put_u8(ttype::STRUCT);
        payload.put_i32(2);
        for message in ["one", "two"] {
            BinaryProtocol::write_field_begin(&mut payload, "category", ttype::STRING, 1);
            BinaryProtocol::write_string(&mut payload, "test");
            BinaryProtocol::write_field_begin(&mut payload, "message", ttype::STRING, 2);
            BinaryProtocol::write_string(&mut payload, message);
            BinaryProtocol::write_struct_end(&mut payload);
        }
        BinaryProtocol::write_struct_end(&mut payload);
        write_frame(&mut stream, &payload).await?;
        let mut response =
            tokio::time::timeout(Duration::from_secs(3), read_frame(&mut stream, 1024)).await??;
        assert_eq!(
            BinaryProtocol::read_message_begin(&mut response)?,
            ("Log".into(), mtype::REPLY, 42)
        );
        assert_eq!(
            BinaryProtocol::read_field_begin(&mut response)?,
            (ttype::I32, 0)
        );
        assert_eq!(response.get_i32(), ResultCode::TryLater as i32);
        assert_eq!(router.received(), 2);
        assert_eq!(router.buffered(), 1);
        tx.send(true)?;
        server.await??;
        Ok(())
    }
}
