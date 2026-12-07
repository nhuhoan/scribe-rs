use crate::router::Router;
use crate::scribe::scribe_server::Scribe;
use crate::scribe::{
    LogEntry as ProtoEntry, LogRequest, LogResponse, StatusRequest, StatusResponse,
};
use crate::store::Entry;
use metrics::{counter, histogram};
use prost::Message;
use std::sync::Arc;
use std::time::Instant;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};

#[derive(Clone)]
pub struct ScribeService {
    pub router: Arc<Router>,
}
impl ScribeService {
    pub fn new(router: Arc<Router>) -> Self {
        Self { router }
    }
    fn convert(p: ProtoEntry) -> Entry {
        Entry {
            category: p.category,
            message: p.message,
            message_bytes: p.message_bytes,
            metadata: p.metadata,
            timestamp_ms: p.timestamp_ms,
        }
    }
    async fn submit(&self, entries: Vec<Entry>) -> LogResponse {
        let count = entries.len();
        match self.router.append(entries).await {
            Ok(n) => LogResponse {
                accepted: n as u32,
                error: if n == count {
                    String::new()
                } else {
                    counter!("scribe_log_errors_total").increment(1);
                    "partial acceptance; retry only the unaccepted suffix".into()
                },
            },
            Err(e) => {
                counter!("scribe_log_errors_total").increment(1);
                LogResponse {
                    accepted: 0,
                    error: e.to_string(),
                }
            }
        }
    }
}
#[tonic::async_trait]
impl Scribe for ScribeService {
    async fn log(&self, request: Request<LogRequest>) -> Result<Response<LogResponse>, Status> {
        let start = Instant::now();
        let response = self
            .submit(
                request
                    .into_inner()
                    .entries
                    .into_iter()
                    .map(Self::convert)
                    .collect(),
            )
            .await;
        histogram!("scribe_log_batch_duration_seconds").record(start.elapsed().as_secs_f64());
        Ok(Response::new(response))
    }
    async fn log_stream(
        &self,
        request: Request<Streaming<ProtoEntry>>,
    ) -> Result<Response<LogResponse>, Status> {
        let mut stream = request.into_inner();
        let capacity = 256.min(self.router.limits.max_batch_entries);
        let mut batch = Vec::with_capacity(capacity);
        let mut total = 0u32;
        let mut batch_bytes = 0;
        loop {
            let next = tokio::time::timeout(
                std::time::Duration::from_secs(self.router.limits.request_timeout_secs),
                stream.next(),
            )
            .await;
            let item = match next {
                Ok(Some(Ok(item))) => Some(item),
                Ok(None) => None,
                // Return known progress; pending unsent entries are the unaccepted suffix.
                Ok(Some(Err(e))) => {
                    return Ok(Response::new(LogResponse {
                        accepted: total,
                        error: format!("stream interrupted: {e}"),
                    }))
                }
                Err(_) => {
                    return Ok(Response::new(LogResponse {
                        accepted: total,
                        error: "stream idle timeout".into(),
                    }))
                }
            };
            let done = item.is_none();
            if let Some(item) = item {
                batch_bytes += item.encoded_len();
                let entry = Self::convert(item);
                if let Err(e) = self.router.validate_entry(&entry) {
                    return Ok(Response::new(LogResponse {
                        accepted: total,
                        error: e.to_string(),
                    }));
                }
                batch.push(entry);
            }
            if batch.len() == capacity || done || batch_bytes >= self.router.limits.max_frame_bytes
            {
                // A single response uses uint32: stop before overflowing a long-lived stream.
                if batch.len() as u64 + total as u64 > u32::MAX as u64 {
                    return Ok(Response::new(LogResponse {
                        accepted: total,
                        error: "stream count limit; start a new stream".into(),
                    }));
                }
                let response = self.submit(std::mem::take(&mut batch)).await;
                total += response.accepted;
                batch_bytes = 0;
                if !response.error.is_empty() || done {
                    return Ok(Response::new(LogResponse {
                        accepted: total,
                        error: response.error,
                    }));
                }
            }
        }
    }
    async fn status(&self, _: Request<StatusRequest>) -> Result<Response<StatusResponse>, Status> {
        Ok(Response::new(StatusResponse {
            version: env!("CARGO_PKG_VERSION").into(),
            total_received: self.router.received(),
            total_buffered: self.router.buffered(),
            total_flushed: self.router.flushed(),
            total_dropped: self.router.dropped(),
            category_counts: self.router.category_counts(),
            uptime: self.router.uptime(),
        }))
    }
}
