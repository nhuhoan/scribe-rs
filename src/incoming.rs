//! Bound TCP admission and idle I/O, including incomplete TLS handshakes.
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, Sleep};
use tokio_stream::{wrappers::TcpListenerStream, Stream, StreamExt};
use tonic::transport::server::{Connected, TcpConnectInfo};

/// Delay after a failed accept, so EMFILE does not become a busy loop.
pub const ACCEPT_RETRY: Duration = Duration::from_millis(100);

pub fn incoming(
    listener: TcpListener,
    max_connections: usize,
    idle: Duration,
) -> impl Stream<Item = io::Result<LimitedStream>> {
    let permits = Arc::new(Semaphore::new(max_connections));
    let accepted = TcpListenerStream::new(listener).then(|result| async move {
        if let Err(e) = &result {
            tracing::warn!(error = %e, "gRPC accept failed; retrying");
            tokio::time::sleep(ACCEPT_RETRY).await;
        }
        result
    });
    Box::pin(accepted.filter_map(move |result| match result {
        Ok(stream) => match permits.clone().try_acquire_owned() {
            Ok(permit) => {
                let _ = stream.set_nodelay(true);
                Some(Ok(LimitedStream {
                    stream,
                    _permit: permit,
                    idle,
                    timer: Box::pin(tokio::time::sleep(idle)),
                }))
            }
            Err(_) => None, // Drop over-limit sockets; do not queue unbounded connections.
        },
        Err(_) => None, // Transient; an error item would terminate the server.
    }))
}
pub struct LimitedStream {
    stream: TcpStream,
    _permit: OwnedSemaphorePermit,
    idle: Duration,
    timer: Pin<Box<Sleep>>,
}
impl LimitedStream {
    fn check_idle(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        if std::future::Future::poll(self.timer.as_mut(), cx).is_ready() {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "connection idle timeout",
            ))
        } else {
            Ok(())
        }
    }
    fn active(&mut self) {
        self.timer.as_mut().reset(Instant::now() + self.idle);
    }
}
impl Connected for LimitedStream {
    type ConnectInfo = TcpConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        self.stream.connect_info()
    }
}
impl AsyncRead for LimitedStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.check_idle(cx)?;
        let before = buf.filled().len();
        let result = Pin::new(&mut this.stream).poll_read(cx, buf);
        if buf.filled().len() > before {
            this.active();
        }
        result
    }
}
impl AsyncWrite for LimitedStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        this.check_idle(cx)?;
        let result = Pin::new(&mut this.stream).poll_write(cx, buf);
        if matches!(result, Poll::Ready(Ok(n)) if n > 0) {
            this.active();
        }
        result
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        this.check_idle(cx)?;
        Pin::new(&mut this.stream).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    #[tokio::test]
    async fn idle_sockets_expire_and_connection_slots_are_released() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let mut incoming = incoming(listener, 1, Duration::from_millis(50));
        let _client = TcpStream::connect(addr).await?;
        let mut accepted = incoming.next().await.unwrap()?;
        let mut byte = [0];
        let error = accepted.read(&mut byte).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        drop(accepted);
        let _next = TcpStream::connect(addr).await?;
        assert!(incoming.next().await.unwrap().is_ok());
        Ok(())
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;
    #[tokio::test]
    async fn rejects_connections_beyond_the_limit_until_a_slot_is_released() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let mut incoming = incoming(listener, 1, Duration::from_secs(5));
        let _first = TcpStream::connect(addr).await?;
        let accepted = incoming.next().await.unwrap()?;
        let _second = TcpStream::connect(addr).await?;
        assert!(
            tokio::time::timeout(Duration::from_millis(50), incoming.next())
                .await
                .is_err()
        );
        drop(accepted);
        let _third = TcpStream::connect(addr).await?;
        assert!(
            tokio::time::timeout(Duration::from_secs(1), incoming.next())
                .await?
                .unwrap()
                .is_ok()
        );
        Ok(())
    }
}
