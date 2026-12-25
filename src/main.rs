mod best_effort;
mod compat_store;
mod config;
mod failover;
mod hdfs_layout;
mod incoming;
mod legacy_buffer;
mod legacy_config;
mod legacy_file;
#[cfg(feature = "native-hdfs")]
mod native_hdfs;
mod network;
mod queue;
mod router;
mod service;
mod store;
mod thrift_server;
mod tls;

use crate::config::{Config, TlsConfig};
use crate::router::Router;
use crate::service::ScribeService;
use anyhow::{Context, Result};
use clap::Parser;
use metrics_exporter_prometheus::PrometheusBuilder;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

#[allow(clippy::result_large_err)] // Generated tonic API uses Status by value.
pub mod scribe {
    tonic::include_proto!("scribe");
}
use scribe::scribe_server::ScribeServer;

#[derive(Parser, Debug)]
#[command(
    name = "scribe-rs",
    version,
    about = "Scribe log aggregation (gRPC + optional Thrift)"
)]
struct Args {
    #[arg(short, long)]
    config: Option<String>,
    /// Thrift port of a legacy configuration that does not set one
    #[arg(short, long)]
    port: Option<u16>,
    /// Configuration file, as accepted by the original scribed
    #[arg(conflicts_with = "config")]
    file: Option<String>,
}
#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let source = args
        .config
        .or(args.file)
        .unwrap_or_else(|| "config/scribe.yaml".into());
    let mut cfg = Config::load(&source)?;
    if let (Some(port), true) = (args.port, cfg.default_port) {
        cfg.thrift_listen_addr = Some(format!("0.0.0.0:{port}"));
    }
    let cfg = cfg;
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&cfg.log_level));
    let subscriber = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false);
    if cfg.log_json {
        subscriber.json().init();
    } else {
        subscriber.init();
    }
    PrometheusBuilder::new()
        .with_http_listener(cfg.metrics_addr.parse::<SocketAddr>()?)
        .install()
        .context("install prometheus exporter")?;
    raise_descriptor_limit();
    for warning in &cfg.warnings {
        warn!("{warning}");
    }
    let router = Arc::new(Router::new(&cfg).await?);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    router.set_control(source, shutdown_tx.clone());
    #[cfg(unix)]
    let reload_task = {
        let router = router.clone();
        let mut stop = shutdown_rx.clone();
        tokio::spawn(async move {
            if let Ok(mut hup) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            {
                loop {
                    tokio::select! { _ = stopped(&mut stop) => break, signal = hup.recv() => { if signal.is_none() { break; }
                    if let Err(e) = router.reinitialize().await { warn!(error = %e, "configuration reload rejected"); } } }
                }
            }
        })
    };
    let signal_tx = shutdown_tx.clone();
    let signal = tokio::spawn(async move {
        shutdown_signal().await;
        let _ = signal_tx.send(true);
    });
    let flush_router = router.clone();
    let mut flush_shutdown = shutdown_rx.clone();
    let flusher = tokio::spawn(async move {
        let mut wait = Duration::ZERO;
        loop {
            tokio::select! {
                _ = stopped(&mut flush_shutdown) => break,
                _ = tokio::time::sleep(wait) => {
                    wait = flush_router.flush_interval();
                    if let Err(e) = flush_router.try_flush().await { tracing::debug!(error = %e, "retry journals later"); }
                    metrics::gauge!("scribe_buffer_entries").set(flush_router.buffered() as f64);
                }
            }
        }
    });
    // Bind before announcing readiness; a configured listener failing is a startup error.
    let thrift = if let Some(addr) = &cfg.thrift_listen_addr {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .context("bind Thrift")?;
        let r = router.clone();
        let shutdown = shutdown_rx.clone();
        let failed_tx = shutdown_tx.clone();
        Some(tokio::spawn(async move {
            let result = thrift_server::serve(listener, r, shutdown).await;
            if result.is_err() {
                let _ = failed_tx.send(true);
            }
            result
        }))
    } else {
        None
    };
    let result = run_grpc(&cfg, router.clone(), shutdown_rx.clone()).await;
    // Ensure auxiliary tasks stop on both a signal and a listener error.
    let _ = shutdown_tx.send(true);
    signal.abort();
    #[cfg(unix)]
    {
        reload_task.abort();
        let _ = reload_task.await;
    }
    let flush_result = flusher.await.context("flusher task");
    let thrift_result = if let Some(thrift) = thrift {
        thrift.await.context("Thrift task").and_then(|r| r)
    } else {
        Ok(())
    };
    router.drain().await;
    result.and(flush_result).and(thrift_result)
}

/// Many categories and connections need descriptors; the usual soft limit is only 1024.
fn raise_descriptor_limit() {
    #[cfg(unix)]
    {
        use rustix::process::{getrlimit, setrlimit, Resource};
        let mut limit = getrlimit(Resource::Nofile);
        if limit.current != limit.maximum {
            limit.current = limit.maximum;
            if let Err(e) = setrlimit(Resource::Nofile, limit) {
                warn!(error = %e, "could not raise the file descriptor limit");
            }
        }
    }
}

pub(crate) async fn stopped(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = term.recv() => {} }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    info!("shutdown requested");
}

type PemBundle = (Vec<u8>, Vec<u8>, Option<Vec<u8>>);
async fn read_tls(cfg: &TlsConfig) -> Result<(ServerTlsConfig, PemBundle)> {
    let cert = tokio::fs::read(cfg.cert_file.as_ref().context("missing cert_file")?).await?;
    let key = tokio::fs::read(cfg.key_file.as_ref().context("missing key_file")?).await?;
    tls::validate_identity(&cert, &key)?;
    let ca = match &cfg.client_ca_file {
        Some(path) => Some(tokio::fs::read(path).await?),
        None => None,
    };
    let mut tls = ServerTlsConfig::new().identity(Identity::from_pem(&cert, &key));
    if let Some(ca) = &ca {
        tls = tls.client_ca_root(Certificate::from_pem(ca));
    }
    // Parse/validate before asking the live listener to drain.
    Server::builder().tls_config(tls.clone())?;
    Ok((tls, (cert, key, ca)))
}
async fn run_grpc(
    cfg: &Config,
    router: Arc<Router>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let addr: SocketAddr = cfg.listen_addr.parse()?;
    let initial = if cfg.tls.enabled {
        Some(read_tls(&cfg.tls).await?)
    } else {
        None
    };
    let (reload_tx, mut reload_rx) = watch::channel(initial.as_ref().map(|(tls, _)| tls.clone()));
    let watcher = if cfg.tls.enabled && cfg.tls.hot_reload {
        let tls_cfg = cfg.tls.clone();
        let mut old = initial.expect("TLS loaded").1;
        let mut stop = shutdown.clone();
        Some(tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(tls_cfg.reload_interval_secs));
            loop {
                tokio::select! {
                    _ = stopped(&mut stop) => break,
                    _ = tick.tick() => match read_tls(&tls_cfg).await {
                        Ok((tls, pem)) if pem != old => { old = pem; if reload_tx.send(Some(tls)).is_err() { break; } }
                        Ok(_) => {},
                        Err(e) => warn!(error = %e, "invalid TLS update; retaining current identity"),
                    }
                }
            }
        }))
    } else {
        None
    };
    let service = ScribeService::new(router);
    let result = async {
        loop {
            if *shutdown.borrow() {
                break;
            }
            let tls = reload_rx.borrow_and_update().clone();
            let mut server = Server::builder();
            server = server
                .timeout(Duration::from_secs(cfg.limits.request_timeout_secs))
                .concurrency_limit_per_connection(cfg.limits.max_connections)
                .max_concurrent_streams(cfg.limits.max_connections as u32);
            if let Some(tls) = tls {
                server = server.tls_config(tls)?;
            }
            let listener = tokio::net::TcpListener::bind(addr)
                .await
                .context("bind gRPC")?;
            let incoming = incoming::incoming(
                listener,
                cfg.limits.max_connections,
                Duration::from_secs(cfg.limits.request_timeout_secs),
            );
            let mut stop = shutdown.clone();
            let mut reload = reload_rx.clone();
            let hot = cfg.tls.enabled && cfg.tls.hot_reload;
            info!(%addr, tls = cfg.tls.enabled, "gRPC listening");
            server
                .add_service(
                    ScribeServer::new(service.clone())
                        .max_decoding_message_size(cfg.limits.max_frame_bytes),
                )
                .serve_with_incoming_shutdown(incoming, async move {
                    if hot {
                        tokio::select! { _ = stopped(&mut stop) => {}, _ = reload.changed() => {} }
                    } else {
                        stopped(&mut stop).await;
                    }
                })
                .await
                .context("gRPC server")?;
            if *shutdown.borrow() {
                break;
            }
            if hot {
                // Mark this update seen; a further change during drain is picked up next.
                reload_rx.changed().await.ok();
                info!("TLS listener drained; restarting with validated identity");
            } else {
                break;
            }
        }
        Ok(())
    }
    .await;
    if let Some(watcher) = watcher {
        watcher.abort();
        let _ = watcher.await;
    }
    result
}

#[cfg(test)]
mod tests;
