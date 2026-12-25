//! CLI client for scribe-rs (supports TLS)
//!
//! Examples:
//!   echo "hello" | scribe-client --category test
//!   scribe-client -c access -m "GET / 200"
//!   scribe-client --tls --ca certs/cert.pem -c test -m "secure hello"
//!   tail -f /var/log/nginx/access.log | scribe-client -c access

use anyhow::{bail, Context, Result};
use clap::Parser;
use scribe::scribe_client::ScribeClient;
use scribe::{LogEntry, LogRequest};
use std::path::PathBuf;
use tokio::io::AsyncBufReadExt;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Identity};
use tracing::info;

#[path = "../tls.rs"]
mod tls;

#[allow(clippy::result_large_err)] // Generated tonic API.
pub mod scribe {
    tonic::include_proto!("scribe");
}

#[derive(Parser, Debug)]
#[command(
    name = "scribe-client",
    about = "Send logs to scribe-rs (plaintext or TLS)"
)]
struct Args {
    /// Server address. Use http:// for plaintext, https:// for TLS
    #[arg(short, long, default_value = "http://127.0.0.1:50051")]
    addr: String,

    /// Category for the log entries
    #[arg(short, long, default_value = "default")]
    category: String,

    /// Single message (if omitted, read lines from stdin)
    #[arg(short, long)]
    message: Option<String>,

    /// Batch size when reading from stdin
    #[arg(long, default_value = "64")]
    batch_size: usize,

    /// Force TLS (also auto-enabled when addr starts with https://)
    #[arg(long, default_value_t = false)]
    tls: bool,

    /// CA certificate (PEM) to verify the server. Required for self-signed certs.
    #[arg(long)]
    ca: Option<PathBuf>,

    /// Client certificate (PEM) for mTLS
    #[arg(long)]
    client_cert: Option<PathBuf>,

    /// Client private key (PEM) for mTLS
    #[arg(long)]
    client_key: Option<PathBuf>,

    /// SNI / domain name expected in the server certificate
    #[arg(long)]
    domain: Option<String>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("info")
        .with_target(false)
        .init();

    let args = Args::parse();
    if args.batch_size == 0 {
        bail!("batch-size must be positive");
    }
    let use_tls = args.tls || args.addr.starts_with("https://");

    if !use_tls
        && (args.ca.is_some()
            || args.client_cert.is_some()
            || args.client_key.is_some()
            || args.domain.is_some())
    {
        bail!("TLS options require --tls or https://");
    }
    let mut client = if use_tls {
        connect_tls(&args).await?
    } else {
        ScribeClient::new(
            Channel::from_shared(args.addr.clone())?
                .connect_timeout(std::time::Duration::from_secs(10))
                .timeout(std::time::Duration::from_secs(30))
                .connect()
                .await
                .with_context(|| format!("connect to {}", args.addr))?,
        )
    };

    if let Some(msg) = args.message {
        send_batch(&mut client, &args.category, vec![msg]).await?;
    } else {
        let mut lines = tokio::io::BufReader::new(tokio::io::stdin()).lines();
        let mut batch = Vec::with_capacity(args.batch_size);
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            tokio::select! {
                line = lines.next_line() => match line? {
                    Some(line) => { batch.push(line); }
                    None => { if !batch.is_empty() { send_batch(&mut client, &args.category, std::mem::take(&mut batch)).await?; } break; }
                },
                _ = tick.tick() => { if !batch.is_empty() { send_batch(&mut client, &args.category, std::mem::take(&mut batch)).await?; } }
            }
            if batch.len() >= args.batch_size {
                send_batch(&mut client, &args.category, std::mem::take(&mut batch)).await?;
            }
        }
    }

    Ok(())
}

async fn connect_tls(args: &Args) -> Result<ScribeClient<Channel>> {
    // Normalize endpoint: tonic wants https://host:port
    let endpoint = if args.addr.starts_with("https://") || args.addr.starts_with("http://") {
        args.addr.replace("http://", "https://")
    } else {
        format!("https://{}", args.addr)
    };

    // Let tonic derive the hostname, including bracketed IPv6, unless overridden.
    let mut tls = ClientTlsConfig::new().with_enabled_roots();
    if let Some(domain) = &args.domain {
        tls = tls.domain_name(domain);
    }

    if let Some(ca_path) = &args.ca {
        let pem = tokio::fs::read(ca_path)
            .await
            .with_context(|| format!("read CA {}", ca_path.display()))?;
        tls = tls.ca_certificate(Certificate::from_pem(pem));
        info!(ca = %ca_path.display(), "using custom CA");
    } else {
        // Still allow system roots
        info!("using system root CAs (pass --ca for self-signed servers)");
    }

    // mTLS
    match (&args.client_cert, &args.client_key) {
        (Some(cert), Some(key)) => {
            let c = tokio::fs::read(cert).await.context("read client cert")?;
            let k = tokio::fs::read(key).await.context("read client key")?;
            tls::validate_identity(&c, &k)?;
            tls = tls.identity(Identity::from_pem(c, k));
            info!("mTLS client identity loaded");
        }
        (None, None) => {}
        _ => bail!("both --client-cert and --client-key are required for mTLS"),
    }

    let channel = Channel::from_shared(endpoint.clone())
        .context("invalid endpoint")?
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(30))
        .tls_config(tls)
        .context("tls config")?
        .connect()
        .await
        .with_context(|| format!("TLS connect to {endpoint}"))?;

    info!(%endpoint, "connected with TLS");
    Ok(ScribeClient::new(channel))
}

async fn send_batch(
    client: &mut ScribeClient<Channel>,
    category: &str,
    messages: Vec<String>,
) -> Result<()> {
    let count = messages.len();
    let entries = messages
        .into_iter()
        .map(|m| LogEntry {
            category: category.to_string(),
            message: m,
            metadata: Default::default(),
            timestamp_ms: 0,
            message_bytes: Vec::new(),
        })
        .collect();

    let req = LogRequest { entries };
    let resp = client.log(req).await?.into_inner();
    info!(accepted = resp.accepted, category = %category, "sent");
    if resp.accepted as usize != count {
        bail!("server accepted {}/{} entries", resp.accepted, count);
    }
    if !resp.error.is_empty() {
        bail!(
            "server accepted {}/{} entries: {}; retry the unaccepted suffix",
            resp.accepted,
            count,
            resp.error
        );
    }
    Ok(())
}
