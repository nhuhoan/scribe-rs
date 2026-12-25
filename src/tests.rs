use super::*;
use crate::config::{StoreConfig, TlsConfig};
use crate::scribe::scribe_client::ScribeClient;
use crate::scribe::scribe_server::Scribe;
use crate::scribe::{LogEntry, LogRequest, StatusRequest};
use crate::store::Entry;
use std::path::Path;
use tempfile::TempDir;
use tonic::transport::{Channel, ClientTlsConfig};

fn config(root: &Path) -> Config {
    let mut cfg: Config = serde_yaml::from_str(include_str!("../config/scribe.yaml")).unwrap();
    cfg.categories.clear();
    cfg.thrift_listen_addr = None;
    cfg.listen_addr = "127.0.0.1:0".into();
    cfg.default_store = file(root.join("logs"));
    cfg.buffer.spill_dir = root.join("spool");
    cfg
}
fn file(path: std::path::PathBuf) -> StoreConfig {
    StoreConfig::File {
        path,
        max_file_size: 1024 * 1024,
        max_files: 3,
    }
}
fn entry(category: &str, message: &str) -> Entry {
    Entry {
        category: category.into(),
        message: message.into(),
        metadata: Default::default(),
        timestamp_ms: 0,
        message_bytes: Vec::new(),
    }
}
fn logs(path: &Path) -> String {
    std::fs::read_dir(path)
        .unwrap()
        .map(|f| f.unwrap().path())
        .filter(|p| p.extension().is_some_and(|s| s == "log"))
        .map(|p| std::fs::read_to_string(p).unwrap())
        .collect()
}
fn unused_addr() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap().to_string()
}
async fn connect(addr: &str, tls: Option<ClientTlsConfig>) -> Result<ScribeClient<Channel>> {
    let mut endpoint = Channel::from_shared(format!(
        "{}://{addr}",
        if tls.is_some() { "https" } else { "http" }
    ))?
    .connect_timeout(Duration::from_millis(300))
    .timeout(Duration::from_secs(2));
    if let Some(tls) = tls {
        endpoint = endpoint.tls_config(tls)?;
    }
    Ok(ScribeClient::new(endpoint.connect().await?))
}
async fn ready(addr: &str, tls: Option<ClientTlsConfig>) -> Result<ScribeClient<Channel>> {
    for _ in 0..80 {
        if let Ok(client) = connect(addr, tls.clone()).await {
            return Ok(client);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    anyhow::bail!("listener did not become ready: {addr}")
}

#[tokio::test]
async fn exact_then_longest_prefix_then_default_and_shared_status() -> Result<()> {
    let dir = TempDir::new()?;
    let mut cfg = config(dir.path());
    for (name, prefix, dest) in [
        ("app.", true, "short"),
        ("app.pay.", true, "long"),
        ("app.pay.exact", false, "exact"),
    ] {
        cfg.categories.push(config::CategoryConfig {
            name: name.into(),
            prefix,
            store: file(dir.path().join(dest)),
        });
    }
    cfg.limits.max_tracked_categories = 2;
    let router = Arc::new(Router::new(&cfg).await?);
    let service = ScribeService::new(router.clone());
    let clone = service.clone();
    let response = service
        .log(tonic::Request::new(LogRequest {
            entries: vec![
                entry("app.pay.exact", "exact").to_proto(),
                entry("app.pay.other", "long").to_proto(),
                entry("app.other", "short").to_proto(),
                entry("unknown", "default").to_proto(),
            ],
        }))
        .await?
        .into_inner();
    assert_eq!(response.accepted, 4);
    for name in ["exact", "long", "short"] {
        assert!(logs(&dir.path().join(name)).contains(name));
    }
    assert!(logs(&dir.path().join("logs")).contains("default"));
    let status = clone
        .status(tonic::Request::new(StatusRequest {}))
        .await?
        .into_inner();
    assert_eq!(status.total_received, 4);
    assert_eq!(status.total_flushed, 4);
    assert_eq!(status.category_counts.len(), 2);
    Ok(())
}

#[tokio::test]
async fn mixed_destinations_ack_only_contiguous_prefix_and_report_failure() -> Result<()> {
    let dir = TempDir::new()?;
    let mut cfg = config(dir.path());
    cfg.categories.push(config::CategoryConfig {
        name: "bad".into(),
        prefix: false,
        store: file(dir.path().join("bad")),
    });
    let router = Arc::new(Router::new(&cfg).await?);
    std::fs::remove_dir_all(dir.path().join("bad"))?;
    std::fs::write(dir.path().join("bad"), "not a directory")?;
    for e in std::fs::read_dir(&cfg.buffer.spill_dir)? {
        let p = e?.path();
        if p.is_dir() {
            std::fs::remove_dir_all(p)?;
        }
    }
    let response = ScribeService::new(router.clone())
        .log(tonic::Request::new(LogRequest {
            entries: vec![
                entry("ok", "first").to_proto(),
                entry("bad", "second").to_proto(),
                entry("ok", "third").to_proto(),
            ],
        }))
        .await?
        .into_inner();
    assert_eq!(response.accepted, 1);
    assert!(!response.error.is_empty());
    assert!(logs(&dir.path().join("logs")).contains("first"));
    assert!(!logs(&dir.path().join("logs")).contains("third"));
    assert_eq!(router.dropped(), 2);
    Ok(())
}

#[tokio::test]
async fn grpc_stream_partial_failure_and_shutdown_keep_durable_journal() -> Result<()> {
    let dir = TempDir::new()?;
    let mut cfg = config(dir.path());
    cfg.listen_addr = unused_addr();
    cfg.limits.max_batch_entries = 2;
    cfg.buffer.max_total_entries = 1;
    let router = Arc::new(Router::new(&cfg).await?);
    std::fs::remove_dir_all(dir.path().join("logs"))?;
    std::fs::write(dir.path().join("logs"), "blocked")?;
    let (tx, rx) = watch::channel(false);
    let r = router.clone();
    let server_cfg = cfg.clone();
    let server = tokio::spawn(async move { run_grpc(&server_cfg, r, rx).await });
    let mut client = ready(&cfg.listen_addr, None).await?;
    let response = client
        .log_stream(tokio_stream::iter((0..4).map(|n| LogEntry {
            category: "x".into(),
            message: n.to_string(),
            metadata: Default::default(),
            timestamp_ms: 0,
            message_bytes: Vec::new(),
        })))
        .await?
        .into_inner();
    assert_eq!(response.accepted, 1);
    assert!(!response.error.is_empty());
    let status = client.status(StatusRequest {}).await?.into_inner();
    assert_eq!(status.total_buffered, 1);
    assert_eq!(status.total_flushed, 0);
    tx.send(true)?;
    tokio::time::timeout(Duration::from_secs(5), server).await???;
    router.drain().await;
    assert_eq!(router.buffered(), 1);
    assert!(std::fs::read_dir(&cfg.buffer.spill_dir)?.any(|e| e
        .unwrap()
        .path()
        .extension()
        .is_some_and(|s| s == "json")));
    Ok(())
}

#[tokio::test]
async fn tls_reload_rejects_bad_updates_then_accepts_new_certificate_without_resetting_stats(
) -> Result<()> {
    let dir = TempDir::new()?;
    let a = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let b = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, a.serialize_pem()?)?;
    std::fs::write(&key_path, a.serialize_private_key_pem())?;
    let mut cfg = config(dir.path());
    cfg.listen_addr = unused_addr();
    cfg.tls = TlsConfig {
        enabled: true,
        cert_file: Some(cert_path.clone()),
        key_file: Some(key_path.clone()),
        hot_reload: true,
        reload_interval_secs: 1,
        client_ca_file: None,
    };
    let router = Arc::new(Router::new(&cfg).await?);
    let (tx, rx) = watch::channel(false);
    let r = router.clone();
    let c = cfg.clone();
    let server = tokio::spawn(async move { run_grpc(&c, r, rx).await });
    let trust_a = ClientTlsConfig::new()
        .domain_name("localhost")
        .ca_certificate(Certificate::from_pem(a.serialize_pem()?));
    let mut client = ready(&cfg.listen_addr, Some(trust_a.clone())).await?;
    assert_eq!(
        client
            .log(LogRequest {
                entries: vec![entry("tls", "before").to_proto()]
            })
            .await?
            .into_inner()
            .accepted,
        1
    );
    std::fs::write(&cert_path, "invalid certificate")?;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    let mut retained = ready(&cfg.listen_addr, Some(trust_a)).await?;
    assert_eq!(
        retained
            .status(StatusRequest {})
            .await?
            .into_inner()
            .total_received,
        1
    );
    std::fs::write(&key_path, b.serialize_private_key_pem())?;
    std::fs::write(&cert_path, b.serialize_pem()?)?;
    let trust_b = ClientTlsConfig::new()
        .domain_name("localhost")
        .ca_certificate(Certificate::from_pem(b.serialize_pem()?));
    let mut reloaded = ready(&cfg.listen_addr, Some(trust_b)).await?;
    assert_eq!(
        reloaded
            .status(StatusRequest {})
            .await?
            .into_inner()
            .total_received,
        1
    );
    assert_eq!(
        reloaded
            .log(LogRequest {
                entries: vec![entry("tls", "after").to_proto()]
            })
            .await?
            .into_inner()
            .accepted,
        1
    );
    tx.send(true)?;
    tokio::time::timeout(Duration::from_secs(5), server).await???;
    Ok(())
}

#[tokio::test]
async fn network_store_forwards_using_private_ca_and_mutual_tls() -> Result<()> {
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa};
    let dir = TempDir::new()?;
    let mut params = CertificateParams::new(vec![]);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = rcgen::Certificate::from_params(params)?;
    let mut server_params = CertificateParams::new(vec!["localhost".into()]);
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server_cert = rcgen::Certificate::from_params(server_params)?;
    let mut client_params = CertificateParams::new(vec![]);
    client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let client_cert = rcgen::Certificate::from_params(client_params)?;
    let ca_path = dir.path().join("ca.pem");
    let server_path = dir.path().join("server.pem");
    let key_path = dir.path().join("key.pem");
    let client_path = dir.path().join("client.pem");
    let client_key_path = dir.path().join("client-key.pem");
    std::fs::write(&ca_path, ca.serialize_pem()?)?;
    std::fs::write(&server_path, server_cert.serialize_pem_with_signer(&ca)?)?;
    std::fs::write(&key_path, server_cert.serialize_private_key_pem())?;
    std::fs::write(&client_path, client_cert.serialize_pem_with_signer(&ca)?)?;
    std::fs::write(&client_key_path, client_cert.serialize_private_key_pem())?;
    let mut upstream = config(&dir.path().join("upstream"));
    upstream.listen_addr = unused_addr();
    upstream.tls = TlsConfig {
        enabled: true,
        cert_file: Some(server_path),
        key_file: Some(key_path),
        client_ca_file: Some(ca_path.clone()),
        hot_reload: false,
        reload_interval_secs: 1,
    };
    let remote = Arc::new(Router::new(&upstream).await?);
    let (tx, rx) = watch::channel(false);
    let r = remote.clone();
    let c = upstream.clone();
    let server = tokio::spawn(async move { run_grpc(&c, r, rx).await });
    let mut downstream = config(&dir.path().join("downstream"));
    downstream.default_store = StoreConfig::Network {
        addr: format!("https://{}", upstream.listen_addr),
        tls: true,
        ca_file: Some(ca_path),
        domain: Some("localhost".into()),
        client_cert_file: Some(client_path),
        client_key_file: Some(client_key_path),
        timeout_secs: 2,
    };
    let local = Arc::new(Router::new(&downstream).await?);
    assert_eq!(
        local
            .append(vec![entry("remote", "forwarded over mTLS")])
            .await?,
        1
    );
    // An initial connection race may journal the record; both paths must deliver.
    for _ in 0..30 {
        let _ = local.try_flush().await;
        if remote.received() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(remote.received(), 1);
    assert_eq!(local.buffered(), 0);
    assert!(logs(&dir.path().join("upstream/logs")).contains("forwarded over mTLS"));
    tx.send(true)?;
    tokio::time::timeout(Duration::from_secs(5), server).await???;
    Ok(())
}

#[tokio::test]
async fn cancelled_caller_does_not_cancel_an_admitted_write() -> Result<()> {
    use crate::scribe::{LogResponse, StatusResponse};
    use tokio::sync::Notify;
    #[derive(Clone)]
    struct Delayed {
        started: Arc<Notify>,
        release: Arc<Notify>,
    }
    #[tonic::async_trait]
    impl Scribe for Delayed {
        async fn log(
            &self,
            req: tonic::Request<LogRequest>,
        ) -> std::result::Result<tonic::Response<LogResponse>, tonic::Status> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(tonic::Response::new(LogResponse {
                accepted: req.into_inner().entries.len() as u32,
                error: String::new(),
            }))
        }
        async fn log_stream(
            &self,
            _: tonic::Request<tonic::Streaming<LogEntry>>,
        ) -> std::result::Result<tonic::Response<LogResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("test"))
        }
        async fn status(
            &self,
            _: tonic::Request<StatusRequest>,
        ) -> std::result::Result<tonic::Response<StatusResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("test"))
        }
    }
    let service = Delayed {
        started: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (tx, mut rx) = watch::channel(false);
    let mock = service.clone();
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(ScribeServer::new(mock))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stopped(&mut rx),
            )
            .await
    });
    let dir = TempDir::new()?;
    let mut cfg = config(dir.path());
    cfg.default_store =
        serde_yaml::from_str(&format!("type: network\naddr: '{addr}'\ntimeout_secs: 3"))?;
    let router = Arc::new(Router::new(&cfg).await?);
    let r = router.clone();
    let caller = tokio::spawn(async move {
        r.append(vec![entry("test", "finish after disconnect")])
            .await
    });
    tokio::time::timeout(Duration::from_secs(3), service.started.notified()).await?;
    caller.abort();
    let _ = caller.await;
    service.release.notify_one();
    tokio::time::timeout(Duration::from_secs(3), router.drain()).await?;
    assert_eq!(router.flushed(), 1);
    tx.send(true)?;
    server.await??;
    Ok(())
}

#[test]
fn tls_identity_validation_rejects_mismatched_key_and_empty_certificate() -> Result<()> {
    let a = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let b = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    assert!(tls::validate_identity(
        a.serialize_pem()?.as_bytes(),
        b.serialize_private_key_pem().as_bytes()
    )
    .is_err());
    assert!(tls::validate_identity(b"garbage", a.serialize_private_key_pem().as_bytes()).is_err());
    Ok(())
}

#[tokio::test]
async fn removing_a_route_with_pending_data_fails_startup_without_discarding_it() -> Result<()> {
    let dir = TempDir::new()?;
    let mut cfg = config(dir.path());
    cfg.categories.push(config::CategoryConfig {
        name: "pending".into(),
        prefix: false,
        store: file(dir.path().join("failed")),
    });
    let router = Arc::new(Router::new(&cfg).await?);
    std::fs::remove_dir_all(dir.path().join("failed"))?;
    std::fs::write(dir.path().join("failed"), "blocked")?;
    assert_eq!(router.append(vec![entry("pending", "keep me")]).await?, 1);
    assert_eq!(router.buffered(), 1);
    drop(router);
    cfg.categories.clear();
    let error = match Router::new(&cfg).await {
        Ok(_) => panic!("orphan backlog was ignored"),
        Err(e) => e,
    };
    assert!(error.to_string().contains("orphan route journal"));
    let route = std::fs::read_dir(&cfg.buffer.spill_dir)?
        .map(|e| e.unwrap().path())
        .find(|p| p.is_dir())
        .unwrap();
    assert!(std::fs::read_dir(route)?.any(|e| e
        .unwrap()
        .path()
        .extension()
        .is_some_and(|s| s == "json")));
    Ok(())
}

#[tokio::test]
async fn reload_changes_destination_and_preserves_counters_and_restores_failed_update() -> Result<()>
{
    let dir = TempDir::new()?;
    let cfg = config(dir.path());
    let router = Arc::new(Router::new(&cfg).await?);
    router.append(vec![entry("test", "before")]).await?;
    let mut changed = cfg.clone();
    changed.default_store = file(dir.path().join("changed"));
    router.reload(changed.clone()).await?;
    router.append(vec![entry("test", "after")]).await?;
    assert!(logs(&dir.path().join("changed")).contains("after"));
    assert_eq!(router.received(), 2);
    assert_eq!(router.flushed(), 2);
    std::fs::write(dir.path().join("blocked"), "not a directory")?;
    let mut bad = changed;
    bad.default_store = file(dir.path().join("blocked"));
    assert!(router.reload(bad).await.is_err());
    assert_eq!(router.append(vec![entry("test", "restored")]).await?, 1);
    assert!(logs(&dir.path().join("changed")).contains("restored"));
    Ok(())
}

#[tokio::test]
async fn thrift_forward_and_fb303_management_share_real_wire_protocol() -> Result<()> {
    use bytes::{BufMut, BytesMut};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = TempDir::new()?;
    let cfg = config(dir.path());
    let router = Arc::new(Router::new(&cfg).await?);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (tx, rx) = watch::channel(false);
    router.set_control("unused".into(), tx.clone());
    let r = router.clone();
    let server = tokio::spawn(thrift_server::serve(listener, r, rx));
    assert_eq!(
        thrift_server::forward(&addr.to_string(), &[entry("legacy", "wire")]).await?,
        1
    );
    let mut stream = tokio::net::TcpStream::connect(addr).await?;
    let mut data = BytesMut::new();
    data.put_u32(0x80010001);
    data.put_i32(9);
    data.extend_from_slice(b"getStatus");
    data.put_i32(42);
    data.put_u8(0);
    stream.write_u32(data.len() as u32).await?;
    stream.write_all(&data).await?;
    let size = stream.read_u32().await?;
    let mut reply = vec![0; size as usize];
    stream.read_exact(&mut reply).await?;
    assert_eq!(&reply[..4], &0x80010002u32.to_be_bytes());
    assert_eq!(&reply[21..28], &[8, 0, 0, 0, 0, 0, 2]);
    tx.send(true)?;
    server.await??;
    assert_eq!(router.received(), 1);
    Ok(())
}

#[cfg(feature = "native-hdfs")]
#[tokio::test]
#[ignore = "requires Scribe test MiniDFSCluster; set SCRIBE_HDFS_TEST_ENDPOINTS"]
async fn hdfs_native_and_webhdfs_write_real_blocks_read_back_and_enforce_retention() -> Result<()> {
    let endpoints = std::fs::read_to_string(std::env::var("SCRIBE_HDFS_TEST_ENDPOINTS")?)?;
    let mut lines = endpoints.lines();
    let rpc = lines.next().unwrap();
    let http = lines.next().unwrap();
    let client = hdfs_native::ClientBuilder::new().with_url(rpc).build()?;
    for (kind, url) in [("native", rpc), ("web", http)] {
        let path = format!(
            "/scribe-integration/{kind}-{}",
            chrono::Utc::now().timestamp_millis()
        );
        client.mkdirs(&path, 0o755, true).await?;
        let cfg = StoreConfig::Hdfs {
            url: url.into(),
            path: path.clone(),
            max_file_size: 18, // Two nine-byte records per file.
            max_files: 2,
            add_newlines: true,
            write_category: false,
            legacy: None,
        };
        let store = crate::store::build_store(&cfg).await?;
        for n in 0..5 {
            assert_eq!(
                store
                    .append(&[entry("hdfs", &format!("record-{n}"))])
                    .await?,
                1
            );
        }
        let files = client.list_status(&path, false).await?;
        let mut files: Vec<_> = files
            .into_iter()
            .filter(|f| !f.isdir && f.path.ends_with(".log"))
            .collect();
        files.sort_by(|a, b| a.path.cmp(&b.path));
        assert_eq!(files.len(), 2, "{kind} retention");
        let mut data = Vec::new();
        for file in files {
            let mut reader = client.read(&file.path).await?;
            data.extend(reader.read_bytes(file.length).await?);
        }
        assert_eq!(
            String::from_utf8(data)?,
            "record-2\nrecord-3\nrecord-4\n",
            "{kind} payload"
        );
        client.delete(&path, true).await?;
        let legacy_path = format!("{path}-legacy");
        let options = crate::legacy_file::LegacyFileConfig {
            path: legacy_path.clone().into(),
            base_filename: "compat".into(),
            max_size: 1000,
            add_newlines: true,
            create_symlink: false,
            ..Default::default()
        };
        let cfg = StoreConfig::Hdfs {
            url: url.into(),
            path: legacy_path.clone(),
            max_file_size: 1000,
            max_files: 0,
            add_newlines: true,
            write_category: false,
            legacy: Some(Box::new(options)),
        };
        let store = crate::store::build_store(&cfg).await?;
        store.append(&[entry("hdfs", "legacy-one")]).await?;
        store.append(&[entry("hdfs", "legacy-two")]).await?;
        drop(store);
        let store = crate::store::build_store(&cfg).await?;
        store.append(&[entry("hdfs", "legacy-restart")]).await?;
        let file = client
            .list_status(&legacy_path, false)
            .await?
            .into_iter()
            .find(|f| f.path.ends_with("compat_00000"))
            .ok_or_else(|| anyhow::anyhow!("legacy HDFS filename missing"))?;
        let mut reader = client.read(&file.path).await?;
        assert_eq!(
            reader.read_bytes(file.length).await?.as_ref(),
            b"legacy-one\nlegacy-two\nlegacy-restart\n"
        );
        drop(store);
        let mut rotated = cfg.clone();
        if let StoreConfig::Hdfs {
            legacy: Some(options),
            ..
        } = &mut rotated
        {
            options.max_size = 1;
            options.write_meta = true;
            options.write_stats = true;
        }
        let store = crate::store::build_store(&rotated).await?;
        store.append(&[entry("hdfs", "rotate-one")]).await?;
        store.append(&[entry("hdfs", "rotate-two")]).await?;
        let files = client.list_status(&legacy_path, false).await?;
        assert!(
            files.iter().any(|f| f.path.ends_with("scribe_stats")),
            "{kind} stats"
        );
        let original = files
            .iter()
            .find(|f| f.path.ends_with("compat_00000"))
            .unwrap();
        let mut reader = client.read(&original.path).await?;
        let data = reader.read_bytes(original.length).await?;
        assert!(
            String::from_utf8_lossy(&data).contains("scribe_meta<new_logfile>:"),
            "{kind} metadata"
        );
        client.delete(&legacy_path, true).await?;
    }
    Ok(())
}

#[tokio::test]
async fn reload_with_pending_journal_rebinds_destination_and_replays_without_manual_drain(
) -> Result<()> {
    let dir = TempDir::new()?;
    let mut cfg = config(dir.path());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?.to_string();
    drop(listener);
    cfg.default_store = serde_yaml::from_str(&format!(
        "type: thriftnetwork\nservers: ['{addr}']\ntimeout_secs: 1"
    ))?;
    let router = Arc::new(Router::new(&cfg).await?);
    assert_eq!(
        router
            .append(vec![entry("test", "pending-before-reload")])
            .await?,
        1
    );
    assert_eq!(router.buffered(), 1);
    cfg.default_store = file(dir.path().join("reloaded"));
    router.reload(cfg).await?;
    assert_eq!(router.buffered(), 1);
    router.try_flush().await?;
    assert_eq!(router.buffered(), 0);
    assert!(logs(&dir.path().join("reloaded")).contains("pending-before-reload"));
    Ok(())
}

#[tokio::test]
async fn live_reload_preserves_original_secondary_backlog_in_place() -> Result<()> {
    let dir = TempDir::new()?;
    let mut cfg = config(dir.path());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?.to_string();
    drop(listener);
    let options = crate::legacy_buffer::Options {
        secondary: crate::legacy_file::LegacyFileConfig {
            path: dir.path().join("secondary"),
            base_filename: "access".into(),
            ..Default::default()
        },
        category: "access".into(),
        ..Default::default()
    };
    cfg.default_store = StoreConfig::LegacyBuffer {
        primary: Box::new(serde_yaml::from_str(&format!(
            "type: thriftnetwork\nservers: ['{addr}']\ntimeout_secs: 1"
        ))?),
        options: options.clone(),
    };
    let router = Arc::new(Router::new(&cfg).await?);
    assert_eq!(
        router
            .append(vec![entry("access", "old-secondary-backlog")])
            .await?,
        1
    );
    assert_eq!(router.buffered(), 1);
    cfg.default_store = StoreConfig::LegacyBuffer {
        primary: Box::new(StoreConfig::LegacyFile {
            options: crate::legacy_file::LegacyFileConfig {
                path: dir.path().join("new-output"),
                base_filename: "access".into(),
                add_newlines: true,
                ..Default::default()
            },
        }),
        options,
    };
    router.reload(cfg).await?;
    assert_eq!(router.buffered(), 1);
    router.try_flush().await?;
    assert_eq!(router.buffered(), 0);
    assert_eq!(
        std::fs::read(dir.path().join("new-output/access_00000"))?,
        b"old-secondary-backlog\n"
    );
    Ok(())
}

#[tokio::test]
async fn fb303_reports_original_overall_category_and_ignore_counters() -> Result<()> {
    let root = TempDir::new()?;
    let mut cfg = config(root.path());
    cfg.default_store = StoreConfig::Null;
    cfg.max_msg_per_second = 1;
    let router = Arc::new(Router::new(&cfg).await?);
    assert_eq!(
        router
            .append(vec![entry("access", "intentional-ignore")])
            .await?,
        1
    );
    assert!(router
        .append(vec![entry("access", "rate-denied")])
        .await
        .is_err());
    let counters = router.counters();
    assert_eq!(counters["scribe_overall:received good"], 1);
    assert_eq!(counters["access:received good"], 1);
    assert_eq!(counters["scribe_overall:ignored"], 1);
    assert_eq!(counters["scribe_overall:denied for rate"], 1);
    Ok(())
}

/// Destination that hangs until released, then acknowledges and records everything.
struct Gated {
    calls: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
    seen: parking_lot::Mutex<Vec<String>>,
    fail_first: std::sync::atomic::AtomicBool,
}
impl Gated {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
            seen: Default::default(),
            fail_first: true.into(),
        })
    }
}
#[async_trait::async_trait]
impl crate::store::Store for Gated {
    async fn append(&self, entries: &[Entry]) -> Result<usize> {
        if self
            .fail_first
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            anyhow::bail!("down");
        }
        self.calls.add_permits(1);
        self.release.acquire().await?.forget();
        self.seen
            .lock()
            .extend(entries.iter().map(|e| e.message.clone()));
        Ok(entries.len())
    }
}

#[tokio::test]
async fn hung_replay_does_not_block_appends_or_hide_pending_bytes() -> Result<()> {
    use crate::store::{BufferStore, Store};
    let dir = tempfile::tempdir()?;
    let primary = Gated::new();
    let store =
        Arc::new(BufferStore::new(primary.clone(), 256, 100, dir.path().join("spool")).await?);
    assert_eq!(store.append(&[entry("x", "one")]).await?, 1);
    let replay = tokio::spawn({
        let store = store.clone();
        async move { store.try_flush().await }
    });
    primary.calls.acquire().await?.forget(); // Replay is now stuck in the destination.
    let before = store.pending_bytes();
    assert!(before > 0);
    let second = [entry("x", "two")];
    let append = store.append(&second);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), append).await??,
        1
    );
    assert!(store.pending_bytes() > before);
    primary.release.add_permits(10);
    assert_eq!(replay.await??, 2);
    assert_eq!(*primary.seen.lock(), ["one", "two"]);
    assert_eq!((store.pending(), store.pending_bytes()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn fb303_state_changes_are_loopback_only_by_default() -> Result<()> {
    use crate::config::ThriftAdmin;
    let local = Some("127.0.0.1".parse()?);
    let mapped = Some("::ffff:127.0.0.1".parse()?);
    let remote = Some("10.0.0.1".parse()?);
    let default = ThriftAdmin::default();
    assert!(default.allows(local) && default.allows(mapped));
    assert!(!default.allows(remote) && !default.allows(None));
    assert!(ThriftAdmin::Any.allows(remote) && !ThriftAdmin::None.allows(local));
    Ok(())
}

#[tokio::test]
async fn one_flush_drains_a_large_backlog_of_single_messages_in_order() -> Result<()> {
    use crate::store::{BufferStore, Store};
    /// Rejects while down; then accepts at most 100 records per call.
    #[derive(Default)]
    struct Flaky {
        up: std::sync::atomic::AtomicBool,
        seen: parking_lot::Mutex<Vec<String>>,
    }
    #[async_trait::async_trait]
    impl Store for Flaky {
        async fn append(&self, entries: &[Entry]) -> Result<usize> {
            if !self.up.load(std::sync::atomic::Ordering::SeqCst) {
                anyhow::bail!("down");
            }
            let n = entries.len().min(100);
            self.seen
                .lock()
                .extend(entries[..n].iter().map(|e| e.message.clone()));
            Ok(n)
        }
    }
    let dir = tempfile::tempdir()?;
    let primary = Arc::new(Flaky::default());
    let store = BufferStore::new(primary.clone(), 256, 1000, dir.path().join("spool")).await?;
    let mut expected = Vec::new();
    // Single records plus multi-record journals, so partial ACKs split a file.
    for n in 0..60 {
        let batch: Vec<_> = (0..n % 7 + 1)
            .map(|k| entry("x", &format!("{n}-{k}")))
            .collect();
        expected.extend(batch.iter().map(|e| e.message.clone()));
        assert_eq!(store.append(&batch).await?, batch.len());
    }
    assert!(store.try_flush().await.is_err());
    primary.up.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(store.try_flush().await?, expected.len());
    assert_eq!(*primary.seen.lock(), expected);
    assert_eq!((store.pending(), store.pending_bytes()), (0, 0));
    Ok(())
}

#[tokio::test]
async fn concurrent_appends_share_one_write_and_get_their_own_result() -> Result<()> {
    use crate::store::{BufferStore, Store};
    let dir = tempfile::tempdir()?;
    let primary = Gated::new();
    primary
        .fail_first
        .store(false, std::sync::atomic::Ordering::SeqCst);
    let store = Arc::new(BufferStore::new(primary.clone(), 256, 100, dir.path().into()).await?);
    let spawn = |n: usize| {
        let store = store.clone();
        tokio::spawn(async move {
            let batch: Vec<_> = (0..n % 3 + 1)
                .map(|k| entry("x", &format!("{n}-{k}")))
                .collect();
            (batch.len(), store.append(&batch).await)
        })
    };
    let first = spawn(0);
    primary.calls.acquire().await?.forget(); // The first write is in progress.
    let rest: Vec<_> = (1..20).map(spawn).collect();
    tokio::time::sleep(Duration::from_millis(100)).await;
    primary.release.add_permits(2); // Exactly two writes may complete.
    let mut total = 0;
    for task in std::iter::once(first).chain(rest) {
        let (len, result) = tokio::time::timeout(Duration::from_secs(5), task).await??;
        assert_eq!(result?, len);
        total += len;
    }
    let seen = primary.seen.lock();
    assert_eq!(seen.len(), total);
    for n in 0..20 {
        // Each request stays contiguous and in order.
        let at = seen.iter().position(|m| *m == format!("{n}-0")).unwrap();
        for k in 0..n % 3 + 1 {
            assert_eq!(seen[at + k], format!("{n}-{k}"));
        }
    }
    Ok(())
}

#[tokio::test]
async fn group_commit_maps_a_full_journal_to_the_right_callers() -> Result<()> {
    use crate::store::{BufferStore, Store};
    let dir = tempfile::tempdir()?;
    let primary = Gated::new();
    let store = Arc::new(BufferStore::new(primary, 256, 10, dir.path().into()).await?);
    let tasks: Vec<_> = (0..8)
        .map(|n| {
            let store = store.clone();
            tokio::spawn(async move {
                store
                    .append(&[entry("x", &format!("{n}a")), entry("x", &format!("{n}b"))])
                    .await
            })
        })
        .collect();
    let mut accepted = 0;
    for task in tasks {
        accepted += task.await??;
    }
    assert_eq!(accepted, 10);
    assert_eq!(store.pending(), 10);
    Ok(())
}
