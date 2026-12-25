//! Parser for the original nested key=value Scribe configuration syntax.
//! Files accepted by the original load here too: what it ignored (unknown options, stray lines,
//! duplicate keys, mismatched closing names) is reported as a startup warning.
use crate::config::{CategoryConfig, Config, RetryConfig, StoreConfig};
use crate::legacy_file::LegacyFileConfig;
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::{cell::RefCell, rc::Rc};

#[derive(Default, Clone)]
struct Node {
    /// Shared by the whole tree.
    warnings: Rc<RefCell<Vec<String>>>,
    name: String,
    /// Number of plain <store> children seen so far.
    stores: usize,
    values: BTreeMap<String, String>,
    children: Vec<Node>,
}
impl Node {
    fn get(&self, key: &str, default: &str) -> String {
        self.values
            .get(key)
            .cloned()
            .unwrap_or_else(|| default.into())
    }
    fn number<T: std::str::FromStr>(&self, key: &str, default: T) -> Result<T>
    where
        T::Err: std::fmt::Display,
    {
        match self.values.get(key) {
            Some(v) => {
                // strtoul(…, 0): hexadecimal and octal notation are valid.
                let radix = if let Some(hex) = v.strip_prefix("0x").or(v.strip_prefix("0X")) {
                    u64::from_str_radix(hex, 16).ok()
                } else if v.len() > 1 && v.starts_with('0') {
                    u64::from_str_radix(v, 8).ok()
                } else {
                    None
                };
                radix
                    .map_or_else(|| v.clone(), |n| n.to_string())
                    .parse()
                    .map_err(|e| anyhow::anyhow!("{key}={v}: {e}"))
            }
            None => Ok(default),
        }
    }
    fn flag(&self, key: &str, default: bool) -> Result<bool> {
        match self.values.get(key).map(String::as_str) {
            None => Ok(default),
            Some("yes" | "true" | "1") => Ok(true),
            Some("no" | "false" | "0") => Ok(false),
            // add_newlines and use_simple_file are numbers in the original.
            Some(v) if v.parse::<u64>().is_ok() => Ok(true),
            Some(_) => bail!("invalid boolean {key}"),
        }
    }
    fn child(&self, name: &str) -> Result<&Node> {
        self.children
            .iter()
            .find(|n| n.name == name)
            .with_context(|| format!("missing <{name}>"))
    }
    fn warn(&self, message: String) {
        self.warnings.borrow_mut().push(message);
    }
    fn check(&self, keys: &[&str]) {
        for key in self.values.keys() {
            if !key.contains("::") && !keys.contains(&key.as_str()) {
                self.warn(format!("unknown option {key} in <{}> ignored", self.name));
            }
        }
    }
}
fn nodes(content: &str) -> Result<Node> {
    let mut stack = vec![Node::default()];
    for (index, line) in content.lines().enumerate() {
        let number = index + 1;
        let line = line.split('#').next().unwrap_or_default().trim();
        if line.is_empty() {
            continue;
        }
        let top = stack.last_mut().unwrap();
        if let Some(rest) = line.strip_prefix("</") {
            if stack.len() == 1 {
                bail!("unmatched closing tag at line {number}");
            }
            let mut node = stack.pop().unwrap();
            let parent = stack.last_mut().unwrap();
            let closing = rest.split('>').next().unwrap_or_default().trim();
            if node.name != closing {
                // The original closes the innermost store whatever the name says.
                parent.warn(format!(
                    "line {number}: </{closing}> closes <{}>",
                    node.name
                ));
            }
            // Repeated <store> tags are numbered store0, store1, … as in the original.
            if node.name == "store" {
                node.name = format!("store{}", parent.stores);
                parent.stores += 1;
            }
            if let Some(old) = parent.children.iter().position(|n| n.name == node.name) {
                parent.children.remove(old);
                parent.warn(format!(
                    "line {number}: duplicate <{}>; the last one is used",
                    node.name
                ));
            }
            parent.children.push(node);
        } else if let Some(rest) = line.strip_prefix('<') {
            let Some((name, _)) = rest.split_once('>') else {
                bail!("line {number}: < without >");
            };
            let node = Node {
                name: name.trim().into(),
                warnings: top.warnings.clone(),
                ..Default::default()
            };
            if stack.len() > 32 {
                bail!("configuration nesting too deep");
            }
            stack.push(node);
        } else if let Some((key, value)) = line.split_once('=') {
            let key = key.trim();
            let old = top.values.insert(key.into(), value.trim().into());
            if old.is_some() {
                top.warn(format!(
                    "line {number}: duplicate option {key}; the last value is used"
                ));
            }
        } else {
            top.warn(format!("line {number} ignored: expected key=value"));
        }
    }
    if stack.len() != 1 {
        bail!("unclosed legacy store tag");
    }
    Ok(stack.pop().unwrap())
}
fn inherit_scopes(node: &mut Node, parent: &BTreeMap<String, String>) -> Result<()> {
    for (key, value) in parent {
        node.values
            .entry(key.clone())
            .or_insert_with(|| value.clone());
    }
    let scoped: BTreeMap<_, _> = node
        .values
        .iter()
        .filter(|(k, _)| k.contains("::"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for child in &mut node.children {
        inherit_scopes(child, &scoped)?;
    }
    Ok(())
}
/// Applies inherited `type::option` values to a store.
fn resolved(node: &Node) -> Result<Node> {
    let mut node = node.clone();
    inherit_scopes(&mut node, &BTreeMap::new())?;
    let prefix = format!("{}::", node.get("type", ""));
    let overrides: Vec<_> = node
        .values
        .iter()
        .filter_map(|(key, value)| {
            key.strip_prefix(&prefix)
                .map(|key| (key.to_string(), value.clone()))
        })
        .collect();
    node.values.retain(|key, _| !key.contains("::"));
    for (key, value) in overrides {
        node.values.entry(key).or_insert(value);
    }
    Ok(node)
}
fn store(node: &Node, category: &str, scope: &str) -> Result<StoreConfig> {
    store_resolved(&resolved(node)?, category, scope)
}
/// A top-level store with its queue, which owns the batching and `must_succeed` options.
fn top_store(
    node: &Node,
    category: &str,
    scope: &str,
    max_queue: Option<u64>,
) -> Result<StoreConfig> {
    let node = resolved(node)?;
    let store = store_resolved(&node, category, scope)?;
    let must_succeed = node.flag("must_succeed", true)?;
    if let Some(max_queue) = max_queue {
        return queued(&node, store, max_queue, must_succeed);
    }
    Ok(if must_succeed {
        store
    } else {
        StoreConfig::BestEffort {
            store: Box::new(store),
            retry_secs: 5,
            quiet: quiet(&node)?,
        }
    })
}
/// The original category stores hand over one record at a time, which decides where files
/// rotate and how chunks are padded.
fn record_by_record(mut store: StoreConfig) -> StoreConfig {
    fn apply(store: &mut StoreConfig) {
        match store {
            StoreConfig::LegacyFile { options } => options.max_write_size = 0,
            StoreConfig::LegacyBuffer { primary, .. } => apply(primary),
            StoreConfig::Failover {
                primary, secondary, ..
            } => {
                apply(primary);
                apply(secondary);
            }
            StoreConfig::Multi { stores, .. }
            | StoreConfig::BucketTree {
                buckets: stores, ..
            } => stores.iter_mut().for_each(apply),
            _ => {}
        }
    }
    apply(&mut store);
    store
}
/// `ignore_network_error` only keeps an unreachable upstream out of the fb303 status.
fn quiet(node: &Node) -> Result<bool> {
    match node.get("type", "").as_str() {
        "network" => node.flag("ignore_network_error", false),
        "buffer" => quiet(&resolved(node.child("primary")?)?),
        _ => Ok(false),
    }
}
/// Buffers that serve several categories must record which one each message belongs to.
fn record_categories(node: &mut Node) {
    let buffer = node.get("type", "") == "buffer";
    for child in &mut node.children {
        if buffer && child.name == "secondary" {
            child.values.insert("write_category".into(), "yes".into());
        }
        record_categories(child);
    }
}
const MEMORY_QUEUE: u64 = 5_000_000;
/// The original never calls fsync; keep that unless a store asks for it.
fn default_no_sync(node: &mut Node) {
    if node.get("type", "").contains("file") && !node.values.keys().any(|k| k.ends_with("sync")) {
        node.values.insert("sync".into(), "no".into());
    }
    node.children.iter_mut().for_each(default_no_sync);
}
/// Whether a node or any descendant sets one of the (possibly namespaced) options.
fn mentions<'a>(node: &Node, options: &[&'a str]) -> Vec<&'a str> {
    let mut found: Vec<_> = options
        .iter()
        .copied()
        .filter(|o| {
            node.values
                .keys()
                .any(|k| k.rsplit("::").next() == Some(*o))
        })
        .collect();
    for child in &node.children {
        found.extend(mentions(child, options));
    }
    found.sort_unstable();
    found.dedup();
    found
}
/// Original StoreQueue: acknowledge from memory, write by size or time.
fn queued(
    node: &Node,
    store: StoreConfig,
    max_queue: u64,
    must_succeed: bool,
) -> Result<StoreConfig> {
    let ratio: f64 = node.number("buffer_bypass_max_ratio", 0.75)?;
    // Under pressure flush_streaming favors new records over the backlog.
    let pause = node.get("type", "") == "buffer" && node.flag("flush_streaming", false)?;
    Ok(StoreConfig::Queue {
        store: Box::new(store),
        must_succeed,
        quiet: quiet(node)?,
        target_write_size: node.number("target_write_size", 16384)?,
        max_write_interval_secs: node.number("max_write_interval", 1u64)?.max(1),
        pause_replay_bytes: (pause && max_queue > 0).then_some((ratio * max_queue as f64) as u64),
    })
}
fn hostname() -> Result<String> {
    #[cfg(unix)]
    let name = rustix::system::uname()
        .nodename()
        .to_string_lossy()
        .into_owned();
    #[cfg(not(unix))]
    let name = std::env::var("COMPUTERNAME").context("read host name")?;
    Ok(name)
}
/// The host name replaces sub_directory. Category copies insert their directory above it.
fn sub_directory(node: &Node) -> Result<String> {
    if node.flag("use_hostname_sub_directory", false)? {
        hostname()
    } else {
        Ok(node.get("sub_directory", ""))
    }
}
fn file_options(node: &Node, category: &str) -> Result<LegacyFileConfig> {
    Ok(LegacyFileConfig {
        path: node.get("file_path", "/tmp").into(),
        sub_directory: sub_directory(node)?,
        base_filename: node.get("base_filename", category),
        max_size: node.number("max_size", 1_000_000_000)?,
        max_write_size: node.number("max_write_size", 1_000_000)?,
        max_files: node.number("max_files", 0)?,
        rotate_period: node.get("rotate_period", "never"),
        rotate_hour: node.number("rotate_hour", 1)?,
        rotate_minute: node.number("rotate_minute", 15)?,
        create_symlink: node.flag("create_symlink", true)?,
        base_symlink_name: node.get("base_symlink_name", ""),
        add_newlines: node.flag("add_newlines", false)?,
        write_category: node.flag("write_category", false)?,
        write_meta: node.flag("write_meta", false)?,
        write_stats: node.flag("write_stats", false)?,
        thrift: node.get("type", "").contains("thrift"),
        use_simple_file: node.flag("use_simple_file", false)?,
        chunk_size: node.number("chunk_size", 0)?,
        sync: node.flag("sync", true)?,
        rotate_on_reopen: node.flag("rotate_on_reopen", false)?,
    })
}
/// The original's delays: `interval - range/2 + rand() % range`, or adaptive growth.
fn retry_options(node: &Node) -> Result<RetryConfig> {
    let adaptive = node.flag("adaptive_backoff", false)?;
    let interval: u64 = node.number("retry_interval", 300)?;
    let range = node.number("retry_interval_range", 60u64)?.min(interval);
    let (mut min, mut max) = (
        node.number("min_retry_interval", 5u64)?.max(1),
        node.number("max_retry_interval", 100u64)?,
    );
    if min > max {
        node.warn("min_retry_interval exceeds max_retry_interval; using 5 and 100".into());
        (min, max) = (5, 100);
    }
    let jitter = if adaptive {
        node.number("max_random_offset", 20u64)?.min(max)
    } else {
        max = max.max(range);
        range
    };
    Ok(RetryConfig {
        interval_secs: interval - range / 2,
        jitter_secs: jitter.saturating_sub(1),
        adaptive,
        start_secs: 5, // Whatever the configured minimum is.
        min_secs: min,
        max_secs: max,
        max_batches: node.number("buffer_send_rate", 1usize)?.max(1),
    })
}
fn store_resolved(node: &Node, category: &str, scope: &str) -> Result<StoreConfig> {
    let kind = node.get("type", "");
    let common = [
        "type",
        "category",
        "categories",
        "target_write_size",
        "max_write_interval",
        "must_succeed",
        "bucket_id",
    ];
    if scope.contains('/') && node.values.contains_key("must_succeed") {
        node.warn("must_succeed applies only to top-level stores; nested value ignored".into());
    }
    let check = |extras: &[&str]| {
        let mut keys = common.to_vec();
        keys.extend(extras);
        node.check(&keys);
    };
    match kind.as_str() {
        "null" => {
            check(&[]);
            Ok(StoreConfig::Null)
        }
        "network" => {
            if node.values.contains_key("smc_service") {
                bail!("smc_service needs a private Facebook service; use service_list");
            }
            check(&[
                "ignore_network_error",
                "remote_host",
                "remote_port",
                "service_list",
                "list_default_port",
                "timeout",
                "use_conn_pool",
                "dynamic_config_type",
                "bucket_updater_host",
                "bucket_updater_port",
                "bucket_updater_ttl",
                "bucket_updater_service",
                "bucket_updater_service_options",
            ]);
            let port = node.number("remote_port", 1463u16)?;
            let updater = match node.values.get("dynamic_config_type").map(String::as_str) {
                None => None,
                Some("thrift_bucket") => {
                    let addr = if let Some(host) = node.values.get("bucket_updater_host") {
                        format!("{host}:{}", node.number("bucket_updater_port", 0u16)?)
                    } else {
                        node.get("bucket_updater_service", "")
                    };
                    Some(crate::network::Updater {
                        addr,
                        category: category.into(),
                        bucket_id: node.number("bucket_id", 0)?,
                        ttl_secs: node.number("bucket_updater_ttl", 60)?,
                    })
                }
                Some(other) => bail!("unsupported dynamic_config_type {other}"),
            };
            let servers = if let Some(list) = node.values.get("service_list") {
                let port = node.number("list_default_port", port)?;
                list.split(|c: char| c.is_whitespace() || c == ',')
                    .filter(|s| !s.is_empty())
                    .map(|s| {
                        if s.contains(':') {
                            s.into()
                        } else {
                            format!("{s}:{port}")
                        }
                    })
                    .collect()
            } else {
                vec![format!("{}:{port}", node.get("remote_host", "localhost"))]
            };
            Ok(StoreConfig::ThriftNetwork {
                servers,
                options: crate::network::Options {
                    // Without use_conn_pool each store keeps its own connection.
                    shared: node.flag("use_conn_pool", false)?,
                    pool_size: if node.flag("use_conn_pool", false)? {
                        4
                    } else {
                        1
                    },
                    timeout_ms: node.number("timeout", 5000u64)?.max(1),
                    updater,
                    ..Default::default()
                },
                timeout_secs: node.number::<u64>("timeout", 5000)?.div_ceil(1000).max(1),
            })
        }
        "file" | "thriftfile" | "multifile" | "thriftmultifile" => {
            check(&[
                "file_path",
                "base_filename",
                "max_size",
                "max_files",
                "rotate_period",
                "rotate_hour",
                "rotate_minute",
                "create_symlink",
                "base_symlink_name",
                "add_newlines",
                "write_category",
                "write_meta",
                "write_stats",
                "fs_type",
                "sub_directory",
                "use_hostname_sub_directory",
                "rotate_on_reopen",
                "chunk_size",
                "use_simple_file",
                "flush_frequency_ms",
                "msg_buffer_size",
                "max_write_size",
                "sync",
                "webhdfs_url",
            ]);
            let path = PathBuf::from(node.get("file_path", "/tmp"));
            if node.get("fs_type", "std") == "hdfs" {
                let parsed = reqwest::Url::parse(path.to_str().context("HDFS path must be UTF8")?)?;
                let endpoint = if let Some(url) = node.values.get("webhdfs_url") {
                    url.clone()
                } else {
                    format!(
                        "hdfs://{}:{}",
                        parsed.host_str().context("HDFS host missing")?,
                        parsed.port().unwrap_or(8020)
                    )
                };
                return Ok(StoreConfig::Hdfs {
                    url: endpoint,
                    path: parsed.path().into(),
                    max_file_size: node.number("max_size", 1_000_000_000u64)?.max(1),
                    max_files: node.number("max_files", 0usize)?,
                    add_newlines: node.flag("add_newlines", false)?,
                    write_category: node.flag("write_category", false)?,
                    legacy: Some(Box::new(LegacyFileConfig {
                        path: parsed.path().into(),
                        sub_directory: sub_directory(node)?,
                        base_filename: node.get("base_filename", category),
                        max_size: node.number("max_size", 1_000_000_000)?,
                        max_files: node.number("max_files", 0)?,
                        rotate_period: node.get("rotate_period", "never"),
                        rotate_hour: node.number("rotate_hour", 1)?,
                        rotate_minute: node.number("rotate_minute", 15)?,
                        create_symlink: node.flag("create_symlink", false)?,
                        add_newlines: node.flag("add_newlines", false)?,
                        write_category: node.flag("write_category", false)?,
                        write_meta: node.flag("write_meta", false)?,
                        write_stats: node.flag("write_stats", false)?,
                        ..Default::default()
                    })),
                });
            }
            if node.get("fs_type", "std") != "std" {
                bail!("unsupported fs_type");
            }
            let options = file_options(node, category)?;
            let model = StoreConfig::LegacyFile { options };
            if kind.contains("multifile") {
                Ok(StoreConfig::Category {
                    model: Box::new(record_by_record(model)),
                    max_categories: MAX_CATEGORIES,
                })
            } else {
                Ok(model)
            }
        }
        "buffer" => {
            check(&[
                "buffer_send_rate",
                "retry_interval",
                "retry_interval_range",
                "adaptive_backoff",
                "min_retry_interval",
                "max_retry_interval",
                "max_random_offset",
                "flush_streaming",
                "max_queue_length",
                "bypass_maxqsize",
                "buffer_bypass_max_ratio",
                "bypass_maxqsize_ratio",
                "replay_buffer",
                "send_buffer",
            ]);
            let primary = store(
                node.child("primary")?,
                category,
                &format!("{scope}/primary"),
            )?;
            let retry = retry_options(node)?;
            let secondary = resolved(node.child("secondary")?)?;
            let replay = node.flag("replay_buffer", node.flag("send_buffer", true)?)?;
            if !replay || secondary.get("type", "") == "null" {
                // Nothing is read back, so the secondary is an ordinary store of any type.
                return Ok(StoreConfig::Failover {
                    primary: Box::new(primary),
                    secondary: Box::new(store_resolved(
                        &secondary,
                        category,
                        &format!("{scope}/secondary"),
                    )?),
                    retry,
                });
            }
            if secondary.get("type", "") != "file" || secondary.get("fs_type", "std") != "std" {
                bail!("buffer secondary must be a local file unless replay_buffer=no");
            }
            // Run the option checks of an ordinary file store.
            store_resolved(&secondary, category, &format!("{scope}/secondary"))?;
            Ok(StoreConfig::LegacyBuffer {
                primary: Box::new(primary),
                options: crate::legacy_buffer::Options {
                    secondary: LegacyFileConfig {
                        // Buffer files are framed: no scheduled rotation, chunks or retention.
                        rotate_period: "never".into(),
                        chunk_size: 0,
                        max_files: 0,
                        ..file_options(&secondary, category)?
                    },
                    category: category.into(),
                    // With a memory queue the backlog on disk is unlimited, as in the original.
                    max_entries: node.number(
                        "max_queue_length",
                        if secondary.flag("sync", true)? {
                            100000
                        } else {
                            0
                        },
                    )?,
                    flush_streaming: node.flag("flush_streaming", false)?,
                    bypass_ratio: node.number(
                        // Earlier scribe-rs releases accepted only the second name.
                        if node.values.contains_key("buffer_bypass_max_ratio") {
                            "buffer_bypass_max_ratio"
                        } else {
                            "bypass_maxqsize_ratio"
                        },
                        0.75,
                    )?,
                    quiet: quiet(node)?,
                    retry,
                },
            })
        }

        "multi" => {
            check(&["report_success"]);
            // store0 is optional; the list ends at the first missing number.
            let mut stores = Vec::new();
            for i in 0..=node.children.len() {
                match node.child(&format!("store{i}")) {
                    Ok(child) => stores.push(store(child, category, &format!("{scope}/multi{i}"))?),
                    Err(_) if i == 0 => {}
                    Err(_) => break,
                }
            }
            if stores.is_empty() {
                bail!("multi store has no <store0> or <store1>");
            }
            let policy = node.get("report_success", "all");
            if !matches!(policy.as_str(), "all" | "any") {
                bail!("invalid report_success");
            }
            Ok(StoreConfig::Multi {
                stores,
                report_all: policy == "all",
            })
        }
        "category" => {
            check(&[]);
            Ok(StoreConfig::Category {
                model: Box::new(record_by_record(store(
                    node.child("model")?,
                    category,
                    &format!("{scope}/category"),
                )?)),
                max_categories: MAX_CATEGORIES,
            })
        }
        "bucket" => {
            check(&[
                "num_buckets",
                "bucket_type",
                "delimiter",
                "remove_key",
                "bucket_range",
                "bucket_subdir",
                "bucket_offset",
                "failure_bucket",
            ]);
            let count = node.number("num_buckets", 1usize)?;
            if count > 10000 {
                bail!("num_buckets exceeds limit");
            }
            let mut buckets = Vec::new();
            if let Ok(template) = node.child("bucket") {
                let path = PathBuf::from(template.get("file_path", "/tmp"));
                let prefix = node.get("bucket_subdir", "bucket");
                let offset = node.number("bucket_offset", 0usize)?;
                for i in 0..=count {
                    let mut child = template.clone();
                    child
                        .values
                        .insert("network::bucket_id".into(), i.to_string());
                    let sub = if i == 0 {
                        node.get("failure_bucket", &format!("{prefix}{offset:03}"))
                    } else {
                        format!("{prefix}{:03}", i + offset)
                    };
                    child
                        .values
                        .insert("file_path".into(), path.join(sub).to_string_lossy().into());
                    buckets.push(store(&child, category, &format!("{scope}/bucket{i}"))?);
                }
            } else {
                for i in 0..=count {
                    let mut child = node.child(&format!("bucket{i}"))?.clone();
                    child
                        .values
                        .insert("network::bucket_id".into(), i.to_string());
                    buckets.push(store(&child, category, &format!("{scope}/bucket{i}"))?);
                }
            }
            let delimiter = match node.number("delimiter", 0u64)? {
                n @ 1..=127 => char::from(n as u8).to_string(),
                128..=255 => bail!("delimiter must be an ASCII code"),
                _ => ":".into(),
            };
            if node.flag("remove_key", false)?
                && node.get("bucket_type", "context_log") == "context_log"
            {
                bail!("bucket_type=context_log does not support remove_key");
            }
            Ok(StoreConfig::BucketTree {
                buckets,
                bucket_type: node.get("bucket_type", "context_log"),
                delimiter,
                remove_key: node.flag("remove_key", false)?,
                bucket_range: node.number("bucket_range", 0)?,
            })
        }
        _ => bail!("unsupported legacy store type {kind}"),
    }
}

/// Distinguishes shared stores of separately parsed configurations.
static PARSED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
const MAX_CATEGORIES: usize = 65536;
/// Default maximum frame of the original's TNonblockingServer.
const MAX_FRAME: usize = 256 * 1024 * 1024;

pub fn parse(content: &str, source: &str) -> Result<Config> {
    let mut root = nodes(content)?;
    inherit_scopes(&mut root, &BTreeMap::new())?;
    root.check(&[
        "port",
        "max_msg_per_second",
        "check_interval",
        "max_queue_size",
        "max_conn",
        "ack_mode",
        "num_thrift_server_threads",
        "new_thread_per_category",
        "thrift_admin",
        "grpc_listen_addr",
        "metrics_addr",
        "buffer_dir",
    ]);
    let mut cfg:Config=serde_yaml::from_str("listen_addr: '127.0.0.1:50051'\ndefault_store: {type: 'null'}\nbuffer: {spill_dir: './data/buffer'}")?;
    cfg.listen_addr = root.get("grpc_listen_addr", "127.0.0.1:50051");
    cfg.legacy = true;
    cfg.default_port = !root.values.contains_key("port");
    // The original accepts whole buffer files in one request and never drops idle peers.
    cfg.limits.max_batch_entries = i32::MAX as usize;
    cfg.limits.max_entry_bytes = MAX_FRAME;
    cfg.limits.max_frame_bytes = MAX_FRAME;
    cfg.limits.max_category_bytes = 65536;
    cfg.limits.thrift_idle_timeout_secs = 0;
    cfg.metrics_addr = root.get("metrics_addr", "127.0.0.1:9090");
    cfg.thrift_listen_addr = Some(format!("0.0.0.0:{}", root.number("port", 1463u16)?));
    cfg.thrift_admin = match root.get("thrift_admin", "loopback").as_str() {
        "loopback" => crate::config::ThriftAdmin::Loopback,
        "any" => crate::config::ThriftAdmin::Any,
        "none" => crate::config::ThriftAdmin::None,
        other => bail!("thrift_admin must be loopback, any or none, not {other}"),
    };
    cfg.max_msg_per_second = root.number("max_msg_per_second", 0)?;
    // The original is unlimited by default. Stay bounded, but far above the YAML default.
    cfg.limits.max_connections = match root.number("max_conn", 0usize)? {
        0 => 4096,
        n => n,
    };
    let memory = match root.get("ack_mode", "memory").as_str() {
        "memory" => true,
        "durable" => false,
        other => bail!("ack_mode must be memory or durable, not {other}"),
    };
    let max_queue = root.number("max_queue_size", MEMORY_QUEUE)?;
    if memory {
        cfg.max_memory_queue_bytes = max_queue;
        root.children.iter_mut().for_each(default_no_sync);
    } else {
        // Here the limit covers journals on disk, which the original default never did.
        cfg.max_queue_bytes = root.number("max_queue_size", 0)?;
    }
    let mut unused = vec![
        "num_thrift_server_threads",
        "flush_frequency_ms",
        "msg_buffer_size",
        "bypass_maxqsize",
    ];
    if !memory {
        unused.extend(["target_write_size", "max_write_interval"]);
    }
    let unused = mentions(&root, &unused);
    if !unused.is_empty() {
        cfg.warnings.push(format!(
            "accepted options without effect{}: {}",
            if memory { "" } else { " with ack_mode=durable" },
            unused.join(", ")
        ));
    }
    cfg.buffer.flush_interval_secs = root.number("check_interval", 5u64)?.max(1);
    let identity = crate::compat_store::safe_category(source);
    cfg.buffer.spill_dir =
        PathBuf::from(root.get("buffer_dir", &format!("./data/buffer/{identity}")));
    let threads = root.flag("new_thread_per_category", true)?;
    let serial = PARSED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut defaults = Vec::new();
    let mut routes: HashMap<(String, bool), Vec<StoreConfig>> = HashMap::new();
    for (i, node) in root.children.iter().enumerate() {
        let listed = node.values.get("categories");
        let single = node.get("category", "");
        let mut names: Vec<&str> = Vec::new();
        names.extend((!single.is_empty()).then_some(single.as_str()));
        names.extend(listed.iter().flat_map(|s| s.split_whitespace()));
        if names.is_empty() {
            bail!("store missing category");
        }
        let model_name = listed.unwrap_or(&single);
        let mut node = node.clone();
        // One store serves all these categories unless each gets its own copy.
        let several = listed.is_some() || single == "default" || single.ends_with('*');
        let shared = several && !threads;
        if shared {
            record_categories(&mut node);
        }
        for name in names {
            let prefix = name.ends_with('*');
            let default = name == "default";
            let model_name = match listed {
                Some(_) => model_name.as_str(),
                None => model_name.strip_suffix('*').unwrap_or(model_name),
            };
            let mut model = top_store(
                &node,
                model_name,
                &format!("store{i}"),
                memory.then_some(max_queue),
            )?;
            if shared {
                model = StoreConfig::Shared {
                    id: format!("{serial}/{i}"),
                    label: model_name.into(),
                    store: Box::new(model),
                };
            } else if prefix || default {
                model = StoreConfig::Category {
                    model: Box::new(model),
                    max_categories: MAX_CATEGORIES,
                };
            } else if listed.is_some() {
                model = crate::compat_store::category_model(&model, name);
            }
            if default {
                defaults.push(model);
            } else {
                routes
                    .entry((name.strip_suffix('*').unwrap_or(name).into(), prefix))
                    .or_default()
                    .push(model);
            }
        }
    }
    let combine = |mut stores: Vec<StoreConfig>| {
        if stores.len() == 1 {
            stores.remove(0)
        } else {
            StoreConfig::Multi {
                stores,
                report_all: true,
            }
        }
    };
    cfg.unmatched_bad = defaults.is_empty();
    if !defaults.is_empty() {
        cfg.default_store = combine(defaults);
    }
    cfg.categories = routes
        .into_iter()
        .map(|((name, prefix), stores)| CategoryConfig {
            name,
            prefix,
            store: combine(stores),
        })
        .collect();
    cfg.categories.sort_by(|a, b| a.name.cmp(&b.name));
    cfg.warnings.extend(root.warnings.take());
    cfg.warnings.sort();
    cfg.warnings.dedup();
    cfg.validate()?;
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_original_client_and_central_examples() -> Result<()> {
        let client="port=1464\nmax_msg_per_second=2000000\ncheck_interval=3\n<store>\ncategory=default\ntype=buffer\ntarget_write_size=20480\nmax_write_interval=1\nbuffer_send_rate=1\nretry_interval=30\nretry_interval_range=10\n<primary>\ntype=network\nremote_host=localhost\nremote_port=1463\n</primary>\n<secondary>\ntype=file\nfile_path=/tmp/scribetest\n</secondary>\n</store>";
        let cfg = parse(client, "test-client")?;
        assert_eq!(cfg.thrift_listen_addr.as_deref(), Some("0.0.0.0:1464"));
        assert!(matches!(cfg.default_store, StoreConfig::Category { .. }));
        let central="port=1463\n<store>\ncategory=ignore*\ntype=null\n</store>\n<store>\ncategory=bucket_me\ntype=bucket\nnum_buckets=5\nbucket_subdir=bucket\nbucket_type=key_hash\ndelimiter=58\n<bucket>\ntype=file\nfile_path=/tmp/bucket\nbase_filename=bucket_me\nmax_size=10000\n</bucket>\n</store>";
        let cfg = parse(central, "central")?;
        assert_eq!(cfg.categories.len(), 2);
        Ok(())
    }
    #[test]
    fn original_loss_connection_and_bypass_options_are_honored() -> Result<()> {
        let text = "port=1463\nack_mode=durable\nmax_conn=900\n<store>\ncategory=a\ntype=network\nremote_host=x\nignore_network_error=yes\n</store>\n<store>\ncategory=b\ntype=file\nmust_succeed=no\n</store>\n<store>\ncategory=c\ntype=buffer\nbuffer_bypass_max_ratio=0.5\n<primary>\ntype=network\nremote_host=x\nignore_network_error=no\n</primary>\n<secondary>\ntype=file\n</secondary>\n</store>";
        let cfg = parse(text, "loss")?;
        cfg.validate()?;
        assert_eq!(cfg.limits.max_connections, 900);
        let find = |name: &str| {
            &cfg.categories
                .iter()
                .find(|c| c.name == name)
                .unwrap()
                .store
        };
        // Only must_succeed=no may lose records; ignore_network_error affects status alone.
        assert!(matches!(find("a"), StoreConfig::ThriftNetwork { .. }));
        assert!(matches!(find("b"), StoreConfig::BestEffort { .. }));
        let StoreConfig::LegacyBuffer { primary, options } = find("c") else {
            panic!("reliable by default");
        };
        assert!(matches!(**primary, StoreConfig::ThriftNetwork { .. }));
        assert_eq!(options.bypass_ratio, 0.5);
        assert_eq!(parse("port=1463", "x")?.limits.max_connections, 4096);
        Ok(())
    }
    #[test]
    fn memory_mode_matches_original_queue_defaults() -> Result<()> {
        let store = "<store>\ncategory=a\ntype=buffer\ntarget_write_size=20480\nmax_write_interval=3\nflush_streaming=yes\nmust_succeed=no\n<primary>\ntype=network\nremote_host=x\nignore_network_error=yes\nmust_succeed=no\n</primary>\n<secondary>\ntype=file\n</secondary>\n</store>\n<store>\ncategory=b\ntype=file\nsync=yes\n</store>\n<store>\ncategory=c\ntype=file\n</store>";
        let cfg = parse(&format!("port=1463\n{store}"), "memory")?;
        cfg.validate()?;
        assert_eq!(
            (cfg.max_memory_queue_bytes, cfg.max_queue_bytes),
            (5_000_000, 0)
        );
        assert_eq!(cfg.warnings.len(), 1, "{:?}", cfg.warnings); // nested must_succeed
        let find = |cfg: &Config, name: &str| {
            let route = cfg.categories.iter().find(|c| c.name == name);
            route.unwrap().store.clone()
        };
        let StoreConfig::Queue {
            store: inner,
            target_write_size: 20480,
            max_write_interval_secs: 3,
            pause_replay_bytes: Some(3_750_000),
            must_succeed: false,
            quiet: true,
        } = find(&cfg, "a")
        else {
            panic!("expected the configured queue");
        };
        let StoreConfig::LegacyBuffer { options, primary } = *inner else {
            panic!("expected a buffer");
        };
        assert!(matches!(*primary, StoreConfig::ThriftNetwork { .. }));
        assert!(!options.secondary.sync && options.quiet);
        assert_eq!(options.secondary.max_size, 1_000_000_000);
        // 300 - 60/2 + rand() % 60
        assert_eq!(
            (options.retry.interval_secs, options.retry.jitter_secs),
            (270, 59)
        );
        assert_eq!((options.max_entries, options.retry.max_secs), (0, 100));
        for (name, synced) in [("b", true), ("c", false)] {
            let StoreConfig::Queue {
                store,
                target_write_size: 16384,
                max_write_interval_secs: 1,
                pause_replay_bytes: None,
                must_succeed: true,
                quiet: false,
            } = find(&cfg, name)
            else {
                panic!("expected original defaults");
            };
            assert!(
                matches!(*store, StoreConfig::LegacyFile { options } if options.sync == synced)
            );
        }
        let cfg = parse(&format!("ack_mode=durable\n{store}"), "durable")?;
        assert!(cfg
            .warnings
            .iter()
            .any(|w| w.contains("max_write_interval, target_write_size")));
        assert_eq!(cfg.max_memory_queue_bytes, 0);
        assert!(matches!(find(&cfg, "a"), StoreConfig::BestEffort { .. }));
        assert!(matches!(find(&cfg, "c"), StoreConfig::LegacyFile { options } if options.sync));
        Ok(())
    }
    #[test]
    fn sloppy_configurations_load_as_in_the_original_but_warn() -> Result<()> {
        let text = "port=1463 # comment\nport=0x5b8\nunknown=1\nstray\ncheck_interval=0\n<store> # c\ncategory=a\ntype=null\n</stroe>";
        let cfg = parse(text, "x")?;
        assert_eq!(cfg.thrift_listen_addr.as_deref(), Some("0.0.0.0:1464"));
        assert_eq!(cfg.buffer.flush_interval_secs, 1);
        for expected in [
            "duplicate option port",
            "unknown option unknown",
            "expected key",
            "</stroe>",
        ] {
            assert!(
                cfg.warnings.iter().any(|w| w.contains(expected)),
                "{expected}"
            );
        }
        assert!(parse("<store>\ntype=null", "x").is_err());
        Ok(())
    }
    #[test]
    fn numbered_multi_children_and_plain_failover_secondaries_are_supported() -> Result<()> {
        for tags in [
            ["store0", "store1"],
            ["store1", "store2"],
            ["store", "store"],
        ] {
            let child = |t: &str| format!("<{t}>\ntype=null\n</{t}>\n");
            let text = format!(
                "ack_mode=durable\n<store>\ncategory=a\ntype=multi\n{}{}</store>",
                child(tags[0]),
                child(tags[1])
            );
            let cfg = parse(&text, "multi")?;
            assert!(
                matches!(&cfg.categories[0].store, StoreConfig::Multi { stores, .. } if stores.len() == 2),
                "{tags:?}"
            );
        }
        let text = "ack_mode=durable\n<store>\ncategory=a\ntype=buffer\nreplay_buffer=no\n<primary>\ntype=network\nremote_host=x\n</primary>\n<secondary>\ntype=network\nremote_host=y\n</secondary>\n</store>";
        let cfg = parse(text, "failover")?;
        assert!(
            matches!(&cfg.categories[0].store, StoreConfig::Failover { secondary, .. } if matches!(**secondary, StoreConfig::ThriftNetwork { .. }))
        );
        Ok(())
    }
    #[test]
    fn category_lists_copy_or_share_one_store_like_the_original() -> Result<()> {
        let store = "ack_mode=durable\n<store>\ncategories=a b\ntype=file\nfile_path=/logs\nsub_directory=s\nbase_filename=all\n</store>";
        let cfg = parse(store, "list")?;
        let StoreConfig::LegacyFile { options } = &cfg.categories[1].store else {
            panic!("expected a file copy");
        };
        assert_eq!(
            (options.path.to_str(), options.base_filename.as_str()),
            (Some("/logs/b"), "b")
        );
        assert_eq!(options.sub_directory, "s");
        let cfg = parse(&format!("new_thread_per_category=no\n{store}"), "list")?;
        let ids: Vec<_> = cfg
            .categories
            .iter()
            .map(|c| match &c.store {
                StoreConfig::Shared { id, .. } => id.clone(),
                other => panic!("expected a shared store, not {other:?}"),
            })
            .collect();
        assert_eq!(ids[0], ids[1]);
        let text = "new_thread_per_category=no\n<store>\ncategory=default\ntype=buffer\n<primary>\ntype=null\n</primary>\n<secondary>\ntype=file\n</secondary>\n</store>";
        let text = format!("{:?}", parse(text, "x")?.default_store);
        assert!(text.contains("write_category: true"), "{text}");
        Ok(())
    }
}

#[cfg(test)]
mod upstream_fixtures {
    #[test]
    fn upstream_examples_parse_without_rewriting_configuration() {
        for (name, content) in [
            (
                "example1",
                include_str!("../tests/fixtures/original/example1.conf"),
            ),
            (
                "example2client",
                include_str!("../tests/fixtures/original/example2client.conf"),
            ),
            (
                "example2central",
                include_str!("../tests/fixtures/original/example2central.conf"),
            ),
            (
                "hdfs_example",
                include_str!("../tests/fixtures/original/hdfs_example.conf"),
            ),
        ] {
            super::parse(content, name).unwrap_or_else(|e| panic!("{name}: {e:#}"));
        }
    }
}

#[cfg(test)]
mod updater_fixture_test {
    #[test]
    fn namespaced_options_and_bucket_ids_inherit_into_network_children() {
        // The archived fixture closes <bucket3> with </bucket2>, which the original accepts.
        let fixture = include_str!("../tests/fixtures/original/scribe.conf.bucketupdater.central");
        // Look at the bare store tree, without the memory queue around it.
        let fixture = format!("ack_mode=durable\n{fixture}");
        let config = super::parse(&fixture, "bucket-updater").unwrap();
        let route = config
            .categories
            .iter()
            .find(|c| c.name == "bucketupdater")
            .unwrap();
        if let crate::config::StoreConfig::BucketTree { buckets, .. } = &route.store {
            for (id, child) in buckets.iter().enumerate().skip(1) {
                if let crate::config::StoreConfig::ThriftNetwork { options, .. } = child {
                    assert_eq!(options.updater.as_ref().unwrap().bucket_id, id as i32);
                } else {
                    panic!("expected network bucket");
                }
            }
        } else {
            panic!("expected bucket tree");
        }
    }
}
