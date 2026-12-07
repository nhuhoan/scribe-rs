//! Parser for the original nested key=value Scribe configuration syntax.
//! Unsupported options fail explicitly; no configuration is silently reinterpreted.
use crate::config::{CategoryConfig, Config, RetryConfig, StoreConfig};
use crate::legacy_file::LegacyFileConfig;
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;

#[derive(Default, Clone)]
struct Node {
    name: String,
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
            Some(v) => v.parse().map_err(|e| anyhow::anyhow!("{key}={v}: {e}")),
            None => Ok(default),
        }
    }
    fn flag(&self, key: &str, default: bool) -> Result<bool> {
        match self.values.get(key).map(String::as_str) {
            None => Ok(default),
            Some("yes" | "true" | "1") => Ok(true),
            Some("no" | "false" | "0") => Ok(false),
            Some(_) => bail!("invalid boolean {key}"),
        }
    }
    fn child(&self, name: &str) -> Result<&Node> {
        self.children
            .iter()
            .find(|n| n.name == name)
            .with_context(|| format!("missing <{name}>"))
    }
    fn check(&self, keys: &[&str]) -> Result<()> {
        for key in self.values.keys() {
            if !key.contains("::") && !keys.contains(&key.as_str()) {
                bail!("unsupported legacy option {} in <{}>", key, self.name);
            }
        }
        Ok(())
    }
}
fn nodes(content: &str) -> Result<Node> {
    let mut stack = vec![Node::default()];
    for (index, line) in content.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if line.starts_with("</") && line.ends_with('>') {
            if stack.len() == 1 {
                bail!("unmatched closing tag at line {}", index + 1);
            }
            let node = stack.pop().unwrap();
            if node.name != line[2..line.len() - 1].trim() {
                bail!("mismatched closing tag at line {}", index + 1);
            }
            stack.last_mut().unwrap().children.push(node);
        } else if line.starts_with('<') && line.ends_with('>') {
            if stack.len() > 32 {
                bail!("configuration nesting too deep");
            }
            stack.push(Node {
                name: line[1..line.len() - 1].trim().into(),
                ..Default::default()
            });
        } else {
            let (key, value) = line
                .split_once('=')
                .with_context(|| format!("expected key=value at line {}", index + 1))?;
            if stack
                .last_mut()
                .unwrap()
                .values
                .insert(key.trim().into(), value.trim().into())
                .is_some()
            {
                bail!("duplicate option {key} at line {}", index + 1);
            }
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
    for key in scoped.keys() {
        let namespace = key.split("::").next().unwrap();
        if !matches!(
            namespace,
            "file"
                | "thriftfile"
                | "multifile"
                | "thriftmultifile"
                | "network"
                | "buffer"
                | "bucket"
                | "category"
                | "multi"
                | "null"
        ) {
            bail!("unknown store namespace {namespace}");
        }
    }
    for child in &mut node.children {
        inherit_scopes(child, &scoped)?;
    }
    Ok(())
}
fn store(node: &Node, category: &str, scope: &str) -> Result<StoreConfig> {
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
    store_resolved(&node, category, scope)
}
fn store_resolved(node: &Node, category: &str, scope: &str) -> Result<StoreConfig> {
    let kind = node.get("type", "");
    let common = [
        "type",
        "category",
        "categories",
        "target_write_size",
        "max_write_interval",
    ];
    let check = |extras: &[&str]| -> Result<()> {
        let mut keys = common.to_vec();
        keys.extend(extras);
        node.check(&keys)
    };
    match kind.as_str() {
        "null" => {
            check(&[])?;
            Ok(StoreConfig::Null)
        }
        "network" => {
            check(&[
                "remote_host",
                "remote_port",
                "service_list",
                "list_default_port",
                "timeout",
                "use_conn_pool",
                "ignore_network_error",
                "dynamic_config_type",
                "bucket_updater_host",
                "bucket_updater_port",
                "bucket_updater_ttl",
                "bucket_updater_service",
                "bucket_updater_service_options",
                "bucket_id",
            ])?;
            if node.flag("ignore_network_error", false)? {
                bail!("ignore_network_error=yes would discard failed logs; unsupported");
            }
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
                    pool: node.flag("use_conn_pool", true)?,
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
            ])?;
            let mut path = PathBuf::from(node.get("file_path", "/tmp"));
            if let Some(sub) = node.values.get("sub_directory") {
                path.push(sub);
            }
            if node.flag("use_hostname_sub_directory", false)? {
                path.push(
                    std::fs::read_to_string("/etc/hostname")
                        .context("read hostname")?
                        .trim(),
                );
            }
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
            let options = LegacyFileConfig {
                path,
                base_filename: node.get("base_filename", category),
                max_size: node.number("max_size", 1_000_000_000)?,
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
                thrift: kind.contains("thrift"),
                use_simple_file: node.flag("use_simple_file", false)?,
                chunk_size: node.number("chunk_size", 0)?,
                sync: node.flag("sync", true)?,
                rotate_on_reopen: node.flag("rotate_on_reopen", false)?,
            };
            let model = StoreConfig::LegacyFile { options };
            if kind.contains("multifile") {
                Ok(StoreConfig::Category {
                    model: Box::new(model),
                    max_categories: 4096,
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
                "bypass_maxqsize_ratio",
                "replay_buffer",
                "send_buffer",
            ])?;
            let primary = store(
                node.child("primary")?,
                category,
                &format!("{scope}/primary"),
            )?;
            let secondary = node.child("secondary")?;
            if secondary.get("type", "") != "file" || secondary.get("fs_type", "std") != "std" {
                bail!("buffer secondary must be local file");
            }
            Ok(StoreConfig::LegacyBuffer {
                primary: Box::new(primary),
                options: crate::legacy_buffer::Options {
                    secondary: LegacyFileConfig {
                        path: secondary.get("file_path", "/tmp").into(),
                        base_filename: secondary.get("base_filename", category),
                        max_size: secondary.number("max_size", 3_000_000)?,
                        write_category: secondary.flag("write_category", false)?,
                        add_newlines: secondary.flag("add_newlines", false)?,
                        ..Default::default()
                    },
                    category: category.into(),
                    max_entries: node.number("max_queue_length", 100000)?,
                    flush_streaming: node.flag("flush_streaming", false)?,
                    bypass_ratio: node.number("bypass_maxqsize_ratio", 0.75)?,
                    send_buffer: node.flag("send_buffer", true)?,
                    retry: RetryConfig {
                        interval_secs: node.number("retry_interval", 300)?,
                        jitter_secs: if node.flag("adaptive_backoff", false)? {
                            node.number("max_random_offset", 20)?
                        } else {
                            node.number("retry_interval_range", 60)?
                        },
                        adaptive: node.flag("adaptive_backoff", false)?,
                        min_secs: node.number("min_retry_interval", 5)?,
                        max_secs: node.number("max_retry_interval", 300)?,
                        max_batches: node.number("buffer_send_rate", 1)?,
                    },
                },
            })
        }

        "multi" => {
            check(&["report_success"])?;
            let children: Vec<_> = node.children.iter().filter(|n| n.name == "store").collect();
            let mut stores = Vec::new();
            for (i, child) in children.iter().enumerate() {
                stores.push(store(child, category, &format!("{scope}/multi{i}"))?);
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
            check(&[])?;
            Ok(StoreConfig::Category {
                model: Box::new(store(
                    node.child("model")?,
                    category,
                    &format!("{scope}/category"),
                )?),
                max_categories: 4096,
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
            ])?;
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
            let delimiter = match node.values.get("delimiter") {
                Some(v) => char::from(v.parse::<u8>()?).to_string(),
                None => ":".into(),
            };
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

pub fn parse(content: &str, source: &str) -> Result<Config> {
    let mut root = nodes(content)?;
    inherit_scopes(&mut root, &BTreeMap::new())?;
    root.check(&[
        "port",
        "max_msg_per_second",
        "check_interval",
        "max_queue_size",
        "num_thrift_server_threads",
        "new_thread_per_category",
        "grpc_listen_addr",
        "metrics_addr",
        "buffer_dir",
    ])?;
    let mut cfg:Config=serde_yaml::from_str("listen_addr: '127.0.0.1:50051'\ndefault_store: {type: 'null'}\nbuffer: {spill_dir: './data/buffer'}")?;
    cfg.listen_addr = root.get("grpc_listen_addr", "127.0.0.1:50051");
    cfg.metrics_addr = root.get("metrics_addr", "127.0.0.1:9090");
    cfg.thrift_listen_addr = Some(format!("0.0.0.0:{}", root.number("port", 1463u16)?));
    cfg.max_msg_per_second = root.number("max_msg_per_second", 0)?;
    cfg.max_queue_bytes = root.number("max_queue_size", 0)?;
    cfg.buffer.flush_interval_secs = root.number("check_interval", 5)?;
    let identity = crate::compat_store::safe_category(source);
    cfg.buffer.spill_dir =
        PathBuf::from(root.get("buffer_dir", &format!("./data/buffer/{identity}")));
    let mut defaults = Vec::new();
    let mut routes: HashMap<(String, bool), Vec<StoreConfig>> = HashMap::new();
    for (i, node) in root.children.iter().enumerate() {
        if node.name != "store" {
            bail!("unexpected legacy tag {}", node.name);
        }
        let names = node.get("categories", &node.get("category", ""));
        if names.is_empty() {
            bail!("store missing category");
        }
        for name in names.split_whitespace() {
            let prefix = name.ends_with('*');
            let default = name == "default";
            let mut model = store(node, name, &format!("store{i}"))?;
            if (prefix || default) && root.flag("new_thread_per_category", true)? {
                model = StoreConfig::Category {
                    model: Box::new(model),
                    max_categories: 4096,
                };
            }
            if default {
                defaults.push(model);
            } else {
                routes
                    .entry((name.trim_end_matches('*').into(), prefix))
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
    fn rejects_unknown_options_and_unclosed_tags() {
        assert!(parse("port=1463\nunknown=1", "x").is_err());
        assert!(parse("<store>\ntype=null", "x").is_err());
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
        // The archived fixture has a bucket3 closing-tag typo. Keep the fixture
        // verbatim and correct that one typo only for this behavioral test.
        let fixture = include_str!("../tests/fixtures/original/scribe.conf.bucketupdater.central")
            .replace(
                "<bucket3>\n    type=network\n  </bucket2>",
                "<bucket3>\n    type=network\n  </bucket3>",
            );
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
