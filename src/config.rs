use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::collections::HashSet;
use std::path::PathBuf;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen_addr: String,
    #[serde(default)]
    pub thrift_listen_addr: Option<String>,
    /// Who may call fb303 shutdown, reinitialize and setOption.
    #[serde(default)]
    pub thrift_admin: ThriftAdmin,
    #[serde(default = "default_metrics_addr")]
    pub metrics_addr: String,
    pub default_store: StoreConfig,
    #[serde(default)]
    pub categories: Vec<CategoryConfig>,
    pub buffer: BufferConfig,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default)]
    pub log_json: bool,
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub max_msg_per_second: u64,
    #[serde(default)]
    pub max_queue_bytes: u64,
    /// Deny requests while any in-memory `queue` store holds more than this; 0 is unlimited.
    #[serde(default)]
    pub max_memory_queue_bytes: u64,
    /// Notes about accepted options without effect, logged once logging is available.
    #[serde(skip)]
    pub warnings: Vec<String>,
    /// Loaded from an original configuration file: apply the original's routing and rate rules.
    #[serde(skip)]
    pub legacy: bool,
    /// The configuration did not name a Thrift port.
    #[serde(skip)]
    pub default_port: bool,
    /// Categories without a store are counted as "received bad" and discarded.
    #[serde(skip)]
    pub unmatched_bad: bool,
}

/// Thrift has no authentication, so state-changing calls are local-only by default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThriftAdmin {
    #[default]
    Loopback,
    Any,
    None,
}
impl ThriftAdmin {
    pub fn allows(self, peer: Option<std::net::IpAddr>) -> bool {
        match self {
            Self::Any => true,
            Self::None => false,
            Self::Loopback => peer.is_some_and(|ip| ip.to_canonical().is_loopback()),
        }
    }
}

fn default_metrics_addr() -> String {
    "0.0.0.0:9090".into()
}
fn default_log_level() -> String {
    "info".into()
}
fn default_true() -> bool {
    true
}
fn default_reload_interval() -> u64 {
    30
}
fn default_max_file_size() -> u64 {
    100 * 1024 * 1024
}
fn default_max_files() -> usize {
    10
}
fn default_max_memory() -> usize {
    10_000
}
fn default_flush_interval() -> u64 {
    5
}
fn default_max_total() -> usize {
    100_000
}
fn default_max_categories() -> usize {
    4096
}
fn default_report_all() -> bool {
    true
}
fn default_bucket_type() -> String {
    "key_hash".into()
}
fn default_bucket_delimiter() -> String {
    ":".into()
}
fn default_target_write_size() -> u64 {
    16384
}
fn default_max_write_interval() -> u64 {
    1
}
fn default_best_effort_retry() -> u64 {
    5
}
fn default_timeout() -> u64 {
    10
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub max_batch_entries: usize,
    pub max_entry_bytes: usize,
    pub max_category_bytes: usize,
    pub max_tracked_categories: usize,
    pub max_connections: usize,
    pub request_timeout_secs: u64,
    pub max_frame_bytes: usize,
    /// Close Thrift connections without requests for this long; 0 keeps them open.
    pub thrift_idle_timeout_secs: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_batch_entries: 10_000,
            max_entry_bytes: 1024 * 1024,
            max_category_bytes: 256,
            max_tracked_categories: 1024,
            max_connections: 256,
            request_timeout_secs: 30,
            max_frame_bytes: 4 * 1024 * 1024,
            thrift_idle_timeout_secs: 30,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TlsConfig {
    pub enabled: bool,
    pub cert_file: Option<PathBuf>,
    pub key_file: Option<PathBuf>,
    pub client_ca_file: Option<PathBuf>,
    pub hot_reload: bool,
    pub reload_interval_secs: u64,
}
impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            cert_file: None,
            key_file: None,
            client_ca_file: None,
            hot_reload: default_true(),
            reload_interval_secs: default_reload_interval(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CategoryConfig {
    pub name: String,
    #[serde(default)]
    pub prefix: bool,
    pub store: StoreConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum StoreConfig {
    File {
        path: PathBuf,
        #[serde(default = "default_max_file_size")]
        max_file_size: u64,
        #[serde(default = "default_max_files")]
        max_files: usize,
    },
    Network {
        addr: String,
        #[serde(default)]
        tls: bool,
        #[serde(default)]
        ca_file: Option<PathBuf>,
        #[serde(default)]
        domain: Option<String>,
        #[serde(default)]
        client_cert_file: Option<PathBuf>,
        #[serde(default)]
        client_key_file: Option<PathBuf>,
        #[serde(default = "default_timeout")]
        timeout_secs: u64,
    },
    ThriftNetwork {
        servers: Vec<String>,
        #[serde(default)]
        options: crate::network::Options,
        #[serde(default = "default_timeout")]
        timeout_secs: u64,
    },
    LegacyFile {
        #[serde(flatten)]
        options: crate::legacy_file::LegacyFileConfig,
    },
    Category {
        model: Box<StoreConfig>,
        #[serde(default = "default_max_categories")]
        max_categories: usize,
    },
    LegacyBuffer {
        primary: Box<StoreConfig>,
        options: crate::legacy_buffer::Options,
    },
    Buffered {
        primary: Box<StoreConfig>,
        spill_dir: PathBuf,
        #[serde(default = "default_max_total")]
        max_entries: usize,
        #[serde(default)]
        retry: RetryConfig,
    },
    BucketTree {
        buckets: Vec<StoreConfig>,
        #[serde(default = "default_bucket_type")]
        bucket_type: String,
        #[serde(default = "default_bucket_delimiter")]
        delimiter: String,
        #[serde(default)]
        remove_key: bool,
        #[serde(default)]
        bucket_range: u64,
    },
    Null,
    /// Acknowledge from memory and write in batches (original StoreQueue behavior).
    Queue {
        store: Box<StoreConfig>,
        #[serde(default = "default_target_write_size")]
        target_write_size: u64,
        #[serde(default = "default_max_write_interval")]
        max_write_interval_secs: u64,
        #[serde(default)]
        pause_replay_bytes: Option<u64>,
        /// When false, records of a failed write are counted as lost instead of retried.
        #[serde(default = "default_true")]
        must_succeed: bool,
        /// Do not report WARNING while deliveries fail.
        #[serde(default)]
        quiet: bool,
    },
    /// Write to `secondary` while `primary` fails; nothing is replayed.
    Failover {
        primary: Box<StoreConfig>,
        secondary: Box<StoreConfig>,
        #[serde(default)]
        retry: RetryConfig,
    },
    /// Every occurrence of one `id` is the same store instance.
    #[serde(skip)]
    Shared {
        id: String,
        /// Category under which its counters appear.
        label: String,
        store: Box<StoreConfig>,
    },
    /// Acknowledge and count records the wrapped store fails to accept.
    BestEffort {
        store: Box<StoreConfig>,
        #[serde(default = "default_best_effort_retry")]
        retry_secs: u64,
        #[serde(default)]
        quiet: bool,
    },
    ThriftFile {
        path: PathBuf,
        #[serde(default = "default_max_file_size")]
        max_file_size: u64,
        #[serde(default = "default_max_files")]
        max_files: usize,
        #[serde(default)]
        chunk_size: usize,
    },
    MultiFile {
        path: PathBuf,
        #[serde(default = "default_max_file_size")]
        max_file_size: u64,
        #[serde(default = "default_max_files")]
        max_files: usize,
    },
    ThriftMultiFile {
        path: PathBuf,
        #[serde(default = "default_max_file_size")]
        max_file_size: u64,
        #[serde(default = "default_max_files")]
        max_files: usize,
    },
    Multi {
        stores: Vec<StoreConfig>,
        #[serde(default = "default_report_all")]
        report_all: bool,
    },
    Bucket {
        path: PathBuf,
        num_buckets: usize,
        #[serde(default = "default_bucket_type")]
        bucket_type: String,
        #[serde(default = "default_bucket_delimiter")]
        delimiter: String,
        #[serde(default)]
        remove_key: bool,
        #[serde(default = "default_max_file_size")]
        max_file_size: u64,
        #[serde(default = "default_max_files")]
        max_files: usize,
    },
    Hdfs {
        url: String,
        path: String,
        #[serde(default = "default_max_file_size")]
        max_file_size: u64,
        #[serde(default = "default_max_files")]
        max_files: usize,
        #[serde(default)]
        add_newlines: bool,
        #[serde(default)]
        write_category: bool,
        #[serde(default)]
        legacy: Option<Box<crate::legacy_file::LegacyFileConfig>>,
    },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetryConfig {
    pub interval_secs: u64,
    pub jitter_secs: u64,
    pub adaptive: bool,
    /// First adaptive interval; 0 means min_secs.
    pub start_secs: u64,
    pub min_secs: u64,
    pub max_secs: u64,
    pub max_batches: usize,
}
impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            interval_secs: 0,
            jitter_secs: 0,
            adaptive: false,
            start_secs: 0,
            min_secs: 5,
            max_secs: 300,
            max_batches: 16,
        }
    }
}
impl RetryConfig {
    /// Seconds to wait after a delivery; `current` carries the adaptive interval.
    pub fn next_delay(&self, current: &mut u64, success: bool) -> u64 {
        let jitter = if self.jitter_secs == 0 {
            0
        } else {
            rand::random::<u64>() % (self.jitter_secs + 1)
        };
        if self.adaptive {
            let old = match (*current, self.start_secs) {
                (0, 0) => self.min_secs,
                (0, start) => start,
                (old, _) => old,
            };
            *current = if success {
                old.saturating_sub(2).max(self.min_secs)
            } else {
                (old.saturating_mul(1414) / 1000 + jitter).min(self.max_secs)
            };
        }
        // Only failures wait; after a success the next check continues.
        match (success, self.adaptive) {
            (true, _) => 0,
            (false, true) => *current,
            (false, false) => self.interval_secs + jitter,
        }
    }
    pub fn validate(&self) -> Result<()> {
        if self.min_secs == 0
            || self.max_secs < self.min_secs
            || self.max_batches == 0
            || self.jitter_secs > self.max_secs
            || self.interval_secs > 86400
            || self.max_secs > 86400
        {
            bail!("invalid retry limits");
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BufferConfig {
    #[serde(default = "default_max_memory")]
    pub max_memory_entries: usize,
    pub spill_dir: PathBuf,
    #[serde(default = "default_flush_interval")]
    pub flush_interval_secs: u64,
    #[serde(default = "default_max_total")]
    pub max_total_entries: usize,
    #[serde(default)]
    pub retry: RetryConfig,
}

impl StoreConfig {
    fn validate(&self) -> Result<()> {
        match self {
            Self::File {
                path,
                max_file_size,
                max_files,
            } => {
                if path.as_os_str().is_empty() || *max_file_size == 0 || *max_files == 0 {
                    bail!("file path, max_file_size and max_files must be nonzero");
                }
            }
            Self::LegacyBuffer { primary, options } => {
                primary.validate()?;
                options.validate()?;
            }
            Self::Buffered {
                primary,
                spill_dir,
                max_entries,
                retry,
            } => {
                retry.validate()?;
                primary.validate()?;
                if spill_dir.as_os_str().is_empty() || *max_entries == 0 {
                    bail!("invalid buffered store");
                }
            }
            Self::BucketTree {
                buckets,
                bucket_type,
                delimiter,
                bucket_range,
                ..
            } => {
                if buckets.len() < 2
                    || delimiter.is_empty()
                    || !matches!(
                        bucket_type.as_str(),
                        "context_log" | "random" | "key_hash" | "key_modulo" | "key_range"
                    )
                    || (bucket_type == "key_range" && *bucket_range == 0)
                {
                    bail!("invalid bucket tree");
                }
                for child in buckets {
                    child.validate()?;
                }
            }
            Self::Null => {}
            Self::Queue {
                store,
                max_write_interval_secs,
                ..
            } => {
                if *max_write_interval_secs == 0 || *max_write_interval_secs > 86400 {
                    bail!("queue max_write_interval_secs must be between 1 and 86400");
                }
                store.validate()?;
            }
            Self::Failover {
                primary,
                secondary,
                retry,
            } => {
                retry.validate()?;
                primary.validate()?;
                secondary.validate()?;
            }
            Self::Shared { store, .. } => store.validate()?,
            Self::BestEffort {
                store, retry_secs, ..
            } => {
                if *retry_secs == 0 || *retry_secs > 86400 {
                    bail!("besteffort retry_secs must be between 1 and 86400");
                }
                store.validate()?;
            }
            Self::LegacyFile { options } => options.validate()?,
            Self::Category {
                model,
                max_categories,
            } => {
                if *max_categories == 0 {
                    bail!("max_categories must be positive");
                }
                model.validate()?;
            }
            Self::ThriftNetwork {
                servers,
                timeout_secs,
                options,
            } => {
                options.validate()?;
                if (servers.is_empty() && options.updater.is_none())
                    || servers.iter().any(|s| s.is_empty())
                    || *timeout_secs == 0
                {
                    bail!("invalid Thrift network configuration");
                }
            }
            Self::ThriftFile {
                path,
                max_file_size,
                max_files,
                ..
            }
            | Self::ThriftMultiFile {
                path,
                max_file_size,
                max_files,
            }
            | Self::MultiFile {
                path,
                max_file_size,
                max_files,
            } => {
                if path.as_os_str().is_empty() || *max_file_size == 0 || *max_files == 0 {
                    bail!("file store path, max_file_size and max_files must be nonzero");
                }
            }
            Self::Multi { stores, .. } => {
                if stores.is_empty() {
                    bail!("multi store requires at least one child");
                }
                for child in stores {
                    child.validate()?;
                }
            }
            Self::Bucket {
                path,
                num_buckets,
                bucket_type,
                delimiter,
                max_file_size,
                max_files,
                ..
            } => {
                if path.as_os_str().is_empty()
                    || *num_buckets == 0
                    || *max_file_size == 0
                    || *max_files == 0
                    || delimiter.is_empty()
                {
                    bail!("invalid bucket store configuration");
                }
                if !matches!(
                    bucket_type.as_str(),
                    "context_log" | "random" | "key_hash" | "key_modulo"
                ) {
                    bail!("unsupported bucket_type");
                }
            }
            Self::Hdfs {
                url,
                path,
                max_file_size,
                legacy,
                ..
            } => {
                if let Some(options) = legacy {
                    options.validate()?;
                }
                if url.is_empty() || path.is_empty() || *max_file_size == 0 {
                    bail!("invalid HDFS configuration");
                }
                let url = reqwest::Url::parse(url)?;
                if !matches!(url.scheme(), "http" | "https" | "hdfs") {
                    bail!("HDFS requires http(s) WebHDFS endpoint");
                }
            }
            Self::Network {
                addr,
                tls,
                ca_file,
                domain,
                client_cert_file,
                client_key_file,
                timeout_secs,
            } => {
                if addr.is_empty() || *timeout_secs == 0 {
                    bail!("network addr and timeout_secs must be nonzero");
                }
                if *tls && addr.starts_with("http://") {
                    bail!("network tls conflicts with http:// address");
                }
                let secure = *tls || addr.starts_with("https://");
                if !secure
                    && (ca_file.is_some()
                        || domain.is_some()
                        || client_cert_file.is_some()
                        || client_key_file.is_some())
                {
                    bail!("network TLS options require tls: true or https://");
                }
                if client_cert_file.is_some() != client_key_file.is_some() {
                    bail!("network mTLS requires both certificate and key");
                }
                let url = if addr.contains("://") {
                    addr.clone()
                } else {
                    format!("{}://{addr}", if secure { "https" } else { "http" })
                };
                let endpoint = tonic::transport::Endpoint::from_shared(url)?;
                if !matches!(endpoint.uri().scheme_str(), Some("http" | "https"))
                    || endpoint.uri().host().is_none()
                {
                    bail!("network addr must be an http(s) endpoint");
                }
            }
        }
        Ok(())
    }
}
impl Config {
    pub fn load(path: &str) -> Result<Self> {
        let content =
            std::fs::read_to_string(path).with_context(|| format!("read config: {path}"))?;
        let cfg: Self = if content
            .lines()
            .map(str::trim)
            .find(|s| !s.is_empty() && !s.starts_with('#'))
            .is_some_and(|s| s.starts_with('<') || s.contains('='))
        {
            crate::legacy_config::parse(&content, path)?
        } else {
            serde_yaml::from_str(&content).with_context(|| format!("parse config: {path}"))?
        };
        cfg.validate()?;
        Ok(cfg)
    }
    pub fn validate(&self) -> Result<()> {
        self.listen_addr
            .parse::<std::net::SocketAddr>()
            .context("invalid listen_addr")?;
        self.metrics_addr
            .parse::<std::net::SocketAddr>()
            .context("invalid metrics_addr")?;
        if let Some(addr) = &self.thrift_listen_addr {
            addr.parse::<std::net::SocketAddr>()
                .context("invalid thrift_listen_addr")?;
        }
        self.buffer.retry.validate()?;
        self.default_store.validate()?;
        let mut routes = HashSet::new();
        let mut file_paths = HashSet::new();
        let check_path = |store: &StoreConfig, paths: &mut HashSet<PathBuf>| -> Result<()> {
            if let StoreConfig::File { path, .. } = store {
                let absolute = if path.is_absolute() {
                    path.clone()
                } else {
                    std::env::current_dir()?.join(path)
                };
                let mut normalized = PathBuf::new();
                for part in absolute.components() {
                    match part {
                        std::path::Component::ParentDir => {
                            normalized.pop();
                        }
                        std::path::Component::CurDir => {}
                        other => normalized.push(other.as_os_str()),
                    }
                }
                let normalized = std::fs::canonicalize(&normalized).unwrap_or(normalized);
                if paths
                    .iter()
                    .any(|other| normalized.starts_with(other) || other.starts_with(&normalized))
                {
                    bail!(
                        "file routes must use distinct directories to avoid conflicting rotation"
                    );
                }
                paths.insert(normalized);
            }
            Ok(())
        };
        check_path(&self.default_store, &mut file_paths)?;
        for cat in &self.categories {
            // `*` alone is a valid prefix in original configurations.
            if (cat.name.is_empty() && !(self.legacy && cat.prefix))
                || !routes.insert((&cat.name, cat.prefix))
            {
                bail!("empty or duplicate category route: {}", cat.name);
            }
            cat.store.validate()?;
            check_path(&cat.store, &mut file_paths)?;
        }
        if self.buffer.flush_interval_secs == 0
            || self.buffer.max_memory_entries == 0
            || self.buffer.max_total_entries == 0
            || self.buffer.spill_dir.as_os_str().is_empty()
        {
            bail!("buffer limits, interval and spill_dir must be nonzero (unbounded buffers are unsupported)");
        }
        if self.tls.enabled && (self.tls.cert_file.is_none() || self.tls.key_file.is_none()) {
            bail!("TLS requires cert_file and key_file");
        }
        if self.tls.reload_interval_secs == 0 {
            bail!("reload_interval_secs must be positive");
        }
        let l = &self.limits;
        if l.max_batch_entries > u32::MAX as usize
            || l.max_connections > u32::MAX as usize
            || l.max_connections > tokio::sync::Semaphore::MAX_PERMITS
        {
            bail!("batch/concurrency limits exceed supported range");
        }
        if l.max_batch_entries == 0
            || l.max_entry_bytes == 0
            || l.max_category_bytes == 0
            || l.max_tracked_categories == 0
            || l.max_connections == 0
            || l.request_timeout_secs == 0
            || l.max_frame_bytes == 0
            || (l.max_frame_bytes > 64 * 1024 * 1024 && !self.legacy)
        {
            bail!("all limits must be positive; max_frame_bytes must not exceed 64 MiB");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config() -> Config {
        serde_yaml::from_str(include_str!("../config/scribe.yaml")).unwrap()
    }
    #[test]
    fn shipped_config_validates() {
        config().validate().unwrap();
    }
    #[test]
    fn rejects_zero_intervals_and_unbounded_queue() {
        let mut c = config();
        c.buffer.flush_interval_secs = 0;
        assert!(c.validate().is_err());
        let mut c = config();
        c.buffer.max_total_entries = 0;
        assert!(c.validate().is_err());
        let mut c = config();
        c.tls.reload_interval_secs = 0;
        assert!(c.validate().is_err());
    }
    #[test]
    fn rejects_duplicate_routes_and_missing_tls_identity() {
        let mut c = config();
        c.categories.push(c.categories[0].clone());
        assert!(c.validate().is_err());
        let mut c = config();
        c.tls.enabled = true;
        assert!(c.validate().is_err());
    }
    #[test]
    fn rejects_silently_ignored_tls_and_unknown_options() {
        let c: StoreConfig =
            serde_yaml::from_str("type: network\naddr: http://localhost:1234\ntls: true").unwrap();
        assert!(c.validate().is_err());
        assert!(
            serde_yaml::from_str::<StoreConfig>("type: file\npath: /tmp/logs\nmax_fiels: 10")
                .is_err()
        );
    }
    #[test]
    fn tls_defaults_match_whether_section_is_omitted_or_empty() {
        let a = TlsConfig::default();
        let b: TlsConfig = serde_yaml::from_str("{}").unwrap();
        assert_eq!(a.hot_reload, b.hot_reload);
        assert_eq!(a.reload_interval_secs, b.reload_interval_secs);
    }
}

#[cfg(test)]
mod compatibility_yaml_tests {
    use super::*;
    #[test]
    fn legacyfile_and_nested_store_options_deserialize_and_validate() -> Result<()> {
        let file: StoreConfig = serde_yaml::from_str(
            "type: legacyfile\npath: /tmp/scribe-yaml\nbase_filename: access\nadd_newlines: true",
        )?;
        file.validate()?;
        let multi:StoreConfig=serde_yaml::from_str("type: multi\nreport_all: false\nstores:\n  - type: 'null'\n  - type: thriftfile\n    path: /tmp/events")?;
        multi.validate()?;
        Ok(())
    }
}
