# scribe-rs

[![CI](https://github.com/nhuhoan/scribe-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/nhuhoan/scribe-rs/actions/workflows/ci.yml) [![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

**A Rust reimplementation of Facebook Scribe for collecting, routing, buffering, and forwarding logs.**

scribe-rs preserves the category-based model of [Facebook Scribe](https://github.com/facebookarchive/scribe) and adds gRPC, TLS/mTLS, Prometheus metrics, and native Rust HDFS connectivity. It accepts legacy Scribe configurations and clients alongside its YAML configuration and gRPC API.

This is an independent project, not affiliated with or endorsed by Meta. Compatibility is tested for the scenarios documented below; it is not a claim of complete behavioral equivalence or production certification.

> **Status: beta.** Configuration and defaults can still change between 0.x versions; see [CHANGELOG.md](CHANGELOG.md). Test with your own workload before relying on it in production.

> **Upgrading from 0.3.0:** legacy `key=value` configurations now acknowledge records from memory by default, like the original Scribe, so a crash can lose acknowledged records. Set `ack_mode=durable` to keep the 0.3.0 behavior. YAML configurations are unaffected.

[Quick start](#build-and-run) · [Comparison](#compared-with-the-original-scribe) · [Compatibility](#compatibility) · [HDFS](#hdfs) · [Delivery semantics](#delivery-semantics) · [Docker](#docker) · [Performance](#performance) · [Contributing](#contributing)

## Compared with the original Scribe

The original Scribe is archived and no longer maintained. scribe-rs is meant to read its configuration files, serve its clients and continue its buffer files, and adds what is missing below. "Original" is the public source at the commit named under [Compatibility](#compatibility).

| Feature | Original Scribe (C++) | scribe-rs |
| --- | :---: | :---: |
| **Same in both** | | |
| Thrift port for existing Scribe clients (`Log` API and fb303 management) | ✅ | ✅ |
| `key=value` configuration files | ✅ | ✅ |
| Category, prefix and default routing | ✅ | ✅ |
| `file`, `thriftfile`, `multifile`, `thriftmultifile`, `network`, `buffer`, `bucket`, `multi`, `category`, `null` stores | ✅ | ✅ |
| Disk buffering and replay when the destination is down | ✅ | ✅ |
| Acknowledgment from memory with batched writes | ✅ | ✅ (default for `key=value` files) |
| **Reliability** | | |
| Acknowledgment only after data is synced to disk or accepted upstream | ❌ | ✅ `ack_mode=durable`, YAML default |
| Queues drained on SIGTERM | ❌ (only through fb303 `shutdown`) | ✅ |
| Reload without restart | ✅ fb303 `reinitialize` | ✅ fb303 or SIGHUP, restores the old routing on failure |
| Unreadable buffer data after a crash | Discarded | Kept in a `.corrupt` file |
| Limit on the number of kept log files | ❌ | ✅ `max_files` |
| **Interfaces and security** | | |
| gRPC API with streaming, timestamps and metadata | ❌ | ✅ |
| TLS and mTLS | ❌ | ✅ gRPC only |
| Remote `shutdown` and `reinitialize` blocked by default | ❌ | ✅ |
| Checking who connects to the Thrift port (login or certificate) | ❌ | ❌ restrict by firewall, or use gRPC with mTLS |
| **Operations** | | |
| Prometheus metrics and Grafana dashboard | ❌ (fb303 counters) | ✅ (fb303 counters as well) |
| HDFS | Through libhdfs, needs a JVM | Native Rust client or WebHDFS, no JVM |
| YAML configuration with strict validation | ❌ | ✅ |
| Prebuilt Linux binaries, Dockerfile | ❌ | ✅ |
| **Where the original is ahead** | | |
| Peak memory in our [benchmark](#performance) | 5 to 30 MB | 12 to 78 MB |
| Messages lost on SIGKILL in memory mode, same benchmark | 17 to 80 | 669 to 2,190, at about 2.8 times the message rate |
| Production history | Used at Facebook | Beta |

[Explicit differences](#explicit-differences-from-the-archived-implementation) lists behavior that intentionally differs.

## Downloads and releases

Download packaged binaries from [GitHub Releases](https://github.com/nhuhoan/scribe-rs/releases). Automated releases currently target **Linux x86_64** with glibc 2.34+ (RHEL/Rocky/Alma 9, Ubuntu 22.04, Debian 12 or newer) and OpenSSL 3. Native HDFS support is included; Kerberos additionally requires the system GSSAPI runtime and deployment credentials. Other platforms can build from source.

Each release has an archive with both binaries, example configurations, protocol definitions, the buffer migration script, the Grafana dashboard, this README, the changelog and license notices, plus `SHA256SUMS`. Version 0.3.0 needs glibc 2.35 or newer. Download the archive and checksum file into the same directory, verify with `sha256sum --check SHA256SUMS`, then extract the archive and run `bin/scribe-rs --config config/scribe.yaml`.

Maintainers publish by pushing a tag matching the Cargo package version, for example `v0.4.0-beta.1`; a version with a suffix such as `-beta.1` is published as a pre-release. The release workflow runs CI, builds and smoke-tests the release binaries, verifies checksums, and publishes only when all required jobs succeed. A normal push to `main` runs CI without creating a release.

## Build and run

Requires Rust **1.89+**, `pkg-config` and OpenSSL development libraries (`libssl-dev` on Debian/Ubuntu). A bundled `protoc` is used unless `PROTOC` is set. Native Hadoop RPC support is enabled by default and does not require libhdfs or a JVM at runtime.

```bash
cargo build --locked --release
./target/release/scribe-rs --config config/scribe.yaml
# In another terminal:
./target/release/scribe-client -c access -m 'GET /api 200'
echo 'hello' | ./target/release/scribe-client -c app.example
# Original Scribe key=value configuration is also accepted:
./target/release/scribe-rs --config config/legacy.conf
```

Default YAML endpoints: gRPC `:50051`, Prometheus `:9090/metrics`, Thrift `:1463`. Remove `thrift_listen_addr` to disable Thrift. Legacy config uses its `port` for Thrift and adds gRPC at `127.0.0.1:50051`, metrics at `127.0.0.1:9090`; override those with `grpc_listen_addr` and `metrics_addr`.

> **Security:** clients are not authenticated. `config/scribe.yaml` listens on all interfaces, and a legacy `port` does too, so anyone who can reach the ports can write logs and read metrics. Restrict access with a firewall or loopback addresses, and use [mTLS](#tls-clients-and-metrics) for gRPC across untrusted networks. Thrift and metrics are always plaintext.

## Compatibility

Reference: `facebookarchive/scribe` commit `fcd294faffd1e88af1643a3a8c2359c41713f7c2`. Original example configs are retained under `tests/fixtures/original` with their license notices.

| Capability | Implementation |
|---|---|
| Thrift ingestion | Strict/non-strict TBinaryProtocol + TFramedTransport `Log` |
| Binary messages | Preserved in Thrift forwarding, journals, raw files, ThriftFile and HDFS |
| fb303 | Name/version/status/details, counters, options, aliveSince, reinitialize, shutdown, empty default CPU profile |
| Routing | Exact, prefix (longest first in YAML, original map order in legacy files), default; legacy category lists and dynamic category models |
| File | Modern escaped TSV or legacy raw output, size/time/duration rotation, retention, `_current` symlink |
| ThriftFile | Apache TFileTransport event framing and chunk padding; optional simple-file mode in legacy config |
| MultiFile/ThriftMultiFile | Per-category child files |
| Category | Dynamic model cloning with bounded children and persisted retry manifests |
| Multi | Fan-out; `report_success=all` or `any` / YAML `report_all` |
| Bucket | `context_log`, `random`, `key_hash`, `key_modulo`, `key_range`, failure bucket, delimiter/removal |
| Network | gRPC or original Scribe Thrift; shared bounded connection pools, upstream lists, failover and dynamic bucket mapping |
| Buffer | Modern JSON journals or original little-endian secondary files; in-place replay/checkpointing, restart recovery, retry/backoff and streaming bypass |
| HDFS | Native Hadoop RPC/DataTransfer and WebHDFS; raw output, retention and legacy filenames/append/rotation |
| Runtime configuration | SIGHUP or fb303 reinitialize; drain/rebuild with rollback on failure |
| Overload controls | Message rate, journal byte/entry limits, request/connection/frame/entry/category limits |
| Modern additions | gRPC streaming, structured metadata/timestamps, TLS/mTLS and certificate reload, metrics/dashboard, Docker/CI |

### Original configuration

```ini
port=1464
max_msg_per_second=2000000
max_queue_size=100000000
check_interval=3
<store>
category=default
type=buffer
buffer_send_rate=2
retry_interval=30
retry_interval_range=10
<primary>
type=network
remote_host=central
remote_port=1463
</primary>
<secondary>
type=file
fs_type=std
file_path=/var/spool/scribe
base_filename=forwarded
max_size=3000000
</secondary>
</store>
```

Files that the original loads are meant to load unchanged. Things it silently ignored (unknown options, stray lines, duplicate keys, mismatched closing names) are ignored here too, but reported as startup warnings. Known options with unusable values, such as an unknown store type or `rotate_period=5x`, stop startup; the original ran without that store or option. `smc_service` is rejected, since its public implementation always fails.

`must_succeed=no` on a top-level store discards records of a failed write and counts them as `lost`. `ignore_network_error=yes` does **not** discard anything: as in the original, it only keeps an unreachable upstream from turning the fb303 status to WARNING. A `buffer` with `replay_buffer=no` writes to its `<secondary>`, which may then be any store type, while the primary fails and never replays it.

Supports nested `<primary>`, `<secondary>`, `<model>`, `<bucket>`, `<bucket0>`…, `<store0>`… and `<store>` definitions. `category=app*` creates a prefix model; `categories=access error` configures multiple categories. Multiple matching exact/default store definitions become fan-out stores. With `new_thread_per_category=yes` (default) every category of a list, prefix or default store gets its own copy, written to `file_path/<category>/<category>_00000`; with `no` they share one store.

**Acknowledgment (`ack_mode`).** Like the original, a legacy configuration acknowledges a record once it is queued in memory. Each category store writes its queue when it holds `target_write_size` bytes (16384) or after `max_write_interval` seconds (1), whichever comes first, and requests are denied with `TRY_LATER` while a queue exceeds `max_queue_size` bytes (5000000). Files are flushed to the operating system but not fsynced unless a store sets `sync=yes`. A process crash loses the queued records; a power failure also loses data the kernel has not written back. A graceful stop or reload drains the queues, journaling what cannot be delivered.

Set `ack_mode=durable` to acknowledge only after records are synced or accepted upstream. The two batching options then have no effect, which is logged at startup, and `max_queue_size` instead limits bytes in journals (unlimited when absent). YAML configurations are durable unless a store is wrapped in `queue`.

Local `file`/`thriftfile` options include `file_path`, `sub_directory`, `use_hostname_sub_directory`, `base_filename`, `max_size`, `max_write_size`, `max_files`, `rotate_period`, `rotate_hour`, `rotate_minute`, `rotate_on_reopen`, `create_symlink`, `base_symlink_name`, `add_newlines`, `write_category`, `write_meta`, `write_stats`, `chunk_size`, `sync` and `use_simple_file`. Rotation periods: `never`, `hourly`, `daily`, or positive durations such as `30s`, `5m`, `2h`, `1d`, `1w`. Legacy retention defaults to unlimited (`max_files=0`).

Legacy file names use `base_filename_00000` or date-prefixed names, with `base_filename_current` pointing at the active file. Raw message bytes are not transformed; newlines are only appended when configured. `write_meta` adds the next-file marker to the old file. `write_stats` writes rotation summaries to `scribe_stats`.

Apache TFileTransport stores native-endian `u32` event lengths (little endian on normal x86/ARM deployments), raw message bytes and zero padding to prevent events crossing chunk boundaries (16 MiB by default). This disk format differs from big-endian TCP TFramedTransport.

### Modern YAML stores

Start from [config/scribe.yaml](config/scribe.yaml). `default_store` and `buffer` are required; the snippets below show only the part they describe. Supported store type names:

- `file`: four-column escaped TSV (`timestamp_ms`, category, message, metadata JSON). UTF-8 text stays readable; other bytes become `\xNN`.
- `legacyfile`: raw output with the legacy file options, using `path` rather than `file_path`.
- `thriftfile`: `path`, `max_file_size`, `max_files`, `chunk_size`.
- `multifile`, `thriftmultifile`: `path`, `max_file_size`, `max_files`.
- `category`: `model` store, `max_categories`.
- `multi`: `stores` list, `report_all: true|false`.
- `bucket`: file buckets under `path`, `num_buckets`, `bucket_type`, `delimiter`, `remove_key`, size/retention limits.
- `buckettree`: explicit `buckets` list (bucket 0 first), `bucket_type`, `delimiter`, `remove_key`, `bucket_range`.
- `network`: gRPC forwarding with `addr`, optional TLS credentials and `timeout_secs`.
- `thriftnetwork`: `servers: [host:1463, other:1463]`, `timeout_secs`, optional `options` (`pool`, `pool_size`, `idle_secs`, `updater`).
- `buffered`: nested `primary`, `spill_dir`, `max_entries`, optional `retry`.
- `legacybuffer`: nested `primary` and `options` containing `secondary` legacy-file settings, category, limits and retry policy.
- `hdfs`: native/WebHDFS URL, path, size/retention limits, raw output options.
- `null`: intentional discard, acknowledged as successful.
- `queue`: nested `store`, `target_write_size` (16384), `max_write_interval_secs` (1), `must_succeed` (true; `false` drops and counts records of a failed write), `quiet` (false; `true` keeps failures from setting the fb303 status to WARNING) and `pause_replay_bytes` (unset; postpones backlog replay while the queue holds this much). Acknowledges from memory; set the top-level `max_memory_queue_bytes` to bound it.
- `failover`: `primary`, `secondary`, optional `retry`. Writes to the secondary while the primary fails; records written there are not replayed to the primary.
- `besteffort`: nested `store`, optional `retry_secs` (5). Accepts loss; see below.

```yaml
default_store:
  type: legacyfile
  path: ./data/raw
  base_filename: access
  add_newlines: true
  rotate_period: daily
  rotate_hour: 0
  rotate_minute: 5
  max_size: 1000000000
  max_files: 30
```

The global fallback buffer wraps every route. `max_total_entries` bounds that route's queue; `max_memory_entries` caps journal chunk entries (also capped internally at 256). Failed writes are journaled before acknowledgment. Optional `buffer.retry` and nested `buffered.retry` accept `interval_secs`, `jitter_secs`, `adaptive`, `min_secs`, `max_secs` and `max_batches`. With the default policy (no interval, not adaptive) replay runs until the backlog is empty; `max_batches` bounds a pass only when `interval_secs` or `adaptive` is set.

`max_msg_per_second: 0` disables message rate limiting. `max_queue_bytes: 0` disables the byte admission threshold. Both are checked per batch, so concurrent in-flight batches can exceed the threshold. Legacy `max_queue_size` bounds each memory queue, or journal bytes with `ack_mode=durable`. Entry quotas remain enforced by individual buffers.

**Accepting loss.** For logs that are worth less than disk space or latency, wrap a store in `besteffort`, or use the original `must_succeed=no` on a top-level store. Records that the store does not accept are dropped and **still acknowledged to the client**; they are never journaled. Alert on `scribe_entries_lost_total` or the fb303 `lost` counter, the only record of the loss. A destination that takes over a second to fail is skipped, and probed in the background every `retry_secs`. Other stores do not drop records on purpose, but only durable acknowledgment is at-least-once: a `queue` store, and legacy configurations in the default `ack_mode=memory`, lose queued records in a crash.

```yaml
categories:
  - name: debug
    store:
      type: besteffort
      store: {type: thriftnetwork, servers: ["central:1463"], timeout_secs: 2}
```

### HDFS

```yaml
default_store:
  type: hdfs
  url: hdfs://namenode:8020
  path: /scribedata
  max_file_size: 1000000000
  max_files: 30
  add_newlines: true
  write_category: false
```

Use `url: http://namenode:9870` for WebHDFS (HTTPS also supported). WebHDFS explicitly follows the NameNode's CREATE/APPEND redirect to the DataNode. URL query parameters such as `user.name` are preserved. Native HDFS reads Hadoop environment/configuration through `hdfs-native`; provide the appropriate cluster configuration and credentials. Compile with `--no-default-features` to omit native HDFS while retaining WebHDFS.

Modern HDFS output appends batches to one file until `max_file_size`, then starts another; `max_files` therefore counts full-size files. A restart or failed write also starts a new file. The cluster must permit HDFS append. New files are created through temporary-file rename on the native backend. Imported legacy `fs_type=hdfs` configuration preserves base filenames, append after restart, raw/newline/category output and calendar/duration rotation. `webhdfs_url` selects HTTP transport for a legacy HDFS store; otherwise the configured `hdfs://` NameNode RPC endpoint is used. Legacy native/WebHDFS output also writes `write_meta` next-file markers and `scribe_stats` rotation summaries. HDFS symlinks are not created; the archived HDFS implementation has no symlink implementation and its example sets `create_symlink=no`.

Both backends have been tested against a real Hadoop **3.4.1 MiniDFSCluster** with actual NameNode/DataNode processes, reading back bytes and verifying retention and legacy append/restart. Hadoop 0.19 and Kerberos-secured deployments have not been validated here.

### Management and reload

The Thrift port exposes fb303 methods compatible with original management clients. `reinitialize` and `shutdown` are oneway calls, so a rejected reinitialize is reported in server logs/status rather than as a reply. `getCpuProfile` returns an empty profile, matching fb303's default. Thrift has no authentication, so `shutdown`, `reinitialize` and `setOption` are accepted only from loopback by default. Set `thrift_admin: any` (YAML) or `thrift_admin=any` (legacy) to restore the original open behavior, or `none` to disable them; restrict access at the network level when using `any`. In Docker, use SIGHUP/SIGTERM instead, since port-mapped clients are not loopback.

`setOption` maintains a bounded process-local option map; it does not rewrite store configuration.

SIGHUP/reinitialize reloads store routing only. Reload retains pending records when root/secondary journal locations and affected route identities are preserved. Removing a live route or moving its secondary files is rejected. A failed rebuild attempts to restore the previous routing. Ports, TLS policy and `limits` changes require restart. Counters survive reloads, but reset when the process restarts.

## Delivery semantics

This section describes durable acknowledgment: YAML stores, and legacy configurations with `ack_mode=durable`. In memory mode (the legacy default) `accepted` means queued; see [Original configuration](#original-configuration).

`LogResponse.accepted` is the length of the accepted prefix, in request order: entries written/synced locally, accepted by an upstream or durably journaled. Retry only the suffix after a known partial gRPC response. Thrift has only `OK`/`TRY_LATER`, so retrying a partially accepted Thrift batch can duplicate records.

With durable acknowledgment, delivery is **at least once**. A crash between committing a write and deleting its retry journal, or a lost RPC response, can cause duplicates. There are no idempotency keys or cross-store transactions. With `multi`, retry may duplicate successful child writes after another child fails. Network failover can duplicate an ambiguous upstream delivery.

Every admitted write finishes persistence even if its caller disconnects. SIGINT/SIGTERM stops listeners, waits for admitted work and attempts replay; unreplayed journals remain on disk. Dynamic category manifests recover pending children without waiting for new traffic. Corrupt or orphaned route journals stop startup rather than being silently ignored.

Modern YAML fallback buffers use a JSON journal. Legacy `type=buffer` reads/writes the original little-endian framed secondary format directly and replays existing files in place; conversion is no longer mandatory. It preserves `max_size` rotation, `write_category`, `max_queue_length`, `send_buffer`, `flush_streaming` and `buffer_bypass_max_ratio` (in memory mode, as in the original, replay pauses while the queue exceeds this ratio of `max_queue_size`; in durable mode it applies to `max_queue_length`). Category-directory secondary files from the old daemon can recover without Rust manifests. Never run the old and new daemon against the same secondary directory concurrently.

For an optional offline conversion to a modern JSON route, use:

```bash
python3 scripts/migrate-scribe-buffer.py --category access \
  --destination ROUTE_SPILL_DIR old_buffer_file...
# For alternating framed category + message records:
python3 scripts/migrate-scribe-buffer.py --write-category \
  --destination ROUTE_SPILL_DIR old_buffer_file...
```

The migration tool locks the target spool, preserves source files and binary payloads, and rejects malformed input. Do not import twice. Category names must be UTF-8; message payloads may be arbitrary bytes.

The gRPC schema has an additive `message_bytes` field. When nonempty, it takes precedence over text `message`. Existing text clients remain compatible. Modern TSV escapes only bytes that are not valid UTF-8 (as `\xNN`; a literal backslash is doubled); raw/ThriftFile output preserves the original payload.

## TLS, clients and metrics

```yaml
tls:
  enabled: true
  cert_file: certs/server.pem
  key_file: certs/server-key.pem
  # client_ca_file: certs/ca.pem  # require mTLS
  hot_reload: true
  reload_interval_secs: 30
```

Certificate content is polled and validated before reload. Invalid/mismatched updates keep the current identity. A valid update drains and restarts the gRPC listener; clients must tolerate a reconnect. Thrift and metrics remain plaintext. Authentication is not implemented.

```bash
./target/release/scribe-client --addr https://localhost:50051 \
  --ca certs/ca.pem --client-cert certs/client.pem --client-key certs/client-key.pem \
  -c test -m 'secure hello'
```

The CLI flushes stdin at `--batch-size` (64 by default) or every second and exits unsuccessfully on partial/error responses. It never disables TLS certificate verification.

For grpcurl, pass the schema explicitly; server reflection is not enabled:

```bash
grpcurl -plaintext -import-path proto -proto scribe.proto \
  -d '{}' localhost:50051 scribe.Scribe/Status
```

See [Prometheus/Grafana definitions](deploy/grafana/README.md) and [dashboard](deploy/grafana/scribe-rs-dashboard.json). Status includes gRPC and Thrift traffic. A primary acknowledgment may represent downstream buffering, not final archive storage.

## Limits

```yaml
limits:
  max_batch_entries: 10000
  max_entry_bytes: 1048576
  max_category_bytes: 256
  max_tracked_categories: 1024
  max_connections: 256
  request_timeout_secs: 30
  max_frame_bytes: 4194304
  thrift_idle_timeout_secs: 30
```

Legacy configurations accept what the original accepts: frames up to 256 MiB, any number of messages per request, and idle connections that stay open (`thrift_idle_timeout_secs: 0`; YAML closes them after 30 s). They set the connection and concurrent request limit with `max_conn` (4096 when absent or 0). The soft file descriptor limit is raised to the hard limit at startup.

Connections, admitted concurrent writes and streams are bounded. Idle socket I/O, including incomplete TLS handshakes, is timed out. Category metrics are bounded independently of dynamic store creation (at most 4096 children in YAML by default, 65536 in legacy files). Unknown YAML options and invalid limits fail startup. Do not share local file or spool directories between daemons; exclusive locks reject concurrent owners.

## Docker

```bash
docker build -t scribe-rs:latest .
docker run --rm -p 50051:50051 -p 9090:9090 -p 1463:1463 \
  -v scribe-data:/data scribe-rs:latest
docker compose -f deploy/docker-compose.yml up -d --build
```

The image runs as UID 10001 with working directory/volume `/data`; shipped `./data/...` paths resolve beneath that volume. Custom bind mounts must be writable by that UID. Compose allows 60 seconds for shutdown.

## Verification

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
bash scripts/smoke.sh
# Official Python Apache Thrift interoperability:
python3 -m pip install thrift
python3 scripts/thrift-compat.py
python3 scripts/crash-recovery.py
python3 scripts/resilience.py target/debug
# Same configurations (fixed scenarios and random ones) and input through the original scribed;
# compares files, counters and status:
python3 scripts/compare-original.py /path/to/original/scribed target/debug/scribe-rs
# Independent C++ TFileTransport reader (requires libthrift-dev, libboost-dev and g++):
g++ -std=c++17 tests/thrift-file-reader.cpp -lthrift -o /tmp/thrift-file-reader
python3 scripts/thrift-file-compat.py /tmp/thrift-file-reader
# Real Hadoop NameNode/DataNode integration; requires Java 17 + Maven:
bash scripts/hdfs-mini-test.sh
```

The included GitHub Actions workflow is configured to run Rust checks on the minimum version and stable, build Docker, check official Thrift clients/C++ file readers, test SIGKILL recovery, and start Hadoop MiniDFSCluster for native/WebHDFS integration.

### fb303 counters and remaining verification limits

The server reports `scribe_overall:` counters plus bounded category counters, including `received good`, blank categories, denied rate/queue requests, replay/requeue counts and intentional `null` ignores. Compatibility names are exposed alongside modern status fields. These describe Rust execution paths; timing/counting granularity can differ from the old asynchronous queue implementation. Rejected reloads and downstream failures are logged.

Crash tests verify acknowledged secondary entries survive **SIGKILL** and replay after restart. This does not simulate sudden power loss, controller write-cache behavior or every possible crash instruction boundary. No claim is made that all deployment/storage failure modes or long-running performance profiles have been tested. The default build and no-native-HDFS build are checked; Docker remains a CI build when Docker CLI is unavailable locally.

## Explicit differences from the archived implementation

- Tokio replaces the original thread implementation; Thrift connection pooling is bounded and shared by endpoint. Concurrent requests for one route share a write and, in durable mode, a sync (group commit). `target_write_size` and `max_write_interval` work as in the original in memory mode. `num_thrift_server_threads`, `flush_frequency_ms` and `msg_buffer_size` are accepted without effect, and a startup warning lists any that are set.
- Modern fallback journals use JSON; legacy configured secondary stores keep the original framing. In durable mode both sync fallback data before ACK. An unreadable tail of a secondary file, such as a write torn by a crash, is moved to `<file>.corrupt` and counted as `bytes lost`; the original discards it. Retry after an ambiguous commit remains at-least-once.
- Legacy `flush_streaming` and queue-pressure bypass intentionally permit new records ahead of backlog, matching the selected configuration; leave them disabled when strict backlog order is required.
- The original `thrift_bucket` dynamic updater protocol (`BucketStoreMapping.getMapping`) is implemented with TTL caching, inherited namespaced options and bucket IDs. `smc_service` discovery in the archived public implementation is a stub that always fails; a private Facebook discovery backend cannot be reproduced from that source. Use explicit upstream lists or resolvable endpoints.
- Category names that are not plain file names are encoded in paths, and a broken configuration stops startup instead of running with status WARNING.
- `shutdown` and `reinitialize` over Thrift are accepted from loopback only, unless `thrift_admin=any`; an absent or zero `max_conn` means 4096.
- Quirks of the original that are not reproduced: category copies forgetting `ignore_network_error`, `use_simple_file`, `remove_key` and `bucket_range`; a backlog that waits for a new record of its category after a restart; empty messages that wait for a non-empty one; ThriftFile events larger than a chunk disappearing without a counter (here they count as `lost`); event totals in `scribe_stats` that miss part of a batch.
- Kerberos security and very old Hadoop versions need deployment-specific verification; only the tested configurations above are claimed.
- Authentication, ACME and idempotent ingestion remain future work.

## Performance

scribe-rs 0.4.0-beta.1 compared with the original C++ Scribe on the same server, with the same client and the same legacy configuration. In the default memory mode scribe-rs accepted more messages per second in every file-store configuration tested.

| Messages per request | Connections | Original Scribe, C++ (msg/s) | scribe-rs (msg/s) | Ratio |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 17,223 | 26,764 | **1.6x** |
| 1 | 16 | 32,984 | 191,234 | **5.8x** |
| 100 | 1 | 438,178 | 754,225 | **1.7x** |
| 100 | 16 | 750,275 | 1,760,996 | **2.3x** |
| 1000 | 1 | 468,836 | 1,277,181 | **2.7x** |
| 1000 | 16 | 725,170 | 1,049,531 | **1.4x** |

Request latency and server CPU time in the same runs (lower is better):

| Messages per request | Connections | Server | p50 (ms) | p99 (ms) | CPU per message (µs) |
| ---: | ---: | --- | ---: | ---: | ---: |
| 1 | 1 | Original Scribe (C++) | 0.054 | 0.104 | 39.48 |
| 1 | 1 | scribe-rs | 0.034 | 0.075 | 20.44 |
| 1 | 16 | Original Scribe (C++) | 0.470 | 0.852 | 37.46 |
| 1 | 16 | scribe-rs | 0.021 | 1.173 | 13.91 |
| 100 | 1 | Original Scribe (C++) | 0.194 | 0.327 | 2.18 |
| 100 | 1 | scribe-rs | 0.103 | 0.213 | 1.50 |
| 100 | 16 | Original Scribe (C++) | 1.551 | 5.053 | 4.15 |
| 100 | 16 | scribe-rs | 0.094 | 4.620 | 1.42 |
| 1000 | 1 | Original Scribe (C++) | 1.708 | 2.868 | 2.63 |
| 1000 | 1 | scribe-rs | 0.487 | 0.927 | 0.76 |
| 1000 | 16 | Original Scribe (C++) | 15.826 | 21.392 | 4.31 |
| 1000 | 16 | scribe-rs | 2.040 | 8.208 | 2.75 |

### Trade-offs

- **Overload:** with 16 connections sending as fast as possible, both servers reach `max_queue_size` and reply `TRY_LATER`, scribe-rs more often: 28,797 replies against 5,774 with 100 messages per request, and 21,968 against 5,261 with 1000 (totals of three runs). Denied requests count neither as accepted messages nor in the latencies above. There were none in the other configurations.
- **Memory:** peak resident memory was 12 to 78 MB for scribe-rs and 5 to 30 MB for the original (file store, medians).
- **Crash:** memory mode loses queued records on SIGKILL. In three runs per server scribe-rs lost 669 to 2,190 of about 1.9 million acknowledged messages, the original 17 to 80 of about 0.7 million. `ack_mode=durable` lost none.

`ack_mode=durable` syncs data to disk before acknowledging, which the original cannot do, so its throughput depends on the disk:

| Messages per request | 1 connection (msg/s) | 16 connections (msg/s) |
| ---: | ---: | ---: |
| 1 | 1,356 | 4,780 |
| 100 | 24,051 | 222,461 |
| 1000 | 202,901 | 580,348 |

### Test server

| | |
| --- | --- |
| Machine | KVM virtual machine, 6 vCPUs, 7.5 GiB RAM |
| CPU | Intel Xeon Silver 4210R, 2.40 GHz |
| Storage | 100 GB virtual disk, XFS |
| OS | Rocky Linux 9.7, kernel 5.14.0-611.55.1.el9_7.x86_64 |
| scribe-rs | release build, Rust 1.101.0 |
| Original Scribe | GCC 11.5 with `-O2`, Thrift 0.9.1, Boost 1.55.0, libevent 2.0.22 |

### Method

- Measured on 2026-12-25. Each value is the median of three 2-second runs; the servers took turns.
- Framed Thrift `Log` calls with 200-byte messages in one category. Each connection waits for a reply before its next request and retries after 1 ms on `TRY_LATER`.
- One `file` store with `add_newlines=1`, no rotation, and default batching and queue limits.
- The client ran on the same server and shared its CPUs. Use the numbers to compare the two servers, not as capacity limits.
- After every run the stored lines were counted: no acknowledged message was missing, except in the SIGKILL test.
- Only the null and file stores were benchmarked. Network and HDFS stores, and runs lasting hours, were not.

To repeat it with your own build of the original:

```bash
cargo build --locked --release
g++ -std=c++17 -O2 -pthread benchmarks/load.cpp -o load
python3 benchmarks/bench.py /path/to/original/scribed target/release/scribe-rs ./load full
```

### Checks on the measured version

| Check | Result |
| --- | --- |
| Unit tests | 75 passed |
| `cargo clippy -D warnings`, `cargo fmt --check` | passed |
| `smoke.py`: persistence, metrics, restart, SIGTERM | passed |
| `resilience.py`: reply stalls, file-descriptor exhaustion | passed |
| `thrift-compat.py`: official Python Thrift client, fb303, reload | passed |
| `crash-recovery.py`: SIGKILL and replay of secondary files | passed |
| `compare-original.py`: same behavior as the original `scribed` | 66 of 66 scenarios identical |
| `thrift-file-compat.py`, HDFS MiniDFSCluster integration | run by CI, which must pass before a release is published |

## Contributing

Bug reports, compatibility fixtures, documentation improvements, and reproducible benchmarks are welcome. When reporting an issue, include the scribe-rs version, operating system, a minimal configuration, reproduction steps, and relevant logs with credentials removed. For compatibility issues, identify the original Scribe behavior or configuration being reproduced.

Before submitting a pull request, run the formatting, Clippy, and test commands above. Add regression coverage for behavior changes and document any differences affecting legacy clients, configuration, or file formats. HDFS changes should also pass the MiniDFSCluster test.

## Acknowledgments and license

Inspired by and built for interoperability with Facebook's original Scribe. The reference configuration fixtures and fb303 IDL retain their upstream notices. Thanks to the Apache Thrift, Hadoop, Tokio, tonic, and hdfs-native communities.

Licensed under Apache-2.0; see [LICENSE](LICENSE).
