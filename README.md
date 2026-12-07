# scribe-rs

**A Rust reimplementation of Facebook Scribe for collecting, routing, buffering, and forwarding logs.**

scribe-rs preserves the category-based model of [Facebook Scribe](https://github.com/facebookarchive/scribe) and adds gRPC, TLS/mTLS, Prometheus metrics, and native Rust HDFS connectivity. It accepts legacy Scribe configurations and clients alongside its YAML configuration and gRPC API.

This is an independent project, not affiliated with or endorsed by Meta. Compatibility is tested for the scenarios documented below; it is not a claim of complete behavioral equivalence or production certification.

[Quick start](#build-and-run) · [Compatibility](#compatibility) · [HDFS](#hdfs) · [Delivery semantics](#delivery-semantics) · [Docker](#docker) · [Contributing](#contributing)

## Downloads and releases

Download packaged binaries from [GitHub Releases](https://github.com/nhuhoan/scribe-rs/releases). Automated releases currently target **Linux x86_64** with glibc 2.35+ and OpenSSL 3. Native HDFS support is included; Kerberos additionally requires the system GSSAPI runtime and deployment credentials. Other platforms can build from source.

Each release contains both binaries, example configurations, protocol definitions, documentation, license notices, and `SHA256SUMS`. Download the archive and checksum file into the same directory, verify with `sha256sum --check SHA256SUMS`, then extract the archive and run `bin/scribe-rs --config config/scribe.yaml`.

Maintainers publish by pushing a tag matching the Cargo package version, for example `v0.3.0`. The release workflow runs CI, builds and smoke-tests the release binaries, verifies checksums, and publishes only when all required jobs succeed. A normal push to `main` runs CI without creating a release.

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

## Compatibility

Reference: `facebookarchive/scribe` commit `fcd294faffd1e88af1643a3a8c2359c41713f7c2`. Original example configs are retained under `tests/fixtures/original` with their license notices.

| Capability | Implementation |
|---|---|
| Thrift ingestion | Strict/non-strict TBinaryProtocol + TFramedTransport `Log` |
| Binary messages | Preserved in Thrift forwarding, journals, raw files, ThriftFile and HDFS |
| fb303 | Name/version/status/details, counters, options, aliveSince, reinitialize, shutdown, empty default CPU profile |
| Routing | Exact, longest prefix, default; legacy category lists and dynamic category models |
| File | Modern escaped TSV or legacy raw output, size/time/duration rotation, retention, `_current` symlink |
| ThriftFile | Apache TFileTransport event framing and chunk padding; optional simple-file mode in legacy config |
| MultiFile/ThriftMultiFile | Per-category child files |
| Category | Dynamic model cloning with bounded children and persisted retry manifests |
| Multi | Fan-out; `report_success=all|any` / YAML `report_all` |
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

Supports nested `<primary>`, `<secondary>`, `<model>`, `<bucket>`, `<bucket0>`… and `<store>` definitions. `category=app*` creates a prefix model; `categories=access error` configures multiple categories. Multiple matching exact/default store definitions become fan-out stores. `new_thread_per_category=yes` retains per-category store behavior using Tokio instead of OS threads.

Local `file`/`thriftfile` options include `file_path`, `sub_directory`, `use_hostname_sub_directory`, `base_filename`, `max_size`, `max_files`, `rotate_period`, `rotate_hour`, `rotate_minute`, `rotate_on_reopen`, `create_symlink`, `base_symlink_name`, `add_newlines`, `write_category`, `write_meta`, `write_stats`, `chunk_size`, `sync` and `use_simple_file`. Rotation periods: `never`, `hourly`, `daily`, or positive durations such as `30s`, `5m`, `2h`, `1d`, `1w`. Legacy retention defaults to unlimited (`max_files=0`).

Legacy file names use `base_filename_00000` or date-prefixed names, with `base_filename_current` pointing at the active file. Raw message bytes are not transformed; newlines are only appended when configured. `write_meta` adds the next-file marker to the old file. `write_stats` writes rotation summaries to `scribe_stats`.

Apache TFileTransport stores native-endian `u32` event lengths (little endian on normal x86/ARM deployments), raw message bytes and zero padding to prevent events crossing chunk boundaries (16 MiB by default). This disk format differs from big-endian TCP TFramedTransport.

### Modern YAML stores

See [config/scribe.yaml](config/scribe.yaml). Supported store type names:

- `file`: four-column escaped TSV (`timestamp_ms`, category, message, metadata JSON).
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

The global fallback buffer wraps every route. `max_total_entries` bounds that route's queue; `max_memory_entries` caps journal chunk entries (also capped internally at 256). Failed writes are journaled before acknowledgment. Optional `buffer.retry` and nested `buffered.retry` accept `interval_secs`, `jitter_secs`, `adaptive`, `min_secs`, `max_secs` and `max_batches`.

`max_msg_per_second: 0` disables message rate limiting. `max_queue_bytes: 0` disables the byte admission threshold. Legacy `max_queue_size` maps to journal bytes and is checked per batch, so concurrent in-flight batches can exceed the threshold. Entry quotas remain enforced by individual buffers.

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

Modern HDFS output creates closed batch files, using temporary-file rename on the native backend. Imported legacy `fs_type=hdfs` configuration preserves base filenames, append after restart, raw/newline/category output and calendar/duration rotation. `webhdfs_url` selects HTTP transport for a legacy HDFS store; otherwise the configured `hdfs://` NameNode RPC endpoint is used. Legacy native/WebHDFS output also writes `write_meta` next-file markers and `scribe_stats` rotation summaries. HDFS symlinks are not created; the archived HDFS implementation has no symlink implementation and its example sets `create_symlink=no`.

Both backends have been tested against a real Hadoop **3.4.1 MiniDFSCluster** with actual NameNode/DataNode processes, reading back bytes and verifying retention and legacy append/restart. Hadoop 0.19 and Kerberos-secured deployments have not been validated here.

### Management and reload

The Thrift port exposes fb303 methods compatible with original management clients. `reinitialize` and `shutdown` are oneway calls, so a rejected reinitialize is reported in server logs/status rather than as a reply. `getCpuProfile` returns an empty profile, matching fb303's default. `setOption` maintains a bounded process-local option map; it does not rewrite store configuration.

SIGHUP/reinitialize reloads store routing only. Reload retains pending records when root/secondary journal locations and affected route identities are preserved. Removing a live route or moving its secondary files is rejected. A failed rebuild attempts to restore the previous routing. Ports, TLS policy, admission limits and flush interval changes require restart. Counters survive reloads, but reset when the process restarts.

## Delivery semantics

`LogResponse.accepted` is the length of the accepted prefix, in request order: entries written/synced locally, accepted by an upstream or durably journaled. Retry only the suffix after a known partial gRPC response. Thrift has only `OK`/`TRY_LATER`, so retrying a partially accepted Thrift batch can duplicate records.

Delivery is **at least once**. A crash between committing a write and deleting its retry journal, or a lost RPC response, can cause duplicates. There are no idempotency keys or cross-store transactions. With `multi`, retry may duplicate successful child writes after another child fails. Network failover can duplicate an ambiguous upstream delivery.

Every admitted write finishes persistence even if its caller disconnects. SIGINT/SIGTERM stops listeners, waits for admitted work and attempts replay; unreplayed journals remain on disk. Dynamic category manifests recover pending children without waiting for new traffic. Corrupt or orphaned route journals stop startup rather than being silently ignored.

Modern YAML fallback buffers use a JSON journal. Legacy `type=buffer` reads/writes the original little-endian framed secondary format directly and replays existing files in place; conversion is no longer mandatory. It preserves `max_size` rotation, `write_category`, `max_queue_length`, `send_buffer`, `flush_streaming` and `bypass_maxqsize_ratio`. Category-directory secondary files from the old daemon can recover without Rust manifests. Never run the old and new daemon against the same secondary directory concurrently.

For an optional offline conversion to a modern JSON route, use:

```bash
python3 scripts/migrate-scribe-buffer.py --category access \
  --destination ROUTE_SPILL_DIR old_buffer_file...
# For alternating framed category + message records:
python3 scripts/migrate-scribe-buffer.py --write-category \
  --destination ROUTE_SPILL_DIR old_buffer_file...
```

The migration tool locks the target spool, preserves source files and binary payloads, and rejects malformed input. Do not import twice. Category names must be UTF-8; message payloads may be arbitrary bytes.

The gRPC schema has an additive `message_bytes` field. When nonempty, it takes precedence over text `message`. Existing text clients remain compatible. Modern TSV escapes binary bytes; raw/ThriftFile output preserves the original payload.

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
```

Connections, admitted concurrent writes and streams are bounded. Idle socket I/O, including incomplete TLS handshakes, is timed out. Category metrics are bounded independently of dynamic store creation (4096 default children). Unknown options and invalid limits fail startup. Do not share local file or spool directories between daemons; exclusive locks reject concurrent owners.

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
# Independent C++ TFileTransport reader (requires libthrift-dev and g++):
g++ -std=c++17 tests/thrift-file-reader.cpp -lthrift -o /tmp/thrift-file-reader
python3 scripts/thrift-file-compat.py /tmp/thrift-file-reader
# Real Hadoop NameNode/DataNode integration; requires Java 17 + Maven:
bash scripts/hdfs-mini-test.sh
```

The included GitHub Actions workflow is configured to run Rust checks on the minimum version and stable, build Docker, check official Thrift clients/C++ file readers, test SIGKILL recovery, and start Hadoop MiniDFSCluster for native/WebHDFS integration.

## Explicit differences from the archived implementation

- Tokio replaces the original thread implementation; Thrift connection pooling is bounded and shared by endpoint. Legacy thread and batching knobs (`target_write_size`, `max_write_interval`, `max_write_size`, `flush_frequency_ms`, `msg_buffer_size`) are accepted as tuning hints; Rust uses its own bounded batching and durable flush policy.
- Modern fallback journals use JSON; legacy configured secondary stores keep the original framing. Both sync fallback data before ACK. Retry after an ambiguous commit remains at-least-once.
- Legacy `flush_streaming` and queue-pressure bypass intentionally permit new records ahead of backlog, matching the selected configuration; leave them disabled when strict backlog order is required.
- The original `thrift_bucket` dynamic updater protocol (`BucketStoreMapping.getMapping`) is implemented with TTL caching, inherited namespaced options and bucket IDs. `smc_service` discovery in the archived public implementation is a stub that always fails; a private Facebook discovery backend cannot be reproduced from that source. Use explicit upstream lists or resolvable endpoints.
- Kerberos security and very old Hadoop versions need deployment-specific verification; only the tested configurations above are claimed.
- Authentication, ACME, idempotent ingestion and published throughput benchmarks remain future work.

## Performance

No comparative throughput or latency benchmarks against the original C++ Scribe have been published for this project. Functional interoperability and recovery tests are not performance benchmarks. Meaningful comparisons must use the same transport, payloads, batching, storage, and acknowledgment/durability policy.

## Contributing

Bug reports, compatibility fixtures, documentation improvements, and reproducible benchmarks are welcome. When reporting an issue, include the scribe-rs version, operating system, a minimal configuration, reproduction steps, and relevant logs with credentials removed. For compatibility issues, identify the original Scribe behavior or configuration being reproduced.

Before submitting a pull request, run the formatting, Clippy, and test commands above. Add regression coverage for behavior changes and document any differences affecting legacy clients, configuration, or file formats. HDFS changes should also pass the MiniDFSCluster test.

## Acknowledgments and license

Inspired by and built for interoperability with Facebook's original Scribe. The reference configuration fixtures and fb303 IDL retain their upstream notices. Thanks to the Apache Thrift, Hadoop, Tokio, tonic, and hdfs-native communities.

Licensed under Apache-2.0; see [LICENSE](LICENSE).


### fb303 counters and remaining verification limits

The server reports `scribe_overall:` counters plus bounded category counters, including `received good`, blank categories, denied rate/queue requests, replay/requeue counts and intentional `null` ignores. Compatibility names are exposed alongside modern status fields. These describe Rust execution paths; timing/counting granularity can differ from the old asynchronous queue implementation. Rejected reloads and downstream failures are logged.

Crash tests verify acknowledged secondary entries survive **SIGKILL** and replay after restart. This does not simulate sudden power loss, controller write-cache behavior or every possible crash instruction boundary. No claim is made that all deployment/storage failure modes or long-running performance profiles have been tested. The default build and no-native-HDFS build are checked; Docker remains a CI build when Docker CLI is unavailable locally.
