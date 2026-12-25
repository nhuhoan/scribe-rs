# Changelog

Versions with a suffix such as `-beta.1` are pre-releases. Defaults can change between 0.x versions.

## 0.4.0-beta.1 - 2026-12-25

### Changed defaults: read before upgrading

- **Legacy `key=value` configurations acknowledge records from memory by default**, like the original Scribe. A crash loses acknowledged records that are still queued. Set `ack_mode=durable` to keep the 0.3.0 behavior of syncing to disk before acknowledging. YAML configurations stay durable unless a store is wrapped in `queue`.
- Thrift `shutdown`, `reinitialize` and `setOption` are accepted from loopback only. Set `thrift_admin=any` to accept them from every client.
- Release binaries need glibc 2.34 or newer instead of 2.35, so they run on RHEL, Rocky and Alma 9.

### Added

- `ack_mode`, and batching with `target_write_size` and `max_write_interval` as in the original.
- YAML store types `queue`, `besteffort` and `failover`; `must_succeed=no` and `replay_buffer=no` in legacy files.
- `scripts/compare-original.py`, which compares files, counters and status with the original `scribed`.
- `benchmarks/`, and measured results in the README.

### Performance

- Records are moved instead of copied between the network, the queue and the file store, and share route lookups and counter updates per batch. File output uses one write call per block. See the README for results and trade-offs.

### Fixed

- Thrift replies no longer wait about 40 ms because of delayed TCP acknowledgments.
- The server survives running out of file descriptors.
- More legacy options have the same effect as in the original; the README lists the remaining differences.

## 0.3.0 - 2026-12-07

- First public release: Thrift and gRPC ingestion, legacy Scribe configurations, durable buffering, HDFS.
