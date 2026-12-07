# Grafana dashboard for scribe-rs

Import `scribe-rs-dashboard.json` in Grafana and select your Prometheus datasource.

```yaml
scrape_configs:
  - job_name: scribe-rs
    static_configs:
      - targets: ["scribe-rs:9090"]
```

| Metric | Type | Meaning |
|---|---|---|
| `scribe_entries_received_total` | counter | Validated entries in admitted batches, including Thrift |
| `scribe_entries_flushed_total` | counter | Primary-store acknowledgments, including background replay |
| `scribe_log_errors_total` | counter | gRPC submissions with an error or incomplete acceptance |
| `scribe_log_batch_duration_seconds` | histogram | Unary gRPC Log latency |
| `scribe_buffer_entries` | gauge | Pending durable journal entries, refreshed by the flush task |
| `scribe_entries_dropped_total` | counter | Entries rejected from admitted batches; clients may retry |

Counters reset on process restart. A remote primary acknowledgment may indicate upstream buffering. A record may be counted again if an ambiguous failure causes a retry; this system does not deduplicate. TLS reload preserves process counters. The buffered gauge is approximate between flush intervals and includes recovered journals.
