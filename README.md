<div align="center">
  <img src="internal/webui/static/mark.svg" width="64" height="64" alt="Virtue Logs logo">
  <h1>Virtue Logs</h1>
  <p><strong>A fast, crash-safe log database &amp; explorer in one Go binary.</strong></p>
  <p>
    Drop-in API target for <strong>VictoriaLogs v1.57.0</strong> ingestion, LogsQL &amp; admin routes — with its own <code>OVL7</code> columnar engine, synced WAL, built-in RBAC/mTLS/ACME, in-process alerting, and zero-trust migration toolkit.
  </p>
  <p>
    <a href="#benchmarks"><strong>Benchmarks</strong></a> ·
    <a href="#architecture"><strong>Architecture</strong></a> ·
    <a href="#feature-parity--toolkit"><strong>Feature Parity</strong></a> ·
    <a href="#try-it-in-60-seconds"><strong>Quick Start</strong></a> ·
    <a href="#migrate-from-victorialogs"><strong>Migration</strong></a> ·
    <a href="website/index.html"><strong>Comparison Page</strong></a> ·
    <a href="docs/readiness.md"><strong>Readiness Report</strong></a>
  </p>
</div>

> **Note on naming:** Virtue Logs is an independent Go implementation (CLI binaries in this repository currently build as `open-vlogs` and `ov*`). It uses its own storage format — always point it at a fresh data directory and keep your existing database intact while evaluating.

<p align="center">
  <img src="assets/explorer.png" alt="Virtue Logs embedded log explorer showing checkout incident volume chart, facets, and structured events" width="100%">
</p>

---

## Benchmarks

**Results depend on the workload.** On [one million public JSONBench Bluesky events under Linux](docs/linux-jsonbench.md), Virtue ingested 184k rows/s at launch and 288k with the [nested array fix](https://github.com/louis-co/virtue-logs/pull/4). VictoriaLogs v1.57.0 reached 465k. The patched build used less peak memory during ingestion, more during queries and about 4% more disk. It was faster on four of five warm queries.

The [portability tests](docs/portability.md) check recovery on macOS, Linux and FreeBSD. The same report shows how batch size and writer count affect throughput on 24,000 public Loghub messages.

The charts below use **generated structured logs on macOS** for the throughput and query tests. They compare single-node runs against **VictoriaLogs v1.57.0** on identical HTTP request bodies (Apple M6, 16 GiB RAM, 8 CPUs, reversed run orders). The macOS reports live in [docs/measurements/c720c34/](docs/measurements/c720c34/).

### 4.8M Structured Events — Ingestion & Efficiency

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/charts/benchmark-ingest-dark.png">
  <img src="assets/charts/benchmark-ingest-light.png" alt="4.8M event benchmark: Virtue Logs achieves 2.5-2.8x throughput, 63% smaller disk, 80% lower peak RAM, and 4.5x less CPU than VictoriaLogs v1.57.0" width="100%">
</picture>

### Warm Query Latency (6 LogsQL Workloads on 4.8M Rows)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/charts/benchmark-queries-dark.png">
  <img src="assets/charts/benchmark-queries-light.png" alt="Warm query latency benchmark across 6 workloads: Virtue Logs is 5.9x to 35.9x faster than VictoriaLogs v1.57.0" width="100%">
</picture>

### Crash Durability vs. Single-Event Latency (Honest Tradeoff)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/charts/benchmark-durability-dark.png">
  <img src="assets/charts/benchmark-durability-light.png" alt="Crash durability vs serial single-event latency: Virtue Logs recovers 100% of rows on immediate SIGKILL while serial unbatched writes are 27x slower" width="100%">
</picture>

<details>
<summary><strong>Reproduce these benchmarks locally</strong></summary>

Compare two local servers with the [VictoriaMetrics generator replay](docs/upstream-benchmark.md), [crash-recovery &amp; single-event tests](docs/benchmarks.md), and [concurrent read/write benchmarks](docs/mixed-benchmark.md):

```sh
make server
export OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod

# Immediate crash recovery at the HTTP acknowledgement boundary
python3 tests/performance/ack_recovery.py --runs 3

# Single-event serial latency test
python3 tests/performance/run.py --kind service --rows 4096 --batch 1 --writers 1 --runs 9 --cpus 8
```

</details>

---

## Architecture

One Go binary runs as a standalone server, a dedicated storage shard, or a stateless insert/select frontend (`-storageNode`). Embedded Web UI, fonts, and icons ship inside the executable — no separate search engine or JS build step.

```mermaid
flowchart LR
    subgraph Shippers["9 Ingestion Protocol Families"]
        S1["JSON Lines / ES Bulk"]
        S2["OTLP HTTP & gRPC / Loki"]
        S3["Splunk HEC / Datadog"]
        S4["Syslog / Journald / Native v1"]
        S5["ovagent File & K8s Collector"]
    end

    subgraph Engine["Virtue Logs (Single Binary or Split Cluster)"]
        direction LR
        IN["Insert & Auth Boundary"]
        WAL["OWL3 Synced WAL (Group Commit)"]
        PART["OVL7 Immutable Columnar Parts"]
        SEL["LogsQL Query & Rule Engine"]
        IN --> WAL --> PART --> SEL
        WAL -.->|"Live visibility"| SEL
    end

    subgraph Consumers["Explore, Alert & Automate"]
        C1["Embedded Web Explorer (/select/vmui/)"]
        C2["Grafana / Perses / Logchef"]
        C3["In-Process Alerts & vmalert"]
        C4["vlogscli & Read-Only ovmcp"]
    end

    S1 --> IN
    S2 --> IN
    S3 --> IN
    S4 --> IN
    S5 --> IN
    SEL --> C1
    SEL --> C2
    SEL --> C3
    SEL --> C4
```

### How default local writes survive a process crash

```mermaid
sequenceDiagram
    participant C as Shipper / Batch Client
    participant H as HTTP / gRPC Receiver
    participant W as OWL3 Write-Ahead Log
    participant P as OVL7 Columnar Sealer

    C->>H: POST /insert/jsonline (batch of events)
    H->>W: Append checksummed frame (shared group-commit)
    W->>W: fsync() to local disk
    W-->>H: Durable sequence committed
    H-->>C: HTTP 200 OK with ingested and skipped counts
    Note over W,P: Rows are immediately searchable while pending
    W->>P: Background compression (typed cols, templates, Bloom filters)
    P->>P: Atomic manifest swap per UTC day partition
```

Check [both count headers](docs/sources/json.md#check-a-json-lines-receipt) on HTTP 200. Invalid lines and out-of-window timestamps can be skipped. Writes commit in batches per UTC day, so retries can duplicate rows.

> Need VictoriaLogs-style in-memory acknowledgements instead? Pass `-storage.durability=buffered` on a standalone node (see [persistence tradeoffs](docs/operations.md#buffered-local-ingestion)).

---

## Feature Parity & Toolkit

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/charts/feature-overview-dark.png">
  <img src="assets/charts/feature-overview-light.png" alt="Feature parity overview across 9 ingestion families, 14 LogsQL routes, OSS security features, and 7 companion binaries" width="100%">
</picture>

### Seven Binaries Included

| Binary | Role | Guide |
| --- | --- | --- |
| `open-vlogs` | Single-node server, storage shard, or stateless insert/select frontend + Web UI | [Operations](docs/operations.md) · [Cluster](docs/cluster.md) |
| `ovagent` | File & Kubernetes pod collector, multi-protocol relay, persistent disk queue, oversized-row quarantine | [Agent](docs/agent.md) · [Quarantine](docs/agent-quarantine.md) |
| `ovmigrate` | Read-only SHA-256 diff, resumable copy, query replay, live mirror verification & rebalancing | [Migration](docs/migration.md) · [Query Replay](docs/query-replay.md) |
| `ovbackup` | Portable checksummed tar backups, per-tenant verification & restore retention guard | [Backup & Restore](docs/backup.md) |
| `ovmcp` | Read-only Model Context Protocol server (stdio & loopback HTTP) for incident triage | [MCP Service](docs/integrations/mcp.md) |
| `ovtranslate` | Offline LogQL and SQL → LogsQL converter with migration warnings | [Query Translator](docs/query/translate.md) |
| `vlogscli` | Interactive LogsQL terminal client with streaming output, history & pager | [CLI](docs/integrations/cli.md) |

### Ingestion Compatibility (23+ Live Collector Configs Verified)

| Protocol Family | Verified Senders & Notes | Guide |
| --- | --- | --- |
| **JSON Lines & ES Bulk** | Fluent Bit, Fluentd, Vector, Filebeat 8 & 9, Logstash, Telegraf, OTel ES, OpenShift | [HTTP shippers](docs/sources/json.md) · [Clients](docs/sources/clients.md) |
| **Loki & OpenTelemetry** | Promtail, Grafana Agent, Alloy, OTel Collector, Bindplane, Go SDK (**+ OTLP gRPC & JSON**) | [Telemetry](docs/sources/telemetry.md) · [GenAI logs](docs/sources/genai.md) |
| **Datadog & Splunk HEC** | Datadog Agent 7.87, Lambda ext v107, Docker Splunk (3 formats), Vector (**+ HEC ACKs**) | [HTTP shippers](docs/sources/json.md) · [Lambda](docs/sources/lambda.md) |
| **Syslog, Journald & Native** | rsyslog, syslog-ng (RFC 5424/3164, TCP/UDP/Unix/TLS), `systemd-journal-upload`, `vlagent`/`vlinsert` | [System logs](docs/sources/system.md) · [Native v1](docs/sources/native.md) |

---

## Try It in 60 Seconds

Requires Go 1.26.9+ on macOS or Linux (or extract a [prebuilt bundle](docs/build.md)).

```sh
go build -o bin/open-vlogs ./cmd/open-vlogs
./bin/open-vlogs -demo
```

Open **[http://127.0.0.1:9428](http://127.0.0.1:9428/)**:
- Drag across the red error bars in the checkout incident, filter `level:=error`, jump to **Trace events** or **Surrounding logs**, and open **Overview** or **Stats**.
- Open **Sources** to dry-run preview payloads across all nine ingestion protocols before storing rows.
- Omit `-demo` to start directly in your live workspace (`-demo.disable` disables the sample entirely).

### Send & Query Real Logs

```sh
curl -fsS 'http://127.0.0.1:9428/insert/jsonline?_stream_fields=service,region&_msg_field=message' \
  -H 'Content-Type: application/x-ndjson' --data-binary @- <<'LOGS'
{"service":"checkout","region":"eu","message":"Order accepted","level":"info","duration_ms":32,"trace_id":"demo-41"}
{"service":"payment","region":"eu","message":"Gateway timeout","level":"error","duration_ms":2000,"trace_id":"demo-41"}
{"service":"payment","region":"eu","message":"Retry succeeded","level":"info","duration_ms":152,"trace_id":"demo-41"}
LOGS

curl -fsS http://127.0.0.1:9428/select/logsql/query \
  --data-urlencode 'query=_time:1h trace_id:="demo-41" | sort by (_time) | fields _time, service, _msg'

curl -fsS http://127.0.0.1:9428/select/logsql/query \
  --data-urlencode 'query=_time:1h | stats by (service) count() as events, max(duration_ms) as slowest'
```

---

## Migrate from VictoriaLogs

Move incrementally without touching your existing database. Every stage verifies exact row contents, duplicate counts, and durable storage receipts.

```mermaid
flowchart LR
    A["1. Read-Only Diff (ovmigrate)"] --> B["2. Replay Dashboards & Alerts (-replay-queries)"]
    B --> C["3. Resumable Copy (-write / -resume)"]
    C --> D["4. All-Tenant SHA-256 Verify (-verify -tenants all)"]
    D --> E["5. Live Dual-Write Check (-check-mirror)"]
    E --> F["6. Switch Readers"]
```

- **Historical copy & verification:** [Migration guide](docs/migration.md) · [All-tenant inventory](docs/tenant-inventory.md) · [Stream ID mapping](docs/stream-map.md)
- **Dashboards & alerts check:** [Query replay](docs/query-replay.md) · [Query compatibility (755 cases & 6 measured diffs)](docs/query/compatibility.md)
- **Live dual-write, repair & rebalancing:** [Live mirror check](docs/mirror.md) · [Missing-only repair](docs/recovery.md) · [Cluster rebalancing](docs/rebalancing.md) · [Read bridge](docs/bridge.md)

---

## Explore, Operate & Deploy

| Area | Highlights & Documentation |
| --- | --- |
| **LogsQL** | [Filters](docs/query/filters.md) · [Transformations](docs/query/transformations.md) · [Aggregations](docs/query/aggregates.md) · [Pipelines](docs/query/pipelines.md) · [LogQL/SQL translator](docs/query/translate.md) |
| **Explorer & Integrations** | [Explorer guide](docs/explorer.md) · [Sender dry-run preview](docs/sources/preview.md) · [VMUI bookmark links](docs/integrations/vmui-links.md) · [Built-in alerting](docs/integrations/alerts.md) · [Grafana & Perses](docs/integrations/dashboards.md) · [Logchef](docs/integrations/logchef.md) · [MCP](docs/integrations/mcp.md) |
| **Security & Operations** | [Server operations & RBAC](docs/operations.md) · [TLS & listeners](docs/listeners.md) · [Auto Let's Encrypt ACME](docs/acme.md) · [Admin API compatibility](docs/admin-compatibility.md) · [Monitoring (27 panels, 15 alerts)](docs/integrations/monitoring.md) |
| **Deployment & HA** | [Docker, Compose & Helm](docs/deployment.md) · [Operator migration converter](docs/operator-migration.md) · [Storage clusters](docs/cluster.md) · [Two-replica HA failover](docs/ha.md) · [Backup & restore](docs/backup.md) |

---

## Verify a Build

```sh
go test -race ./...
go vet ./...
go build -o bin/open-vlogs ./cmd/open-vlogs
cd tests/browser && npm ci && npx playwright install chromium && npm test
```

- Browser tests launch an isolated loopback server with temporary storage and clean up on exit.
- Set `OPEN_VLOGS_TEST_REFERENCE_BINARY=/path/to/victoria-logs-prod` and run `go test -count=1 ./...` for optional black-box side-by-side compatibility checks against a local VictoriaLogs release.
- See [docs/build.md](docs/build.md) for cross-platform release bundles, checksums, and smoke tests, and [docs/readiness.md](docs/readiness.md) for the full release checklist and honest scope boundaries.

---

## License

Licensed under the [MIT License](LICENSE).

Created in [T3 Code](https://t3.codes).
