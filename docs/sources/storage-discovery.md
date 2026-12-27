# Tenant discovery and live tail through VictoriaLogs 1.57.0

Use the [authenticated storage setup](storage-read.md#connect-a-select-frontend) with `-internalselect.victoriaLogs` on local Open VLogs storage and `-search.allowPartialResponse=false` on the released select frontend. The examples assume that frontend listens on loopback at port 19429. Keep storage private. The frontend's credential grants administrative access across tenants. Authorize each caller at the frontend and restrict tenant discovery to administrators.

The [public query API](https://docs.victoriametrics.com/victorialogs/querying/) describes the client endpoints. The private request formats below were observed between disposable [v1.57.0 releases](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0) on loopback. Check them again before upgrading.

## Discover tenants

Call [tenant discovery](https://docs.victoriametrics.com/victorialogs/querying/#querying-tenants) without tenant headers. Set both bounds to the interval of interest.

```sh
curl -fsS --data-urlencode 'start=2026-10-01T00:00:00Z' \
  --data-urlencode 'end=2026-10-01T00:01:00Z' \
  http://127.0.0.1:19429/select/tenant_ids
```

Each numeric `account_id` and `project_id` pair appears once if an event exists at or after the start and strictly before the end. A successful empty result is `[]`. This is more selective than the released single-node store, which can include [other tenants active that UTC day](../query/compatibility.md). Open VLogs checks event timestamps even when a persisted block spans both sides of an empty interval.

The frontend sends `POST /internal/rpc/select/tenant_ids` as multipart form data with just `start` and `end`, both **inclusive** decimal Unix nanoseconds. A one-nanosecond public interval produces equal private bounds. Storage adds one nanosecond to the private end after validating it. Both compression settings use an ordinary JSON array for this RPC. The native Open VLogs operation shares the path and retains its own content type, version and hop checks.

- Require one authenticated administrator credential, a positive start, and a window of at most 31 days. Missing bounds, integer overflow, tenant overrides, extra or repeated parts, URL parameters and encoded request bodies are rejected.
- Allow up to 4 KiB per request, 20,000 distinct candidate tenants and 8 MiB per response. Candidates include unresolved block overlaps. Exceeding the candidate limit fails the request even if fewer tenants would ultimately match.
- Discovery uses the native read concurrency gate and shares the two VictoriaLogs read slots and 15-second per-request deadline. A failed scan, cancellation or limit error returns no partial list.

## Follow a single tenant

The released frontend implements [live tailing](https://docs.victoriametrics.com/victorialogs/querying/#live-tailing) by polling the existing bounded `POST /internal/rpc/select/query` route. No VictoriaLogs subscription handler is needed. The native Open VLogs tail route keeps its own protocol.

```sh
curl -NfsS -H 'AccountID: 258' -H 'ProjectID: 7' \
  --data-urlencode 'query=host:=worker | fields _time, _msg, _stream_id' \
  --data-urlencode 'start_offset=30s' --data-urlencode 'offset=5s' \
  --data-urlencode 'refresh_interval=1s' --data-urlencode 'allow_partial_response=0' \
  http://127.0.0.1:19429/select/logsql/tail
```

Keep `_time` and preferably `_stream_id` in projections. Use [supported filters and projections](storage-read.md#supported-reads). Each poll must pass authorization, tenant isolation and the [ordinary read limits](storage-read.md#bounds-and-framing), including the 31-day window. Storage refuses hidden-field filters to avoid exposing hidden values through stream labels or IDs. The released frontend also limits a check to 10,000 matching rows, including overlap.

Storage preserves identical occurrences within each poll. The frontend tracks events across overlapping windows and emits newline-delimited JSON. The release orders events within a stream. It can miss late arrivals, and reconnecting can replay events. Choose a delay appropriate for ingestion latency. This polling path provides no durable cursor or exactly-once guarantee.

## Repeat the checks

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  GOMAXPROCS=2 go test -race ./internal/cluster -run '^TestVictoria(Discovery|Tail)' -count=1 -v
```

The [discovery tests](../../internal/cluster/victoria_discovery_test.go) exercise native and released clients on the same route with three tenants and nanosecond boundaries before and after flushing. The [tail tests](../../internal/cluster/victoria_tail_reference_test.go) seed two projects at the first poll's actual bounds, append duplicates after reading history, and check full and projected results, bad credentials and hidden labels. The tests use disposable local data, synthetic credentials and both default Zstandard and plain query frames. Without the executable the release comparisons skip.
