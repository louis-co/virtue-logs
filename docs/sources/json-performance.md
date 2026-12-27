# JSON line ingestion, first benchmark study

This page records the first decoder optimization against `73ce9ea`. The [follow-up study](performance.md) measures larger objects and enforced fields against `d54d66e`. The [packed JSON Lines study](packed-json.md) compares two sink formats in the same receiver. Running the commands here measures the code in your checkout.

These benchmarks isolate the HTTP ingestion handler from disk writes. They send synthetic events through `/insert/jsonline`, resolve tenant and field options, parse timestamps, build stream identities and count committed rows in memory. They include request setup. Network latency, compression, indexing and disk durability are outside this measurement.

## Repeat locally

Run from the module root with the Go version required by `go.mod`.

```sh
go test -p 1 -run '^$' -cpu 1 -count 5 -benchtime=500ms -benchmem \
  -bench '^(BenchmarkFlattenJSON|BenchmarkStream|BenchmarkJSONLines)$' \
  ./internal/logdata ./internal/ingest
```

The `JSONLines` benchmarks report `rows/s` and `ns/row` directly. `B/op` and `allocs/op` describe one request. Divide by 256 for per-event figures except in `Single`. `FlattenJSON` measures one object per operation with no request cache. `Stream` measures canonical label formatting for four unsorted keys.

Each 256-event request changes its timestamp and trace ID on every line. `Flat` and `Nested` use four distinct streams. `ManyStreams` varies the node for every row. `NoStream` does not select stream fields. `Single` sends one flat event.

## Local measurements

These are the medians from five alternating runs per version on one Apple M6 CPU with macOS arm64 and Go 1.26.12. Both versions ran the same benchmark code. A temporary Go source overlay supplied the previous ingestion and log data files from `73ce9ea` for the baseline. These numbers describe this particular workload and machine.

| Request | Baseline rows/s | First revision rows/s | Throughput ratio | Baseline allocations/request | First revision allocations/request |
| --- | ---: | ---: | ---: | ---: | ---: |
| Flat | 167,789 | 481,194 | 2.87× | 19,263 | 2,580 |
| Nested | 132,278 | 445,671 | 3.37× | 24,896 | 2,781 |
| ManyStreams | 168,162 | 450,408 | 2.68× | 19,263 | 3,735 |
| NoStream | 179,895 | 540,351 | 3.00× | 17,725 | 2,491 |
| Single | 80,122 | 169,314 | 2.11× | 129 | 89 |

Allocated bytes per request fell from 1,094,342 to 403,290 for flat rows and from 1,645,271 to 406,769 for nested rows. The standalone escaped-message decoder took 747 ns per object, down from 1,816 ns. The array-heavy case still used the general decoder and took 3,106 ns versus 3,093 ns previously, with the same 58 allocations.

## What changes with the input

- This first revision used a bounded scan for up to 64 members across eight object levels. The [current decoder](performance.md) extends the scan to 128 members. JSON numbers retain their spelling and precision. Escaped values are decoded by Go's JSON library.
- Arrays, escaped keys, duplicate names, preserved objects and unusual structures use the general decoder. It preserves the existing treatment of empty fields, duplicate keys, arrays and JSON objects. Dotted paths that produce the same nonempty field remain an error.
- A line buffer can be reused immediately. The decoder owns its output strings. Small request bodies use a smaller reader, and the configured line limit continues to apply to decoded bytes.
- Eligible requests begin reusing short field names, values and stream identities after the first accepted row. The original benchmark used 256 string slots and 32 stream slots. The ordinary decoder now has 128 stream slots, still limited to 256 KiB of text total. Already stored events remain immutable when a slot is replaced.
- Each batch owns its cache. Identity lookup validates the full label set and tenant. A tenant change clears the previous cache before reuse. Regular flushes in a long request can reuse entries until expiry. The first lookup after expiry replaces the cache. Finishing the request releases its cache.

`-internStringMaxLen=500` bounds the length in bytes of a shared string. `-internStringCacheExpireDuration=6m` sets its maximum lifetime, most relevant for long uploads. To compare without reuse, set `-internStringDisableCache`. None of these options change what is stored. These controls are separate from the decoded column cache used by queries.

## Correctness checks

```sh
go test -count=1 -race ./internal/logdata ./internal/ingest ./internal/collector
go test -run '^$' -fuzz '^FuzzFlattenJSON$' -fuzztime=90s -parallel=3 ./internal/logdata
```

Differential tests compare cached and uncached decoding with the original `encoding/json` decoder using `UseNumber`. They mutate the source buffer after decoding and compare every resulting field. Additional tests cover partial uploads, limits, debug and committed byte counters, cache expiration, label quoting and the behavior of malformed records.

With a local VictoriaLogs release, run this optional compatibility check. It sends a gzip request with 1,100 events across 53 streams, crossing a storage flush boundary. The test compares every field except the database-specific stream ID, which it checks separately against the local tenant and labels. The test starts a temporary loopback process with its own data directory.

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/path/to/victoria-logs-prod \
  go test -count=1 -run '^TestJSONLinesBatchReference$' ./internal/ingest
```

For collector checks, see [released clients](clients.md).
