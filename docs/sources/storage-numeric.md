# Numeric aggregates through VictoriaLogs v1.57.0

The opt-in [storage read adapter](storage-read.md) serves bounded `stats_remote` requests from a trusted VictoriaLogs v1.57.0 frontend. Keep partial responses disabled and supply explicit time bounds. These examples use the public frontend.

| Public endpoint under `/select/logsql/` | Query | Extra form fields |
| --- | --- | --- |
| `query` | `* \| stats by (host) sum(n), avg(n), min(n), max(n)` | |
| `stats_query` | `* \| stats count() events, avg(n) if (host:=red) mean` | |
| `stats_query_range` | `* \| stats by (host) sum(n) total, max(n) peak` | `step=1s`, `offset=-250ms` |

Use one explicit field per numeric function. Grouping, fixed time buckets, simple conditions, aliases and combinations with the existing counters use the same grammar and budgets as other [storage reads](storage-read.md#counts-and-time-series). The adapter rejects wildcards, multiple numeric arguments, `_time`, `_stream` and `_stream_id` as numeric inputs. It rejects unsupported functions such as `quantile`, `median` and `stddev` even when another metric is supported. No exact bounded quantile merge has been established.

## Values and empty results

- Use base-ten integers or decimals with at most 15 digits total, an optional leading minus and digits on both sides of any decimal point. Examples include `0`, `-10`, `-2.5` and `123.125`. Negative zero, leading zeroes on a multi-digit integer part, exponents, units, separators and explicit plus signs fail the request. In release probes, values such as `1ms` and `1e2` contributed to some ungrouped totals but were skipped in grouped results.
- Missing values and plain nonnumeric text contribute neither a sum nor a sample to the average. Accepted text starts with an ASCII letter and contains only ASCII letters, spaces, underscores, hyphens or slashes, up to 1,024 bytes. Examples include `bad` and `N/A`. The adapter refuses `Inf` and `Infinity` regardless of case. Other unrecognized spellings fail the whole read.
- `min` and `max` compare the field values, including text. A missing field participates as the empty string, which sorts first. For example, the minimum of a missing field and `7.5` is empty. The maximum of `10` and `hello` is `hello`. Numeric inputs to either extremum must round-trip through the release-style float conversion to the same shortest fixed-point text. VictoriaLogs storage can normalize numeric blocks and preserve spellings in text blocks. The adapter refuses ambiguous extrema such as `2.50` or `0.3`.
- Sums and averages use binary64 arithmetic. Release probes showed separate scaling of fractional digits, so `0.3` can contribute `0.30000000000000004`. Addition order across blocks and shards can affect rounding. Use exactly representable values for reproducible totals.
- Without a group key, a scan with no matches emits one empty state. With a group key it emits no groups. An empty selection for one conditional metric leaves the other metrics intact. The frontend renders sums and averages without valid samples as `NaN`. A valid total of zero remains zero.

## Intermediate states

The implementation comes from synthetic loopback traffic between released v1.57.0 processes. The private protocol may change between versions. Each metric occupies one length-prefixed byte string after the group labels. The following payloads exclude that outer length.

| Metric | Payload |
| --- | --- |
| `sum` | Eight big-endian IEEE 754 bytes. No numeric samples gives `7f f8 00 00 00 00 00 01`. |
| `avg` | Eight big-endian bytes for the total, then an unsigned varint counting valid numeric samples. Empty input gives nine zero bytes. |
| `min`, `max` | `00` when no row passed the condition. Otherwise `01`, a varint byte length and the selected text. A matched missing field gives `01 00`. |

The frontend merges totals and sample counts before dividing. A shard with 132 valid samples therefore has 132 times the weight of a shard with one. The adapter accounts for retained groups and selected strings against the 8 MiB reducer budget. It buffers output until all checks pass. Cancellation, incomplete scans, unsupported data and exceeded limits return errors without successful partial results.

## Reproduce

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  GOMAXPROCS=2 go test -race ./internal/cluster -run '^TestVictoriaRead' -count=1
GOMAXPROCS=2 go vet ./internal/cluster
```

The [numeric comparison](../../internal/cluster/victoria_stats_numeric_reference_test.go) uses disposable directories and identical shard boundaries. Released frontends query two released storage nodes, two Open VLogs nodes, and one node of each kind. The test compares complete public rows, vectors and matrices in plain and compressed modes, including duplicates, unequal weights, signed values, cancellation to zero, sparse groups and empty results. It also checks that the frontend surfaces errors from one shard when the other can answer. The [wire and failure tests](../../internal/cluster/victoria_stats_numeric_test.go) run without the binary.
