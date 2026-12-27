# Bounded row operations through VictoriaLogs v1.57.0

Use the opt-in [storage read adapter](storage-read.md) with a trusted frontend, explicit positive time bounds, one tenant and partial responses disabled. The examples below go to the released frontend at `/select/logsql/query`. They use the same `start`, `end` and `allow_partial_response=0` parameters as other [supported reads](storage-read.md#supported-reads).

| Public query | Result |
| --- | --- |
| `* \| fields n, host, _time \| sort by (n desc, _time) limit 20` | Largest values first, then earliest time for equal values |
| `* \| sort by (host, n desc) desc offset 2 limit 6 \| fields host, n` | Descending host and ascending number, skipping two rows globally |
| `* \| uniq by (host, optional) with hits` | One row per tuple, counting duplicates across shards |
| `* \| uniq by (host) with hits \| sort by (hits desc, host) limit 2` | Two most frequent hosts with an explicit tie breaker |
| `* \| top 5 by (host, n) rank` | Frontend ranks the merged tuple counts |

## Keys and ordering

Use up to 16 distinct simple field names. Dotted names such as `service.name` are supported. An earlier `fields` projection must retain every key. A projection may also follow a sort. Avoid `_stream` and `_stream_id` as keys, and avoid `hits` as a key when requesting counts. The adapter rejects those forms.

- `_time` compares exact nanoseconds. In ascending order, other keys place missing values first, followed by signed numbers and then case-sensitive text. Missing keys form an empty-string group. The public frontend omits empty values and can omit a row if every output value is empty. Use `with hits` to see the missing group.
- Numbers must satisfy the [numeric extrema spelling rules](storage-numeric.md#values-and-empty-results). Examples include `-10`, `-2.5`, `0` and `1.25`. In synthetic v1.57.0 reads, a field containing `0.3` yielded `0.3` in a text block and `0.30000000000000004` in a numeric block. The adapter rejects such keys, leading zeroes, negative zero, units, exponents and redundant fractional zeroes. A single ambiguous key in the matching rows fails the storage request, even beyond a sorted limit.
- Text keys start with an ASCII letter. The rest of the prefix may contain ASCII letters, spaces, underscores, slashes, dots and hyphens. An optional trailing integer has at most 15 digits and no redundant leading zeroes. The maximum is 1,024 bytes. `Inf`, `Infinity` and `NaN` are excluded in any case. Compare prefixes first, then suffixes numerically. For example, `a`, `a0`, `a2`, `a10`, `a-2`, `aa` are in ascending order.
- These checks apply to keys on Open VLogs shards. Other projected values retain local row spellings. Check the data on **all** shards before cutover. A released shard can accept data outside this subset.
- `desc` after the key list reverses each individual direction. Identical events remain separate in sorted results. Equal keys have no guaranteed secondary order across shards. Include a distinguishing key before applying a limit if it matters which tied rows survive. Treat unsorted `uniq` results as unordered.

## Storage requests and limits

The frontend sends `sort by (...)` with an optional positive limit. For a public sorted offset and limit it can request their sum from each shard, then apply the offset after merging. The storage adapter rejects a wire offset. It scans the whole bounded interval before truncation. The [read limits](storage-read.md#bounds-and-framing) still apply, including the 20,000-row scan limit and both response size checks. Sorting and grouping use up to 8 MiB of additional indices and key descriptors referencing the scanned rows. No result is sent on cancellation, partial scans or late failures.

The frontend sends `uniq by (...)` with optional `with hits`. For `top` it sends `stats by (...) count(*) as hits`. Storage emits every distinct tuple once with requested counts as decimal strings. The frontend merges counts and performs ranking. These counts use ordinary row blocks. The separate `stats_remote` protocol uses binary metric states.

**Avoid unsorted limits and limited uniqueness queries on mixed clusters.** Storage rejects standalone `limit` stages and any limit attached to a wire `uniq`. In loopback comparisons, a released shard truncated three groups to two for `uniq by (host) with hits limit 2` and returned zero hits for both. With `* | limit 2`, the frontend sometimes completed from the released shard before the other shard's refusal arrived, even with partial responses disabled. A public HTTP 200 for such a query cannot establish support. Use a sorted limit or rank complete group counts instead.

## Repeat the comparison

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  GOMAXPROCS=2 go test -race ./internal/cluster -run '^TestVictoriaReadRows' -count=1 -v
GOMAXPROCS=2 go vet ./internal/cluster
```

The [public comparison](../../internal/cluster/victoria_rows_reference_test.go) runs two released frontends with identical synthetic shard boundaries on loopback. One reads two released shards. The other reads one Open VLogs shard and one released shard. It compares complete rows, including order where specified, in plain and compressed modes. It also checks storage refusals, cancellation of a stalled shard by a frontend timeout and recovery. The [wire tests](../../internal/cluster/victoria_rows_test.go) run without a release binary and check local truncation, group counts, admission and failures.
