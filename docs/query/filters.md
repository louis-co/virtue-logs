# Search logs with LogsQL filters

A LogsQL query begins with a filter. Enter it in the explorer or send it as the `query` parameter to `/select/logsql/query`. Add pipes after the filter to select columns, transform events or [calculate statistics](aggregates.md). A lone `*` selects all rows within the request's tenant, policy and time bounds.

## Try a checkout incident

This example writes four synthetic events into a running local server. Run all blocks in the same shell. The generated `batch` value separates these events from unrelated logs.

```sh
base=http://127.0.0.1:9428
at=$(($(date +%s) - 60))
batch="filter-$at-$$"
curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  "$base/insert/jsonline?_stream_fields=app,zone&extra_fields=batch=$batch" <<LOGS
{"_time":$at,"event":"a","app":"cart","zone":"east","level":"info","user":"u1","ms":8,"_msg":"order accepted"}
{"_time":$((at+1)),"event":"b","app":"cart","zone":"east","level":"error","user":"u1","ms":390,"_msg":"payment failed for order 42","labels":["card","retry"]}
{"_time":$((at+2)),"event":"c","app":"worker","zone":"west","level":"warn","user":"u1","ms":22,"_msg":"retry queued"}
{"_time":$((at+3)),"event":"d","app":"cart","zone":"east","level":"info","user":"u2","ms":19,"_msg":"payment complete"}
LOGS
```

Find slow warnings or errors in the cart service during the past five minutes. Expect event `b`.

```sh
curl -fsS --data-urlencode \
  "query=batch:=\"$batch\" _time:5m {app=\"cart\",zone=~\"e.*\"} level:(=warn or =error) ms:>=100 | fields event,_msg" \
  "$base/select/logsql/query"
```

```json
{"event":"b","_msg":"payment failed for order 42"}
```

Follow the affected user across services. The inner query finds the user who encountered an error. The outer query returns events `a`, `b` and `c`, including the worker's retry. Set the batch condition in both scopes.

```sh
curl -fsS --data-urlencode \
  "query=batch:=\"$batch\" user:in(batch:=\"$batch\" level:=error | fields user) | fields event,_msg" \
  "$base/select/logsql/query"
```

Look for a specific message shape and a retry label. Expect only `b`.

```sh
curl -fsS --data-urlencode \
  "query=batch:=\"$batch\" labels:json_array_contains_any(retry) pattern_match_full(\"payment failed for order <N>\") | fields event,_msg" \
  "$base/select/logsql/query"
```

## Text and fields

A bare term searches `_msg`. A word consists of Unicode letters, decimal digits and underscores. Words and phrases respect the word boundaries at their outer edges. Literal punctuation and spaces inside phrases are significant. For example, `error` matches `read error!` while `error_code` and `errors` require a prefix, substring or different word.

| Filter | Meaning |
|---|---|
| `error`, `"read error"` | Whole word or phrase in the message |
| `err*`, `"read err"*` | Word or phrase prefix anywhere in the message |
| `*rro*` | Literal substring anywhere, including inside a word |
| `level:=error`, `level:exact(error)` | Entire field equals `error` |
| `path:="/admin/"*` | Field begins with the given text |
| `host:!=localhost`, `-host:=localhost` | Exclude exact matches |
| `i(err*)`, `i("access denied")` | Case-insensitive prefix or phrase |
| `service:in(cart,worker)` | Exact membership in a list |
| `contains_all(payment,failed)`, `contains_any(payment,queued)` | Match all or any words and phrases in one field |
| `seq(payment,failed)` | Both terms occur in order, possibly with intervening text |
| `contains_common_case(OrderID)`, `equals_common_case(OrderID)` | Phrase or exact match using the supplied spelling, uppercase, lowercase and independently lowercased capitals |
| `labels:json_array_contains_any(card,retry)` | Compare top-level scalar array elements. Strings are decoded and number spelling is preserved |
| `field:*`, `field:""` | Nonempty, or missing or empty, respectively |
| `field:in(*)`, `field:contains_any(*)`, `field:contains_all(*)` | Match all rows, including those without the field. A quoted `"*"` is a literal |
| `eq_string(cart,mail,cart)`, `contains_string(checkout,out)` | Compare constant arguments once, useful for dashboard variables |

Use `field:(expr)` to apply several conditions to the same field. `level:(error OR warn) -user:=bot` first matches either severity and then excludes one user. In descending precedence order, `NOT`, `!` and `-` negate a filter, `AND` or whitespace combine required terms, and `OR` admits alternatives. Parentheses override that order. Logical operators and filter function names ignore case.

Use `k8s.*:billing` to search all existing fields whose names start with `k8s.`. Use `*:billing` for all fields. A prefix search sees the keys of the current sparse row. For reliable tests of absence, use an explicit field name such as `k8s.pod:""`. The reference engine can also inspect empty columns shared by other rows in the same storage block.

Quote field names containing syntax characters, for example `"http:status":>=500` or `"service:tag:"*:prod`. Single and double quotes accept escapes. Backticks retain the raw text of a regular expression. Quote any variable text interpolated into the query language separately from URL encoding. An unquoted `#` starts a comment through the end of the line.

## Regular expressions and patterns

`path:~"^/api/"` and `path:re("^/api/")` perform an unanchored regular-expression search unless you add anchors. `!~` negates the search. Use `(?i)` for case-insensitive expressions. The engine uses Go's RE2-compatible syntax, which excludes backreferences and lookaround.

`pattern_match` searches anywhere. Use `pattern_match_prefix`, `pattern_match_suffix` or `pattern_match_full` to constrain the match. Text outside placeholders is literal, including dots and brackets.

| Placeholder | Shape |
|---|---|
| `<N>` | Decimal digits or an even-length hexadecimal token of at least four characters. Use `<N>.<N>` for decimal fractions |
| `<W>` | A word or a quoted string |
| `<UUID>` | Hexadecimal UUID in 8-4-4-4-12 form |
| `<IP4>` | Four digit groups separated by dots |
| `<DATE>`, `<TIME>` | Dash or slash-separated date, or clock with optional fractional seconds |
| `<DATETIME>` | Date and clock separated by a space or `T`, optionally with fractional seconds and a timezone |

Pattern matches check text shape. Use an address range to validate an IP. The pattern implementation compiles placeholders into regular expressions. Ambiguous adjacent placeholders and unusual punctuation can differ from a token-by-token matcher.

## Streams and identity

`{app="cart",zone=~"east|west"}` and `_stream:{app="cart",zone=~"east|west"}` inspect the stream labels saved at ingestion. The ordinary field `app` may have a different value, for example when a Loki metadata attribute shadows a stream label.

- Label predicates accept `=`, `!=`, `=~`, `!~`, `in(...)` and `not_in(...)`. Label regular expressions match the entire value. An absent label compares as the empty string.
- Commas require every label condition in a group. `{app=cart,zone=east or app=worker}` also admits worker streams in every zone. An empty selector `{}` matches no streams.
- `_stream_id` accepts a single 48-digit hexadecimal identifier or an `in(...)` list or subquery. Fetch IDs from this instance. They include the tenant and a database-specific identifier derived from the labels.

## Typed comparisons

| Example | Behavior |
|---|---|
| `bytes:>10KiB`, `latency:<=250ms` | Compare parsed numeric values. Duration units resolve to nanoseconds. Decimal and binary byte units differ |
| `status:range[400,500)` | Include 400 and exclude 500. Both brackets are independent. `range(-Inf,0)` selects negative values |
| `user:string_range(alice,bob)` | Bytewise order from `alice` inclusive to `bob` exclusive |
| `len_range(10,inf)` | At least ten Unicode code points. Length bounds are inclusive |
| `ip:ipv4_range(10.0.0.0/8)` | CIDR, one address, or two inclusive endpoints |
| `ip:ipv6_range("2001:db8::1","2001:db8::ff")` | IPv6 range. IPv4 addresses map into `::ffff:0:0/96`. Interface zones are ignored |
| `a:eq_field(b)`, `a:lt_field(b)`, `a:le_field(b)` | Exact text equality, less than or at most, respectively. Ordering uses numeric comparison when both sides are numeric, otherwise bytewise order |

Numeric comparisons parse signed integers, floats, binary and hex numbers, underscore separators, compound byte and duration quantities, IPv4 addresses and RFC 3339 timestamps. A numeric bound excludes unparseable values. A nonnumeric bound uses bytewise string comparison. Select `:=` for exact spelling, including leading zeroes.

**Storage difference.** `value_type(...)` inspects each value's logical type. Recognized types are `uint8`, `uint16`, `uint32`, `uint64`, `int64`, `float64`, `ipv4`, `iso8601` and `string`. Nonnegative decimal integers use the narrowest matching unsigned type. Empty fields have no type. The physical dictionary and column encodings in VictoriaLogs are specific to that storage engine. Inspect this engine's physical metadata with `block_stats`.

## Time

Use `_time:5m` for the last five minutes, from `now-5m` inclusive to `now` exclusive. The query shares one evaluation clock. A duration comparison is about the age of a row, so `_time:>1h` means older than one hour. `_time:>=1h` also includes the cutoff. `_time:<1h` and `_time:<=1h` select newer records, respectively excluding and including that cutoff.

- `_time:2026-06Z` covers June in UTC. Calendar precision ranges from a year to a second. Fractional timestamps with three, six and nine digits cover a millisecond, microsecond and nanosecond, respectively. Other accepted fractional precisions identify one nanosecond.
- `_time:2026-06-01T12:30+05:30` uses an explicit timezone. A missing timezone uses the server's UTC offset at query evaluation. To avoid seasonal offset ambiguity use `Z` or a numeric offset.
- `_time:[2026-06-01Z,2026-07-01Z)` includes June. A closed upper endpoint includes its full represented period. An open lower endpoint excludes its first instant. `_time:>2026-06-01Z` starts one nanosecond after midnight.
- `_time:[now-1d,now)` and `_time:[1780315200,1780315201)` use relative or Unix time bounds. Within an interval, Unix timestamps may be in seconds, milliseconds, microseconds or nanoseconds. A standalone age must include units.
- `_time:5m offset 1h` moves the selected period back by one hour. `_time:offset 1h` selects events before that cutoff.
- `_time:week_range[Mon,Fri] offset 0h _time:day_range[08:00,18:00) offset 0h` selects UTC business hours. A positive offset advances the clock when checking weekdays and time of day. Weekdays run Sunday through Saturday. Use two filters joined by `OR` for a range crossing midnight or the end of the week.

## Subqueries and limits

The `in`, `contains_any` and `contains_all` filters accept a subquery ending in `fields`, `keep` or `uniq` with exactly one output field. For example, `user:in(level:=error | uniq by (user))` selects users who have at least one error. The nested query inherits tenant and server policy. Returned values are deduplicated and treated as data. No returned value is evaluated as query syntax.

The compiler permits up to 1 MiB of filter text, 64 levels of nesting, 8,192 terms, 100,000 entries per list or distinct values per subquery, 1,024 multi-token phrases per `contains_any` or `contains_all` call, and 256 common-case arguments per call. Regular expressions and expanded patterns are limited to 64 KiB. Argument lists and subquery values consume the request's memory budget. The query engine also limits nesting and the number of subqueries.

Use a narrow time range and explicit field names when possible. Mandatory exact values and whole words can let the storage reader skip blocks. Prefixes, disjunctions, negations, stream label tests and regular expressions remain row checks. The full predicate always verifies candidates, even when an index helps the scan.

## Verification

The [reference fixtures](../../internal/predicate/testdata/) contain 150 synthetic rows and 243 matching ID sets captured via the public HTTP interfaces of VictoriaLogs v1.56.0. The offline tests compare the compiled predicates with those saved sets. The optional live test starts fresh local reference listeners, replays the same rows and checks the saved results against the supplied binary.

```sh
go test -race ./internal/predicate
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -count=1 -run TestReference ./internal/predicate
```

See the public [LogsQL filter reference](https://docs.victoriametrics.com/victorialogs/logsql/#filters), [query examples](https://docs.victoriametrics.com/victorialogs/logsql-examples/) and [HTTP query API](https://docs.victoriametrics.com/victorialogs/querying/) for the target syntax.
