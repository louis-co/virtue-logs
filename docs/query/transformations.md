# Transform log events in LogsQL

Use a transformation between the initial [filter](https://docs.victoriametrics.com/victorialogs/logsql/#filters) and a chart, table or [aggregation](aggregates.md). Transformations affect the query results only. The stored events remain unchanged.

## Try it locally

Start Open VLogs and run these shell blocks in order. The first block writes one synthetic checkout event and tags it with a distinct batch value.

```sh
base=http://127.0.0.1:9428
batch="tx-$(date +%s)-$$"

curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
  "$base/insert/jsonline?_stream_fields=app&extra_fields=batch=$batch" <<'LOGS'
{"_msg":"user=alice elapsed=1250ms status=503","app":"checkout","tags":["payment","retry"],"detail":"{\"http\":{\"status\":503},\"worker\":\"c3\"}"}
LOGS
```

Parse the message, flatten selected fields from the embedded JSON, convert the duration to milliseconds and choose the display columns.

```sh
curl -fsS --data-urlencode "query=batch:=\"$batch\" | unpack_logfmt | unpack_json from detail fields (http.status, worker) result_prefix detail. | math elapsed / 1ms as latency_ms | format '<uc:app> <detail.http.status> for <user> (<latency_ms> ms)' as summary | fields summary,detail.worker" \
  "$base/select/logsql/query"
```

```json
{"summary":"CHECKOUT 503 for alice (1250 ms)","detail.worker":"c3"}
```

Expand the array into one row per tag. Each row keeps the other event fields until `fields` selects the two shown here.

```sh
curl -fsS --data-urlencode "query=batch:=\"$batch\" | unroll tags | fields app,tags" \
  "$base/select/logsql/query"
```

```jsonl
{"app":"checkout","tags":"payment"}
{"app":"checkout","tags":"retry"}
```

Mask the extracted username and serialize the selected values. The original `_msg` still contains the name, so select only `sample` for display. Query-time masking does not remove sensitive values from storage.

```sh
curl -fsS --data-urlencode "query=batch:=\"$batch\" | unpack_logfmt | replace_regexp ('[a-z]+', '***') at user | pack_json fields (app,user,status) as sample | fields sample" \
  "$base/select/logsql/query"
```

```json
{"sample":"{\"app\":\"checkout\",\"status\":\"503\",\"user\":\"***\"}"}
```

## Select and rename fields

| [Projection](https://docs.victoriametrics.com/victorialogs/logsql/#fields-pipe) | Behavior |
|---|---|
| `fields _time,app,_msg` or `keep` | Retain an ordered list of fields. A trailing `*` matches a prefix. Exact names can be projected at read time when safe. |
| `delete debug.*,raw` or `del`, `drop`, `rm` | Remove matching fields. |
| `copy host as server,app job` or `cp` | Process mappings left to right. The `as` keyword is optional. |
| `rename k8s.* as pod.*` or `mv` | Move all fields matching a prefix into another namespace. Use `as *` to strip a prefix. |
| `drop_empty_fields` | Remove empty values and discard rows with no remaining fields. |
| `coalesce(host,hostname,labels.host*) default unknown as server` | Choose the first nonempty candidate or the fallback. The destination defaults to `_msg`. |
| `set_stream_fields host,app` | Rebuild `_stream` with sorted nonempty labels and remove the old `_stream_id`. |
| `time_add -5m at received` | Shift an RFC 3339 value and write UTC. The field defaults to `_time`. Nontimestamp values are left alone. |

With a wildcard, choose an explicit final `fields` list if column order matters. Packing and wildcard selection follow the projected order when one is available. Remaining names use built-in columns first and then lexical order. A multi-key rename into one key can overwrite earlier values.

## Parse and format messages

[Extraction](https://docs.victoriametrics.com/victorialogs/logsql/#extract-pipe) starts at the first matching literal. A pattern starting with a placeholder begins at the start of the value. Separate captures with nonempty literals. Skip a capture with `<>`, `<_>` or `<*>`. Quoted strings are unquoted automatically. Use `<plain:name>` to keep the literal text and `&lt;` for a literal less-than sign. A missing delimiter leaves unfinished captures empty. Regular expressions use Go's RE2 syntax and require a named group for extraction.

```text
* | extract 'user=<user> elapsed=<elapsed> status=<status>' | math elapsed / 1s as seconds | fields user,seconds,status
* | extract_regexp 'status=(?P<code>[0-9]+)' from _msg
* | unpack_json from detail fields (http,worker) preserve_keys (http) result_prefix parsed.
* | unpack_logfmt if (app:=checkout) fields (user,status) keep_original_fields
* | unpack_syslog from raw offset 5h30m result_prefix sys.
```

[Unpacking JSON](https://docs.victoriametrics.com/victorialogs/logsql/#unpack_json-pipe) flattens nested names with dots. Arrays and preserved objects remain compact JSON. Logfmt accepts space-separated fields and quoted values. [Syslog](../sources/system.md) supports RFC 3164, RFC 5424, structured data, CEF and CEE. A missing year uses the query clock, rolling back one year for events more than one day ahead. The optional offset supplies the timezone for local timestamps.

Use `if (filter)` immediately after `extract`, `extract_regexp`, `unpack_json`, `unpack_logfmt`, `unpack_syslog`, `format`, `replace`, `replace_regexp`, `collapse_nums`, `set_stream_fields` or `unroll` to leave nonmatching rows untouched. The extract, structured unpack and format stages accept one final overwrite policy.

- `keep_original_fields` protects an existing nonempty destination.
- `skip_empty_results` protects any destination when the new value is empty.
- Without a policy, an empty result clears the destination. An explicit `fields (...)` list requests a result even for a missing key or malformed object. Unrestricted unpacking touches only parsed keys.

[Formatting](https://docs.victoriametrics.com/victorialogs/logsql/#format-pipe) interpolates `<field>` placeholders. The `as` destination defaults to `_msg`. Rules include `q` for JSON strings, `uc` and `lc` for case, `urlencode` and `urldecode` for form data, `hexencode` and `hexdecode` for bytes, `hexnumencode` and `hexnumdecode` for unsigned integers, `base64encode` and `base64decode`, `ipv4`, `time`, `duration` and `duration_seconds`. The `time` rule accepts Unix seconds, milliseconds, microseconds or nanoseconds. Use `duration` to render numeric nanoseconds and `duration_seconds` to convert human-readable durations.

```text
* | decolorize _msg | format '<uc:app> <q:_msg>' as label
* | pack_logfmt fields (app,status,http.*) as line
* | pack_json fields (host,app,_msg) as event
* | replace ('authorization=secret','authorization=***') at raw limit 1
* | replace_regexp ('request=(?P<id>[0-9]+)','id=$id')
* | collapse_nums at _msg prettify
```

Packing serializes nonempty values as strings. Selection preserves other columns until a projection removes them. `replace` is literal, while `replace_regexp` expands capture references. Omit `limit` or set it to zero to replace all matches. [Numeric pattern grouping](https://docs.victoriametrics.com/victorialogs/logsql/#collapse_nums-pipe) recognizes decimal and hexadecimal runs. The optional `prettify` suffix combines common shapes into `<UUID>`, `<IP4>`, `<DATE>`, `<TIME>` and `<DATETIME>`. This is a heuristic for grouping similar messages. Validate matches on real data before using them for counts.

## Arrays and calculations

```text
* | split ',' from tags_csv as tags | json_array_len(tags) as n
* | unpack_words from _msg as tokens drop_duplicates | json_array_concat ' ' from tokens as text
* | unroll by (names,values) | unpack_json from values result_prefix item.
* | len(_msg) as bytes | hash(user) as user_hash
* | eval elapsed / 1ms as ms, round(ms / 1000, 0.1) as seconds
* | math failed / total default 0 as ratio, max(ratio,0) * 100 as percent
```

`split` preserves empty pieces. `unpack_words` recognizes Unicode letters, digits and underscores. Both write a JSON array back to the source field unless a destination is supplied. [Unroll](https://docs.victoriametrics.com/victorialogs/logsql/#unroll-pipe) expands arrays in parallel through the longest one. Short arrays contribute empty fields. When all arrays are empty, missing or malformed, one sparse row survives. JSON strings are decoded. Objects and nested arrays stay compact, and JSON null becomes `null`. `json_array_len` yields zero and `json_array_concat` yields an empty field for malformed input. `len` counts UTF-8 bytes. `hash` returns the low 53 bits of xxHash64 as a decimal string for grouping. It is unsuitable for protecting private values.

[Math](https://docs.victoriametrics.com/victorialogs/logsql/#math-pipe) and its `eval` alias execute comma-separated assignments left to right. Destinations can omit `as` or use the expression itself. Supported operators in descending precedence are unary signs, `^`, `* / %`, `+ -`, `&`, `xor`, `or` and `default`. Binary operators of equal precedence associate to the left. `default` substitutes only for `NaN`. Available functions are `abs`, `ceil`, `exp`, `floor`, `ln`, `max`, `min`, `now`, `rand` and `round`. Optional second arguments to `round` specify a multiple. `min` and `max` accept two or more inputs and ignore unavailable values.

Numeric input can include durations, byte quantities, RFC 3339 timestamps and IPv4 addresses. Durations and timestamps become nanoseconds. Arithmetic uses float64, so large integer identifiers and nanosecond timestamps can lose precision. Use `time_add` for exact timestamp shifts. Random samples and query time are local to the request.

## Limits and verification

- A transformation accepts up to 1 MiB of text, 8,192 arguments or math tokens and 4,096 fields. Nesting is bounded at 128 groups or expression levels, and 64 JSON levels. A single copy, rename or coalesce stage accepts up to 128 wildcard mappings or candidates. Invalid syntax and excessive work return errors.
- The engine supplies a per-batch byte budget. A standalone transform defaults to 256 MiB. Input and output rows are limited to 64 MiB. Large arrays and regular expression match lists are additionally limited to 65,536 elements, with tighter bounds on multiple captures and simultaneous arrays. Regular expressions accept at most 16 KiB and 256 capture groups.
- Parsing and output use the sparse string model. Empty strings and absent fields read alike. Malformed payloads, ambiguous wildcard collisions, ANSI extensions, unusual hexadecimal tokens, floating-point boundaries and implicit field order can differ across implementations. Use explicit keys and aliases to retain a stable shape.
- Tests use synthetic inputs. The optional comparison suite starts a supplied VictoriaLogs executable on a temporary loopback port, writes a fresh fixture and compares returned fields with the local stages. Its reference checks cover deterministic queries. The local tests check `now()` and the range of `rand()` separately. No executable is downloaded.

```sh
go test -race ./internal/transform
go vet ./internal/transform
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
  go test -count=1 -run '^TestOracle$' ./internal/transform
go test -run '^$' -fuzz '^FuzzTransform$' -fuzztime=30s ./internal/transform
go test -run '^$' -fuzz '^FuzzDecode$' -fuzztime=30s ./internal/transform
```
