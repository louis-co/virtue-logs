# Transformation compatibility with VictoriaLogs v1.57.0

The [LogsQL pipe reference](https://docs.victoriametrics.com/victorialogs/logsql/#pipes) guided the queries. The expected behavior below comes from HTTP requests to the released server. The executable identified itself as `victoria-logs-20261225-122015-tags-v1.57.0-0-g0df6f2010a`.

## What was compared

[The HTTP suite](../../tests/query-language/transform_compatibility_test.go) runs 55 cases against the same pinned answers on both servers. It uses the [synthetic query fixture](../../tests/query/testdata/events.ndjson) in a temporary Open VLogs store and a separate VictoriaLogs process started by `internal/testoracle`. Each server receives a fresh JSON-line insert and flush. Requests use a fixed interval and tenant. No existing database is opened.

- 22 successful JSON queries compare field names, values, missing fields and row order. Only the outer JSON object keys are normalized. The strings inside packed fields must match exactly. Two cases use a hidden source field.
- 27 CSV queries compare the media type and exact response bytes, including headers, missing cells, doubled quotes and embedded newlines.
- Six rejected queries check HTTP 400 and a nonempty diagnostic. Error wording is implementation-specific.

All 55 cases passed on both servers. The count covers only the transformation queries in this suite.

## Results

| Query fragment | Observed behavior and implementation change |
|---|---|
| `extract '<word> <word>' keep_original_fields` | For `begin attempt` with no original `word`, the result is `attempt`. Only the final capture writes the field. Earlier captures still consume input. |
| `extract_regexp '(?P<user>begin)\|(?P<user>retry)' skip_empty_results` | If the final group is unmatched, the original user survives. Both extraction pipes now apply the overwrite policy against the incoming row. |
| `extract '<_> <plain:_>'` | The first slot skips a word. The second writes the field named `_`. A rule-qualified name is distinct from an anonymous placeholder. |
| `format '<urlencode:raw>'` | `a~b / +ü` becomes `a%7Eb+%2F+%2B%C3%BC`. URL decoding restores the original. |
| `fields id,user,trace \| pack_logfmt as line` | The sparse fixture row with ID `g` yields `id=g user= trace=`. JSON packing omits the empty fields. Adding `drop_empty_fields` removes empty logfmt entries. |
| `pack_logfmt fields(note) as line` | A quoted value containing an apostrophe or less-than sign uses `\u0027` or `\u003c`. ASCII control characters also trigger quoting. Re-unpacking restores the text. |
| `fields user,app,id \| copy * as old.* \| coalesce(old.*) as chosen` | For ID `b`, the result is `A`, previously `cart`. New columns follow the projected source order. Overwrites keep an existing destination in place. |
| `fields user,app,id \| rename user as name` | CSV contains `app,id,name`. Removed and moved columns no longer remain in the header as empty copies. |
| `unpack_json from payload preserve_keys (obj*)` | Both servers reject wildcard preservation keys. A wildcard is also invalid in a named extract or format placeholder. Prefix selectors in `fields (...)` remain valid. |

An exact `fields` or `keep` projection fixes the CSV header, including on an empty result. A subsequent explicit sort promotes sort keys ahead of the remaining columns. Packed output observes that same order. A transformation such as `delete`, `rename` or `format` instead gives a sorted CSV header drawn from the resulting columns, with no header when the result is empty. Use a final exact projection to select the export order. For instance, both servers export `id,user` for `id:=b | fields user,app,id | delete app`.

Both servers rejected `pack_csv` and `unpack_csv`. Request CSV with `format=csv` on `/select/logsql/query`. A literal `split ','` can separate simple lists and does not interpret CSV quoting.

## Packing selected columns

The [packing HTTP suite](../../tests/query/pack_test.go) adds 37 checks on each server. They cover 27 individual packed values, three ordered pairs of dense and sparse rows, tenant isolation and six rejected expressions. Both servers passed all 37 checks. A separate Open VLogs check verifies that packing `_stream` removes a hidden stream label. The release retained the label inside that string even when it hid the corresponding top-level field. Open VLogs keeps its stricter redaction.

For a direct pack with an exact selection followed by an exact `fields` or `keep`, the surviving output fields lead in projection order. Remaining selected inputs follow in pack order. The destination is written after reading the input. A prior exact input projection takes precedence.

| Query | Packed value |
|---|---|
| `id:=b \| pack_json fields(user,app,id) as doc \| fields doc` | `{"user":"A","app":"cart","id":"b"}` |
| `id:=b \| pack_json fields(user,app,id) as doc \| fields id,doc` | `{"id":"b","user":"A","app":"cart"}` |
| `id:=g \| pack_logfmt fields(id,user,trace) as doc \| fields doc` | `id=g user= trace=` |
| `id:=g \| pack_logfmt fields(user,missing,id) as doc \| fields id,doc` | `id=g user= missing=` |
| `id:=b \| pack_logfmt fields(user,id,u*,us*) as doc \| fields doc` | `id=b user=A user=A user=A` |

Exact logfmt selections reserve empty slots even for unknown names. JSON omits empty values. A hidden or deleted source key gets no slot in a direct pack. A preceding explicit `fields` pipe can create a named empty column, but cannot restore its hidden value. An immediately following `drop_empty_fields` removes empty slots and preserves the relative order of the surviving projected columns.

Each matching selector writes a copy, so overlapping selectors can produce duplicate keys even inside a JSON string. A bare `*` selects each input column once. To exclude fields, use a preceding `delete secret,private.*`. The name `-secret` is literal. Both servers reject unquoted `!secret` and separate `except (...)` or `exclude (...)` clauses.

## Remaining differences observed in exploratory queries

- When a rank alias collides with an existing field, the release can produce duplicate CSV header names with fewer cells than headers. Choose a distinct rank alias. Open VLogs keeps just one column of that name when sorting a known projection.
- A wildcard or an unrestricted output can cause VictoriaLogs to use the physical source block's schema, including constant columns and fields present only in other rows. Open VLogs receives sparse row maps without that schema. For example, without a final projection, `id:=g | pack_logfmt fields(id,user,trace) as doc` returned `id=g trace= user=` on the release. Open VLogs sees only `id=g`. Use an exact input projection or select `fields doc` after an exact pack for fixed slots.
- Dynamic unpacking, intervening transformations and sort keys outside the known projection can introduce dependencies the packer cannot recover. Order can differ in those cases. List candidates explicitly when wildcard order affects `coalesce`.
- The comparison does not establish equivalence for malformed payloads, ambiguous collisions or numeric and timestamp precision. Existing precision rules and resource limits remain in effect. Projected wildcard mappings also bound generated name bytes at compile time.

## Reproduce

From the repository root, set `OPEN_VLOGS_TEST_REFERENCE_BINARY` to a local v1.57.0 executable. The tests do not download software. Without the variable, the release comparisons skip and the local expectations still run.

```sh
GOMAXPROCS=2 go test -race -count=1 ./internal/transform ./internal/ql ./internal/search
GOMAXPROCS=2 go test -race -count=1 -run '^TestPacking(Oracle)?$' ./tests/query
GOMAXPROCS=2 go test -count=1 -run '^TestTransformCompatibility(Oracle)?$' ./tests/query-language
```
