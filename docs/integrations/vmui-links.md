# Open VictoriaLogs bookmarks

Keep the part of a VictoriaLogs v1.57.0 bookmark starting at `/select/vmui/`, including the fragment after `#`. Put it after the origin and any [path prefix](../listeners.md) of your Open VLogs server. For example, with a server on port 9428 and no prefix, try [Overview](http://127.0.0.1:9428/select/vmui/#/overview) or [error logs in the last hour](http://127.0.0.1:9428/select/vmui/#/?query=level%3Aerror&g0.range_input=1h&g0.relative_time=last_1_hour&view=table).

The [explorer](../explorer.md) reads the fragment in the browser. It runs the search against the current server and replaces the current browser entry with a regular Open VLogs link ending in `#explore`. Copy that link to share the imported view. Opening a bookmark does not save it to query history. The resulting URL contains the query in its search string, which can appear in browser history and server logs on reload. Keep secrets out of bookmarks.

## What carries over

| VMUI link | Open VLogs behavior |
| --- | --- |
| `#/?query=…` | Decodes the LogsQL text once. Use `%2B` for a literal plus and `+` for a space. The default query is `*`. |
| `#/overview` | Opens the overview. A selected `field` or `stream_field` and repeated `field_value` or `stream_field_value` parameters filter the whole overview using the selection from VMUI’s log preview. For a custom LogsQL search, use VMUI’s **Open query** link. |
| `view=group`, `table`, `json` | Opens Groups (the default), Logs or JSON. `graph_mode=stats` selects Statistics. Live tail and auto refresh stay off. |
| `groupBy`, `displayFields`, `columns` | Applies the group field to the chart and grouped rows. Group display fields are comma-separated. Table columns are a JSON array. Layout lists are limited to 100 fields. |
| `limit` | Sets rows per page for this link. Missing or invalid limits and values above 1,000 use 50. The explorer can page beyond the first result set. |
| `step`, `cumulative=true` | Applies the chart interval and cumulative display. Intervals outside 250 ms to 7 days, or producing over 5,000 buckets, use automatic sizing. |

## Time ranges

The default is the last five minutes. A recognized `g0.relative_time` preset such as `last_15_minutes`, `last_24_hours` or `last_7_days` rolls forward even if the bookmark includes an old `g0.end_input`. The presets through `last_1_year` are supported. The `today` and `yesterday` presets resolve on opening to a fixed 24-hour window ending at 23:59:59.999 in the browser’s local time zone.

For a fixed search, use the UTC end and the duration together. For example, this link selects 11:00:00.123 through 12:00:12.456 UTC on June 1, 2026, with an exclusive end.

```text
/select/vmui/#/?query=service%3Aauth&g0.end_input=2026-06-01T12%3A00%3A12.456000000Z&g0.range_input=1h12s333ms&g0.relative_time=none
```

The explorer rounds sub-millisecond picker bounds outward to whole milliseconds. A LogsQL `_time` filter still follows the explorer’s query-time preference. Invalid fixed ranges or unrecognized presets stop the import before a search runs.

## Tenant and access

A bookmark without tenant IDs uses the current workspace. An explicit `accountID` and `projectID` must each appear once and fit an unsigned 32-bit integer. If they differ from the current tenant, review the query and confirm the switch before any search runs. Confirmation applies to the open link and leaves the saved tenant unchanged. A pinned tenant or the sample workspace cannot switch through a bookmark. Incomplete, duplicate or invalid IDs stop the import.

Only the supported fragment fields are interpreted. A bookmark cannot provide credentials, choose another server, start an administrative action or change server access rules. Existing Open VLogs links and workspace navigation continue to use their ordinary routes.

## Recheck locally

With the project’s Go toolchain, dependencies and Playwright browsers installed, run these commands from the repository root.

```sh
go test -mod=readonly ./internal/webui
make server
cd tests/browser
OV_BROWSER=chromium node --test --test-name-pattern=VMUI explorer.test.mjs
OV_BROWSER=webkit node --test --test-name-pattern=VMUI explorer.test.mjs
```

The tests use disposable loopback servers and browser contexts. They exercise released URL shapes, exact millisecond boundaries, a mounted prefix, navigation, tenant confirmation and rejected inputs. The pinned-tenant browser case substitutes the workspace response. To compare with a running release, ingest the same synthetic rows in both disposable stores, execute a search in VMUI, then paste the generated fragment after the Open VLogs UI path. Compare the matching rows and the time bounds. Repeat after applying a fixed time window and after opening Overview.
