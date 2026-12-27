# Explore Open VLogs with Logchef

Use Logchef's [VictoriaLogs source](https://docs.victoriametrics.com/victorialogs/integrations/logchef/) to search the logs already in Open VLogs. Logchef keeps its own users and source settings in SQLite in this example. It sends LogsQL to Open VLogs for results, field discovery, histograms and alert evaluations. No data export or additional Open VLogs plugin is required.

## Try a checkout incident locally

Use the [Logchef v2.9.0 release](https://github.com/mr-karan/logchef/releases/tag/v2.9.0) for your platform. Put the verified `logchef` executable on your PATH. This example uses two private HTTP listeners and local sign-in. Keep both bound to loopback.

1. From the repository root, build Open VLogs and start an empty store in a terminal. Keep the data directory if you intend to restart it.

   ```sh
   mkdir -p bin
   go build -o bin/open-vlogs ./cmd/open-vlogs
   storage=$(mktemp -d)
   bin/open-vlogs -storageDataPath="$storage" -httpListenAddr=127.0.0.1:9428 -demo.disable
   ```

2. In another terminal at the repository root, load [seven synthetic events](../../examples/logchef/orders.ndjson) once. Open VLogs assigns the arrival time to these rows because `_time` is zero. The stream fields matter for the source selector and region picker.

   ```sh
   curl -fsS -H 'AccountID: 7' -H 'ProjectID: 42' \
     -H 'Content-Type: application/x-ndjson' \
     --data-binary @examples/logchef/orders.ndjson \
     'http://127.0.0.1:9428/insert/jsonline?_stream_fields=service,region'
   ```

3. Supply `LOGCHEF_AUTH__API_TOKEN_SECRET` and `LOGCHEF_AUTH__LOCAL__ADMIN_PASSWORD` through your secret manager as environment variables for Logchef. Use separate random values, at least 32 and 10 characters respectively. The first signs tokens. The second bootstraps the local operator account. See [Logchef authentication](https://logchef.app/getting-started/configuration/).

   Start in a fresh writable directory so [the configuration](../../examples/logchef/config.toml) and [provisioning file](../../examples/logchef/provisioning.toml) create an isolated database. When adapting to existing teams, review [provisioning](https://logchef.app/getting-started/provisioning/) and use `dry_run = true` first. Matching entries may be updated.

   ```sh
   work=$(mktemp -d)
   cp examples/logchef/config.toml examples/logchef/provisioning.toml "$work/"
   (cd "$work" && logchef -config config.toml)
   ```

4. Open [Logchef](http://127.0.0.1:8125), sign in as `operator@example.invalid` and choose **Checkout operators → Checkout production**. Search the last 15 minutes. The source shows five production checkout rows. The development and catalog controls stay hidden.

| Editor | Query | Expected result |
| --- | --- | --- |
| LogchefQL | `level="error" and service="checkout"` | Orders 32 and 33 |
| LogchefQL | `level="error" \| count() as value by region` | One error in each region |
| LogsQL | `* \| stats by (region) count() as events \| sort by (events desc)` | East 3, west 2 |
| LogsQL | `env:="dev" or service:="catalog"` | No rows |

In Logchef v2.9.0, switching to [native LogsQL](https://logchef.app/guide/logsql-queries/) can leave the table showing zero columns after aggregation. Choose **Columns → Select All** or **JSON view** to see the new fields.

- Group the histogram for `*` by `level`. Across all buckets, expect two errors, two informational events and one warning.
- Within five minutes of loading the sample, preview an alert for `level:="error" | stats count() as value` in native mode. A five-minute lookback and threshold greater than 1 should match with value 2. Grouping by region gives 1 per group, so neither matches. You can test without saving an alert or setting a destination.
- To try [windowed search](https://logchef.app/guide/windowed-search/), set `enabled = true` under `[sources.connection.optimizer]` in the copied provisioning file and restart Logchef in the same directory. Selecting the `east` stream value should return three rows.
- To test live tail, subscribe to `*` and send one new event from another terminal. Allow several seconds for buffering before looking for `order-36`.

```sh
curl -fsS -H 'AccountID: 7' -H 'ProjectID: 42' \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary '{"_time":0,"_msg":"payment accepted","service":"checkout","env":"prod","region":"west","level":"info","order_id":"order-36"}' \
  'http://127.0.0.1:9428/insert/jsonline?_stream_fields=service,region'
```

Stop each foreground process with Ctrl+C. The temporary directories contain the log store and the Logchef database. Remove only those directories when finished.

## Connect existing sources

Follow [Logchef's VictoriaLogs setup](https://logchef.app/tutorials/victorialogs/). Select **VictoriaLogs**, enter the base URL reachable from the Logchef server (omit `/select/logsql`), set timestamp `_time` and map severity to your field. Assign the source to a team. In containers, loopback refers to the current container.

The example routes requests using `AccountID: 7` and `ProjectID: 42`. Its source scope `{service="checkout"} env:="prod"` travels as `extra_filters` on the query forms. If `service` is an ordinary field, use `service:="checkout" env:="prod"` instead. Adapt both tenant IDs and field names to real records.

Use TLS and an [Open VLogs access policy](../operations.md#authentication-and-isolation) outside this isolated setup. Anyone with direct access to an unprotected listener can choose tenant headers and omit the source scope. For a protected upstream, put `secret_ref` with the name of an environment variable directly under `[[sources]]`. Set `mode = "bearer"` under `[sources.connection.auth]` to supply a read token, or `mode = "basic"` with a `username` to supply its password. Leave credentials out of TOML.

## Reproduce the checks

[Go contract tests](../../tests/logchef/contract_test.go) ingest, flush and reopen on-disk data before replaying the observed HTTP forms. The [release test](../../tests/logchef/verify.py) starts the two executables on private ephemeral ports and exercises the real Logchef API. It requires Python 3.9+ and the built server above.

```sh
go test -race ./tests/logchef
OV_BINARY="$PWD/bin/open-vlogs" python3 tests/logchef/verify.py --logchef "$(command -v logchef)"
```

For the optional [browser checks](../../tests/logchef/browser.cjs), install dependencies with `npm ci --prefix tests/browser` and use a matching Playwright Chromium installation or set `CHROMIUM_EXECUTABLE`.

```sh
NODE_PATH="$PWD/tests/browser/node_modules" OV_BINARY="$PWD/bin/open-vlogs" \
  python3 tests/logchef/verify.py --logchef "$(command -v logchef)" --browser
```

Observed with Logchef v2.9.0 on macOS arm64, including the browser's five-row table, both grouped display modes and an unsaved alert preview. The [test relay](../../tests/logchef/relay.py) checks tenant and synthetic Basic or Bearer credentials, then strips authentication before forwarding to the local store. It also checks source scope on form-encoded POSTs.

| Observed upstream operation | Coverage |
| --- | --- |
| `GET /health`, `field_names`, `field_values`, `stream_field_names` | Source checks, scoped schema and value frequencies |
| `/select/logsql/query`, `hits` | Compiled and native queries, grouped histograms, stream filters and window cursors spanning equal timestamps |
| `stats_query` | Scalar and grouped previews, historical backtest via repeated instant evaluations |
| `tail` | NDJSON rows received by Logchef and forwarded as server-sent events |

Tests include controls in a separate project and outside the source filter. They cover local sign-in and request headers. Production identity providers, TLS, scheduled notification delivery and other Logchef versions remain untested.
