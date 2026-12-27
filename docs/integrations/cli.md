# Query logs from a terminal

The Open VLogs `vlogscli` command reads the LogsQL HTTP API. It supports an interactive prompt, streaming pipelines, live tail and time histograms. Its interactive commands follow the [VictoriaLogs client guide](https://docs.victoriametrics.com/victorialogs/querying/vlogscli/). The batch flags, CSV export and histogram are Open VLogs additions.

## Start here

Build the command from the repository root. Start the server separately, or set `VLOGSCLI_URL` to a compatible server. The default endpoint is `http://localhost:9428/select/logsql/query`.

```sh
go build -o ./vlogscli ./cmd/vlogscli
./vlogscli -historyFile=
```

At the `;>` prompt, try these lines. The sample assumes you have data from the past hour. You can [insert four synthetic events](../query/filters.md#try-a-checkout-incident) first.

```text
_time:1h | stats by (app) count() events;
\c
_time:1h (error or failed)
  | fields _time, _msg;
\highlight failed
\tail failed | fields _time, _msg;
```

Press Ctrl+C to stop following live events. Use `q` and Enter to exit. Search for the literal word `q` with `"q";`.

### Interactive controls

A semicolon submits the current query. An empty line also submits a pending expression. Single quotes, double quotes and backticks protect semicolons and comment markers. The prompt reports the submitted expression and the server's `VL-Request-Duration-Seconds` value when available. Otherwise it reports local time until the response headers arrived.

| Control | Result |
|---|---|
| `?`, `\h`, `\?`, `\help` | Show controls |
| `\s`, `\m` | JSON lines or indented JSON |
| `\c`, `\logfmt`, `\csv` | Compact, logfmt or CSV |
| `\tail QUERY;` | Stream matching events until canceled |
| `\histogram QUERY;`, `\hist QUERY;` | Plot matching event counts. Choose compact mode for a chart if a JSON or CSV mode is active |
| `\wrap_long_lines` | Switch between wrapping and horizontal scrolling in the pager |
| `\enable_colors`, `\disable_colors`, `\disable_color` | Allow or escape ANSI styles in terminal compact mode |
| `\highlight TEXT` | Highlight literal text in terminal compact and logfmt output. Run `\highlight` alone to clear it |
| Up, Down | Retrieve previous and next queries |
| Ctrl+R | Search backwards for the typed text. Repeat to cycle through matches, Enter to submit |
| Ctrl+C | Cancel pending input or a running request and return to the prompt |
| `\history`, `\clear_history` | List or clear saved and in-memory queries |
| `q`, `\q`, Ctrl+D | End the session |

The `\c` command follows the v1.57.0 client. It prints a single value directly, separates an optional leading `_time` from the value with a tab, and displays multiple non-time fields as logfmt. The same command works in a script. The separate `-format=compact` flag retains the Open VLogs pipeline format described below.

For large results, `less` opens automatically when output is a terminal. Use `/` to search, `n` to find the next match, arrows to scroll and `q` to close the pager and release the server request. The client buffers up to a screen or 256 KiB before starting the pager. It then reads only as fast as the pager accepts data. Live tails bypass paging. Use `-pager=never` to disable it or `-pager=always` to force paging on a terminal. Automatic mode writes directly when `less` is unavailable.

## Pipelines

Pass one query via `-query`, `-q` or the positional argument after the flags. Quote it for the shell to protect pipes and asterisks. For a query beginning with a minus sign, use `-query` or place `--` before it.

```sh
./vlogscli -since=1h -limit=50 -format=compact \
  -query 'i(error) or failed | fields _time,_msg'

./vlogscli -since=1h -format=csv \
  'level:=error | fields _time,app,_msg'

printf '%s\n' 'level:=error | stats by (app) count() events' |
  ./vlogscli -since=1h
```

A pipe can also supply multiple queries and format commands. The final query runs at end of input even without a semicolon.

```sh
./vlogscli -since=1h <<'QUERIES'
\s
* | stats count() events;
\logfmt
level:=error
  | fields _time,app,_msg
QUERIES
```

Prompts, timing, warnings and errors go to standard error. Standard output contains results only. A failed batch query stops the script. Exit codes are 0 for success, 1 for a failed request or response, 2 for invalid setup and 130 for an interrupted request. Check the exit code when consuming a stream. An error can occur after earlier rows have been emitted.

| `-format` | Output |
|---|---|
| `json`, `jsonl`, `ndjson` | One JSON object per row, the default in a pipe |
| `pretty` | One indented JSON object per row, the default on a terminal |
| `compact` | A single selected value with optional `_time` separated by a space. Multiple values fall back to JSON lines |
| `logfmt` | Space-separated key-value pairs. Values with spaces or controls are quoted |
| `csv` | The server's CSV response with column headings. Use for finite queries |

Field order follows the server. Use `fields` to select a stable order. Compact messages may contain embedded newlines, so choose JSON lines for one record per line. Terminal compact output escapes control sequences unless `-colors` or `\enable_colors` allows ANSI SGR style codes. Other terminal commands stay escaped. Highlighting and ANSI styles are disabled for redirected output.

## Follow new events

```sh
./vlogscli -tail -since=10m -limit=20 -format=compact \
  -tail.offset=0s -tail.refreshInterval=500ms \
  'level:=error | fields _time,_msg'
```

The tail first requests up to ten minutes of matching history, then waits for new records. The client closes the response after 20 records. Omit `-limit` to keep following. Use Ctrl+C to cancel a waiting request. `-since` maps to `start_offset` when tailing. You can also set `-tail.startOffset` explicitly. Use row-local pipes that retain `_time`. Sorting, limits inside the query, aggregations and CSV require a finite result.

## Chart volume

```sh
./vlogscli -histogram -since=1h -step=5m -group=app -top=3 -buckets=12 '*'
./vlogscli -histogram -since=1h -step=5m -group=app -format=csv '*'
```

The client calls `/select/logsql/hits`. `-step` selects the counting interval. `-group` accepts a comma-separated list of fields. `-top` limits named series, with remaining groups combined when provided by the server. The chart uses one shared scale so equal counts have equal bar lengths. Zero buckets stay visible. When a series exceeds `-buckets`, adjacent buckets are summed for display. Each printed timestamp is the first bucket in its group.

For the original time grid, select `-format=json` or `-format=pretty` to return the hits object, or `-format=csv` for rows of `series,timestamp,hits`. A histogram response is limited to 16 MiB. Use a shorter interval of interest or a larger step for a smaller response. Streamed JSON records have a separate 16 MiB per-line limit.

## Connection and authentication

`-datasource.url` accepts a server base URL or a complete query endpoint. A base URL selects `/select/logsql/query`. A final `/query` is replaced with `/tail` or `/hits` for those operations. Configure `-tail.url` or `-hits.url` explicitly for a nonstandard route. Use trusted endpoints because the same authentication and custom headers apply to all three. The client rejects URL user information and does not follow redirects.

For tenant selection set `-accountID` and `-projectID`, or use repeated `-header` flags. Explicit tenant flags replace matching header values, including zero. The following requests select the same tenant in Open VLogs. **Use the ID flags with the released v1.57.0 client.** In loopback tests that client replaced header-only tenant selection with its default IDs of zero.

```sh
./vlogscli -accountID=7 -projectID=9 -limit=3 '*'
./vlogscli -header='AccountID: 7' -header='ProjectID: 9' -limit=3 '*'
```

These environment variables are read without any extra flags.

| Variable | Purpose |
|---|---|
| `VLOGSCLI_URL` | Query endpoint |
| `VLOGSCLI_ACCOUNT_ID`, `VLOGSCLI_PROJECT_ID` | Numeric tenant |
| `VLOGSCLI_BEARER_TOKEN` | Bearer authentication |
| `VLOGSCLI_USERNAME`, `VLOGSCLI_PASSWORD` | HTTP Basic authentication |
| `VLOGSCLI_HEADERS` | Comma-separated custom headers. Quote values containing commas |

Use one authentication method. Prefer injected environment variables so credentials stay out of process arguments and shell history. `-bearerToken=env:NAME`, `-password=env:NAME`, `-username=env:NAME` and `-header='X-Key: env:NAME'` resolve an existing environment value. The client accepts literal auth flags for compatibility. It passes a restricted environment to the pager.

`-password` and `-bearerToken` can also read a local regular file at startup, using `file:///absolute/path` or `file://./relative/path`. Use a private file containing one nonempty value of at most 64 KiB including any final newline. Restart the client after rotating the file. HTTP and HTTPS credential downloads are unsupported.

Where Fleet manages credentials, use an existing secret name from `fleet secrets list` and inject it for just this command. For example, if the secret is named `LOGS_READ_TOKEN`, a query can use `fleet run -s LOGS_READ_TOKEN -- ./vlogscli -bearerToken=env:LOGS_READ_TOKEN -limit=3 '*'`. Configure the trusted HTTPS endpoint first.

`-envflag.enable` also reads flags (except the command-line-only history import) from environment variables with periods replaced by underscores, retaining case. For example, `-envflag.prefix=LOGS_` makes `LOGS_datasource_url` set `-datasource.url`. Explicit flags take priority over these variables, followed by the automatic `VLOGSCLI_` variables.

Open VLogs allows IPv4 and IPv6 by default. Use `-enableTCP6=false` to restrict connections to IPv4. The v1.57.0 release defaults to IPv4 and requires `-enableTCP6` for IPv6.

TLS uses system trust by default. Configure `-tlsCAFile` for a private CA bundle, `-tlsCertFile` and `-tlsKeyFile` together for client authentication and `-tlsServerName` for a name override. `-tlsInsecureSkipVerify` disables certificate checks and prints a warning.

### Time and history

`-start` is inclusive and `-end` is exclusive. Both accept RFC 3339 timestamps or Unix seconds. `-since=30m` is shorthand for a recent lookback. [LogsQL time filters](../query/filters.md#time) also work in the expression. `-timeout=30s` sets a per-request client deadline. The server can impose its own deadline.

Open VLogs now saves interactive history to **`open-vlogscli-history`** in the current directory. VictoriaLogs uses `vlogscli-history`. Open VLogs never searches that old name automatically. To keep using an earlier **Open VLogs** file with the `Open VLogs query history v1` header, pass `-historyFile=./vlogscli-history` or move it to the new name after checking that the destination is unused. Keep the two clients on separate files.

Use `-historyFile=/path/to/private/history` to choose another location or `-historyFile=` for memory only. History files must be regular files you own, mode 0600, with a single link. Use a directory you own that others cannot write to. Symlinks and parent traversal (`..`) are rejected. If a file is incompatible or changes during a session, the CLI warns and keeps new queries in memory. Batch and piped queries never enter history.

History keeps the most recent 500 queries within 2 MiB. It skips consecutive duplicates, entries over 64 KiB and queries matching configured sensitive values or common secret-bearing terms. The filter cannot identify all private data. Use memory-only mode for sensitive queries.

### Import VictoriaLogs v1.57.0 terminal history

Close the released client first. Run the import once, from a trusted directory, using a **new** destination. For an owned, single-link file with mode 0600 or 0400, run the following commands in order.

```sh
./vlogscli -importVictoriaLogsHistory=./vlogscli-history -historyFile=./open-vlogscli-history
./vlogscli
```

The release can create a 0644 file. The importer refuses that mode. If you trust the original regular file, make a private copy without changing the source. The following example removes only the temporary copy when the subshell exits.

```sh
(
  set -eu
  umask 077
  private=$(mktemp -d)
  trap 'rm -f "$private/history"; rmdir "$private"' EXIT
  install -m 600 ./vlogscli-history "$private/history"
  ./vlogscli -importVictoriaLogsHistory="$private/history" -historyFile=./open-vlogscli-history
)
```

Import reads the source locally, reports the retained count on standard error and exits. It never runs queries, opens a prompt, merges files or overwrites an existing destination. It accepts the release's Go-quoted records, oldest first, including multiline queries and queries submitted with a blank line. It strips comments and adds a final semicolon for recall. It skips shell controls, incomplete quotes and records containing multiple expressions. A `\tail` query is eligible. The release records unsuccessful queries too, so review recalled text before submitting it.

The normal history limits and filters apply. A malformed record, an unsafe control sequence, a file over 16 MiB, an encoded line of 512 KiB or more, or no eligible queries causes import to fail without publishing a history. Use the same `-historyFile` when starting the shell if you chose a custom destination. Try `\history`, Up or Ctrl+R and press Ctrl+C to discard a recalled query. `\clear_history` clears only the active Open VLogs history.

## Compatibility with VictoriaLogs v1.57.0

The [release guide](https://github.com/VictoriaMetrics/VictoriaLogs/blob/v1.57.0/docs/victorialogs/querying/vlogscli.md) describes an interactive shell. Its binary also accepts commands on stdin and mixes results with status messages on stdout. Use the Open VLogs CLI for pipelines that require clean output and a nonzero exit code on a query error. Open VLogs sends the submitted expression to the server for parsing. The released client parses and reformats it locally before sending it. Their history files use different formats.

Run `./vlogscli -help` to inspect supported options. The two clients share 18 flag names for endpoints, tenant selection, headers, authentication, TLS, network selection, environment variables, history and version. The 21 other flags in the release cover cache, storage, memory and logging settings, including `-secret.flags`. Open VLogs rejects those flags. It has no flag dump or metrics endpoint.

## Verification

```sh
go test -race ./cmd/vlogscli ./tests/vlogscli

OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
OPEN_VLOGS_TEST_VLOGSCLI_BINARY=/absolute/path/to/vlogscli-prod \
  go test -race -count=1 -v ./cmd/vlogscli ./tests/vlogscli
```

Each environment variable enables one direction independently. The [process tests](../../tests/vlogscli/compatibility_test.go) run the released client against the Open VLogs HTTP server and a freshly built Open VLogs client against the released server. They use temporary storage, synthetic credentials and loopback connections. The [terminal tests](../../tests/vlogscli/terminal.py) use Python 3 on Unix to exercise a real prompt, history recall, query error recovery, tail output, Ctrl+C and the next query. The history migration test generates the source with the released terminal in a temporary home, imports a private copy and checks cancellation, multiline search, recall across restarts, clearing and source preservation. Install `less` for the released client's pager. The [in-process reference test](../../cmd/vlogscli/reference_test.go) also checks grouped histograms and all five output formats.
