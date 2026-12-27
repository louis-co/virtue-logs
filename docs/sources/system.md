# Journald and Syslog inputs

Open VLogs accepts Linux journal exports over HTTP and Syslog over separately configured sockets. The examples use only loopback and synthetic data. Start the server with these options from the repository root.

```sh
go run ./cmd/open-vlogs \
  -httpListenAddr=127.0.0.1:9428 \
  -syslog.listenAddr.tcp=127.0.0.1:1514 \
  -syslog.listenAddr.udp=127.0.0.1:1514 \
  -syslog.timezone=UTC \
  -syslog.useRemoteIP.tcp
```

Skip the Syslog flags for HTTP-only ingestion. Extra listeners are disabled by default. Do not expose unauthenticated listeners to untrusted networks. The HTTP authentication policy does not cover separate sockets.

## Journal upload

Use the following base URL in `/etc/systemd/journal-upload.conf` on a Linux system running [systemd-journal-upload](https://www.freedesktop.org/software/systemd/man/latest/journal-upload.conf.html). The sender appends `/upload`. The `Compression=` and `Header=` options require systemd 258 or newer. On 257, omit those lines and set the tenant at a trusted gateway or with `-journald.tenantID`.

```ini
[Upload]
URL=http://127.0.0.1:9428/insert/journald
Compression=zstd:4
Header=AccountID: 42
Header=ProjectID: 9
```

For a direct request, use the full path and the exact MIME type. The following sample uses receipt time.

```sh
printf '_HOSTNAME=edge-03\n_SYSTEMD_UNIT=shop.service\nPRIORITY=4\nMESSAGE=Slow inventory refresh\n\n' |
  curl --fail-with-body --silent --show-error \
    -H 'Content-Type: application/vnd.fdo.journal' \
    --data-binary @- http://127.0.0.1:9428/insert/journald/upload
```

The endpoint accepts POST and PUT. It advertises `Accept-Encoding: zstd` on success. A sender may stream a chunked request. Completed entries are published while it remains open. [Journal export format](https://systemd.io/JOURNAL_EXPORT_FORMATS/) separates entries with a blank line. A text field uses `NAME=value`. A binary field uses the name, a newline, an unsigned 64-bit little-endian byte count, exactly that many bytes, and a newline. A malformed binary length or an entry above the configured line limit returns HTTP 400. Earlier completed entries can already have been stored. A failed write returns HTTP 503.

| Sender field | Stored behavior |
|---|---|
| `MESSAGE` | Becomes `_msg`. Repeated fields keep the last value. Embedded newlines and NULs survive. Invalid UTF-8 is replaced in the common string model. |
| `__REALTIME_TIMESTAMP` | Unix microseconds, promoted to `_time`. Missing, malformed, overflowing or zero times use receipt time. |
| `PRIORITY` | Retained, with `level` derived from codes 0 through 7. Other codes carry through verbatim. |
| `_MACHINE_ID`, `_HOSTNAME`, `_SYSTEMD_UNIT` | Nonempty values identify the default stream. |
| Other `__*` fields | Dropped by default. Use `-journald.includeEntryMetadata` to keep them. |

Use `-journald.timeField`, `-journald.streamFields`, `-journald.ignoreFields`, `-journald.tenantID=42:9` and `-journald.useRemoteIP` to set defaults. Requests can override fields with `VL-Time-Field`, `VL-Stream-Fields` and `VL-Ignore-Fields`. `AccountID` and `ProjectID` select the destination tenant. Supplying either header selects the header pair, with an omitted partner set to zero. An explicit pair of zeroes selects tenant 0:0 even when a different fallback was configured. Enforce tenant and field policy at a trusted gateway. Invalid journal names are skipped. Numeric prefixes, lowercase letters and punctuation other than underscores are invalid.

### Check journal restarts on Linux

The [continuous sender test](../../tests/senders/journal_continuous_test.go) needs an isolated Linux guest with loopback, a local filesystem supporting inotify, the systemd journal tools and no configured upload URL. Use a guest with no external network interface. No system service is started. From the repository root with Go and the module dependencies available locally, run the following command. Adjust the executable paths for the guest.

```sh
(
  set -eu
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
  export GOMAXPROCS=2 GOPROXY=off
  go build -o "$work/open-vlogs" ./cmd/open-vlogs
  OPEN_VLOGS_TEST_SERVER="$work/open-vlogs" \
  OPEN_VLOGS_TEST_JOURNAL_REMOTE=/usr/lib/systemd/systemd-journal-remote \
  OPEN_VLOGS_TEST_JOURNAL_UPLOAD=/usr/lib/systemd/systemd-journal-upload \
  OPEN_VLOGS_TEST_JOURNALCTL=/usr/bin/journalctl \
    go test -count=1 -v -run '^TestReleasedJournalContinuous$' ./tests/senders
)
```

The test uses [systemd-journal-remote](https://www.freedesktop.org/software/systemd/man/latest/systemd-journal-remote.service.html) to create four synthetic journal files. It moves them into a private directory in stages, keeping earlier files available across restarts. Every reader uses that directory explicitly. A live [uploader](https://www.freedesktop.org/software/systemd/man/latest/systemd-journal-upload.service.html) follows the directory and saves its cursor in a temporary state file. The test checks the initial upload, new arrivals while running, a batch added during downtime and another after recovery. It checks all eight IDs, multiline UTF-8 messages, microsecond timestamps, stream labels and tenant isolation.

On the first restart, a loopback endpoint records the attempted IDs and returns HTTP 503 before forwarding any data. The test requires a nonzero exit, unchanged state and unchanged stored rows. The [257.13 uploader](https://github.com/systemd/systemd/blob/v257.13/src/journal-remote/journal-upload-journal.c) can include the saved entry when seeking. If the rejected request repeats that boundary ID, the test uses the last stored `__CURSOR` (enabled by `-journald.includeEntryMetadata`) with [journalctl --after-cursor](https://www.freedesktop.org/software/systemd/man/latest/journalctl.html) to find the first unread entry and passes its cursor to the uploader with `--cursor=`. Otherwise it resumes from `--save-state` alone. Verbose output identifies the path taken.

On Debian 257.13 ARM64 the default restart attempted entries 4, 5 and 6 after a successful checkpoint at 4. Passing `--after-cursor` for entry 4 directly to the uploader alongside the saved state also repeated entry 4 in a separate run. Resolving entry 5 with `journalctl --after-cursor` and passing `--cursor` for entry 5 to the uploader left each of the eight entries present exactly once. Use an exact cursor from the same journal and machine. If the cursor has been vacuumed, inspect the gap before resuming.

This checks explicit process restarts and file arrivals. It does not test service-manager restarts, in-place file growth, or lost acknowledgments after writes. Open VLogs does not deduplicate journal cursors. Replaying an accepted entry can create another row.

## Syslog senders

With the TCP and UDP listeners above, send a synthetic [RFC 5424](https://www.rfc-editor.org/rfc/rfc5424) error and [RFC 3164](https://www.rfc-editor.org/rfc/rfc3164) notice.

```sh
python3 - <<'PY'
from datetime import datetime, timezone
import socket

addr = ("127.0.0.1", 1514)
event = b'<147>1 - edge-03 catalog 927 E42 [trace@32473 id="ab01"] cache unavailable'
with socket.create_connection(addr) as tcp:
    tcp.sendall(str(len(event)).encode() + b' ' + event)
stamp = datetime.now(timezone.utc).strftime("%b %d %H:%M:%S")
with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
    udp.sendto(f"<13>{stamp} edge-03 scheduler[802]: completed".encode(), addr)
PY
```

For rsyslog, a forwarding action can use `*.* @@127.0.0.1:1514;RSYSLOG_SyslogProtocol23Format`. For syslog-ng, configure a destination such as `network("127.0.0.1" transport("tcp") port(1514));` inside an appropriate destination block. Forwarding actual system logs may include sensitive data.

The receiver accepts newline, CRLF and NUL separators, multiple records per datagram, and [RFC 6587](https://www.rfc-editor.org/rfc/rfc6587) octet-counted frames. Use byte counts for messages containing newlines. An excessive or truncated count terminates that input. A long delimited line is discarded through the separator. UDP has no delivery guarantee. Syslog has no per-event application acknowledgment.

| Input | Mapping |
|---|---|
| PRI | `priority`, `facility`, `severity`, `facility_keyword` and `level`. |
| Header | `format`, `hostname`, `app_name`, `proc_id` and, for RFC 5424, `msg_id`. Missing RFC 5424 header values retain their `-` placeholder. Standard stream labels are hostname, application and process. |
| Timestamp | RFC 5424 accepts fractional seconds and offsets. A nil timestamp uses receipt time. RFC 3164 uses `-syslog.timezone` (default server local time) and resolves dates over one day in the future to the previous year. |
| Structured data | Adjacent blocks are parsed into `SD-ID.parameter` fields. Quoted values support escaped quotes, backslashes and closing brackets. |
| CEF | A valid `CEF:` event yields `cef.version`, `cef.device_vendor`, `cef.device_product`, `cef.device_version`, `cef.device_event_class_id`, `cef.name`, `cef.severity` and `cef.extension.*`. Vendor, product and event class join the default stream. A CEF extension named `msg` remains `cef.extension.msg`. The server's default message is used when `_msg` is absent. |
| CEE | A valid `@cee:` JSON object is flattened. `_msg` or `message` supplies the message. An embedded `_time` does not replace the envelope time. |
| Fallbacks | Ordinary text, invalid CEE/CEF or unparsed payloads are preserved as messages. Malformed structured data may retain the unparsed suffix. Invalid envelope timestamps are counted and skipped. |

### Listener options

Repeat a transport flag for additional listeners. Values correspond by position within each transport. Use explicit placeholders when skipping the first listener's options. For example, `-syslog.listenAddr.tcp=127.0.0.1:1514,127.0.0.1:2514 -syslog.tenantID.tcp=1:0,2:0 -syslog.compressMethod.tcp=none,gzip` accepts two independent feeds.

Replace `TRANSPORT` below with `tcp`, `udp` or `unix`.

| Option | Value |
|---|---|
| `-syslog.listenAddr.TRANSPORT` | TCP/UDP host and port, a Unix stream socket path, or `unixgram:/path/to/socket` for datagrams. Choose an unused path in a private directory. |
| `-syslog.tenantID.TRANSPORT` | Unsigned account and project identifiers, for example `7:21`. |
| `-syslog.streamFields.TRANSPORT` | A comma-separated list or JSON array such as `["hostname","app_name"]`. |
| `-syslog.ignoreFields.TRANSPORT`, `-syslog.decolorizeFields.TRANSPORT` | Field names or trailing-star prefixes to drop or strip ANSI sequences from. |
| `-syslog.extraFields.TRANSPORT` | JSON object, for example `{"cluster":"eu-west"}`. |
| `-syslog.useLocalTimestamp.TRANSPORT` | Keep original `timestamp` and use receipt time as `_time`. |
| `-syslog.useRemoteIP.TRANSPORT` | Use the direct network peer for `remote_ip`. Unix sockets have no IP address. |
| `-syslog.compressMethod.TRANSPORT` | `none`, `gzip`, `deflate` or `zstd`. Compress a whole stream or each datagram independently. |

For TLS over TCP, set `-syslog.tls`, `-syslog.tlsCertFile` and `-syslog.tlsKeyFile` with local PEM paths. The default minimum is TLS 1.3. For TLS 1.2 senders, `-syslog.tlsMinVersion=TLS12` and optionally `-syslog.tlsCipherSuites` select supported TLS 1.2 suites. Require a trusted client certificate with `-syslog.mtls` and optionally `-syslog.mtlsCAFile`. New handshakes refresh certificate files at most once per second. A failed refresh rejects new connections until the configuration is valid.

## Verify the data

For the synthetic HTTP and socket examples above, query the default tenant.

```sh
curl --fail-with-body --silent --show-error http://127.0.0.1:9428/select/logsql/query \
  --data-urlencode 'query=_time:10m (hostname:edge-03 OR _HOSTNAME:edge-03)'
```

The repository's [journal fixture](../../internal/ingest/testdata/journal-export.bin) and [Syslog examples](../../internal/ingest/testdata/syslog.json) are synthetic wire samples with fixed event times. A short retention window can exclude old samples. Run the tests for deterministic checks against an in-memory sink.

```sh
go test -race -run '^(TestJournal|TestSyslog)' ./internal/ingest
go test -run '^$' -fuzz '^FuzzJournalEntry$' -fuzztime=15s ./internal/ingest
go test -run '^$' -fuzz '^FuzzSyslog$' -fuzztime=15s ./internal/ingest
```

The default tests use loopback HTTP, TCP, UDP, Unix sockets and TLS with simulated senders. They cover the documented [Journald](https://docs.victoriametrics.com/victorialogs/data-ingestion/journald/) and [Syslog](https://docs.victoriametrics.com/victorialogs/data-ingestion/syslog/) inputs. Selected field mappings and framing were compared against VictoriaLogs v1.56.0. The [optional collector suite](clients.md#released-syslog-clients) also ran rsyslog 8.2610.0 and syslog-ng 4.13.1 over TCP. The [Linux process suite](clients.md#released-linux-journal-tools) ran systemd-journal-upload and journalctl 257.13 against a private synthetic journal. A separate simulation checks zstd after the first chunked upload.
