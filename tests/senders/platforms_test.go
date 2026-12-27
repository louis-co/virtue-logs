package senders

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

// Only the API paths are supplied here. The destination always comes from
// receiver's private httptest server, never from the fixture or environment.
func postPlatform(t *testing.T, base, endpoint, project, media, encoding string, body []byte, status, count int) http.Header {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", base+endpoint, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", media)
	if encoding != "" {
		req.Header.Set("Content-Encoding", encoding)
	}
	if endpoint == "/insert/loki/api/v1/push" {
		req.Header.Set("X-Scope-OrgID", "71:"+project)
	} else {
		req.Header.Set("AccountID", "71")
		req.Header.Set("ProjectID", project)
	}
	if media == "application/vnd.fdo.journal" {
		// journal-upload can send a live stream whose length isn't known.
		req.ContentLength = -1
		req.TransferEncoding = []string{"chunked"}
	}
	resp, err := local.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	reply, err := io.ReadAll(io.LimitReader(resp.Body, 1024))
	if err != nil || resp.StatusCode != status || len(reply) != 0 || resp.Header.Get("X-Open-VLogs-Ingested") != strconv.Itoa(count) {
		t.Fatalf("unexpected %s acknowledgement: %d, %q, %v, %v", endpoint, resp.StatusCode, reply, resp.Header, err)
	}
	return resp.Header
}

// Replay encoder-generated payloads over their documented shared transport.
// This does not launch the archived Agent or a Bindplane-managed collector.
func TestPlatformExports(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 6, 1, 12, 1, 0, 0, time.UTC) }
	_, base := receiver(t, clock)
	for i, tc := range []struct {
		name, fixture, endpoint string
		status, count           int
		sample                  map[string]string
	}{
		{"Grafana Agent Loki push", "alloy-promtail.pb.snappy", "/insert/loki/api/v1/push", 204, 3,
			map[string]string{"_msg": "order submitted", "status": "201", "item.sku": "A-12", "user_id": "u-007", "_stream": `{app="cart",filename="/var/log/store, west/server.log",job="storefront"}`}},
		{"Bindplane OTLP destination", "collector.pb", "/insert/opentelemetry/v1/logs", 200, 3,
			map[string]string{"_msg": "card authorization failed", "severity_number": "17", "service.name": "cart", "cart_id": "9007199254740993", "retryable": "true"}},
		{"Go OpenTelemetry SDK", "otel-go-sdk.pb.gz", "/insert/opentelemetry/v1/logs", 200, 1,
			map[string]string{"_msg": "receipt sent ✓", "message.id": "r-7", "span_id": "0001020304050607", "trace_id": "000102030405060708090a0b0c0d0e0f", "severity_text": "INFO", "_stream": `{service.name="mailer",service.version="1.9"}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join("..", "..", "internal", "ingest", "testdata", "telemetry", tc.fixture)
			wire, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			encoding := ""
			switch tc.fixture {
			case "collector.pb":
				var packed bytes.Buffer
				writer := gzip.NewWriter(&packed)
				if _, err = writer.Write(wire); err != nil {
					t.Fatal(err)
				}
				if err = writer.Close(); err != nil {
					t.Fatal(err)
				}
				wire = packed.Bytes()
				encoding = "gzip"
			case "otel-go-sdk.pb.gz":
				encoding = "gzip"
			}
			project := strconv.Itoa(i + 21)
			postPlatform(t, base, tc.endpoint, project, "application/x-protobuf", encoding, wire, tc.status, tc.count)
			logs := rows(t, base, project)
			if len(logs) != tc.count || len(rows(t, base, "")) != 0 {
				t.Fatalf("expected %d isolated logs, got %d", tc.count, len(logs))
			}
			seen := map[int64]bool{}
			found := false
			for _, row := range logs {
				stamp, err := time.Parse(time.RFC3339Nano, row["_time"])
				if err != nil {
					t.Fatal(err)
				}
				seen[stamp.UnixNano()] = true
				if row["_msg"] == tc.sample["_msg"] {
					for field, want := range tc.sample {
						if row[field] != want {
							t.Errorf("%s: got %q, want %q", field, row[field], want)
						}
					}
					found = true
				}
			}
			if !found {
				t.Fatalf("missing sample %v", tc.sample)
			}
			first := int64(1780315200123456789)
			if tc.fixture == "otel-go-sdk.pb.gz" {
				first += 3
			}
			for i := range tc.count {
				if !seen[first+int64(i)] {
					t.Errorf("lost nanosecond timestamp %d", first+int64(i))
				}
			}
		})
	}
}

func TestJournalUploader(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond).Add(-time.Minute)
	_, base := receiver(t, nil)
	const machine = "d4010000000000000000000000000024"
	const msg = "checkout failed\nretry scheduled ✓"
	for i := range 2 {
		var buf bytes.Buffer
		fmt.Fprintf(&buf, "__CURSOR=s=batch-%d\n__REALTIME_TIMESTAMP=%d\n_MACHINE_ID=%s\n_HOSTNAME=edge-lab\n_SYSTEMD_UNIT=checkout.service\nPRIORITY=3\nMESSAGE\n", i, now.UnixMicro()+int64(i), machine)
		// A journal binary field has a little-endian uint64 byte count.
		// Use a multibyte codepoint and embedded LF to catch line splitting.
		buf.Write(binary.LittleEndian.AppendUint64(nil, uint64(len(msg))))
		buf.WriteString(msg + "\n\n")
		encoding := ""
		wire := buf.Bytes()
		if i > 0 {
			encoding = "zstd"
			z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
			if err != nil {
				t.Fatal(err)
			}
			wire = z.EncodeAll(wire, nil)
			if err = z.Close(); err != nil {
				t.Fatal(err)
			}
		}
		h := postPlatform(t, base, "/insert/journald/upload", "24", "application/vnd.fdo.journal", encoding, wire, 200, 1)
		if h.Get("Accept-Encoding") != "zstd" {
			t.Fatalf("expected zstd negotiation, got %v", h)
		}
	}
	logs := rows(t, base, "24")
	if len(logs) != 2 || len(rows(t, base, "")) != 0 {
		t.Fatalf("expected two isolated journal events, got %v", logs)
	}
	times := map[string]bool{}
	for _, row := range logs {
		if row["_msg"] != msg || row["level"] != "error" || row["PRIORITY"] != "3" || row["__CURSOR"] != "" || row["__REALTIME_TIMESTAMP"] != "" ||
			row["_stream"] != `{_HOSTNAME="edge-lab",_MACHINE_ID="`+machine+`",_SYSTEMD_UNIT="checkout.service"}` {
			t.Errorf("unexpected journal fields %v", row)
		}
		times[row["_time"]] = true
	}
	if !times[now.Format(time.RFC3339Nano)] || !times[now.Add(time.Microsecond).Format(time.RFC3339Nano)] {
		t.Fatalf("lost microsecond precision %v", times)
	}
}
