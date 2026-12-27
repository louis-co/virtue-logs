package app

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/collector"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Start an actual VictoriaLogs process as vlinsert. A successful JSONL reply
// only confirms admission there. Check the receiving database independently.
func TestVictoriaInsertReference(t *testing.T) {
	for _, tc := range []struct {
		name                string
		plain, relay, retry bool
	}{
		{name: "zstd"},
		{name: "uncompressed", plain: true},
		{name: "retryRelay", relay: true, retry: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := leaf(t, Config{DisableInsert: !tc.relay})
			var h http.Handler = target.app
			if tc.relay {
				q, err := collector.Open(collector.Config{Dir: t.TempDir(), Destinations: []collector.Destination{{URL: target.server.URL + "/insert/multitenant/native?preserve_stream_labels=1"}}})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer cancel()
					if err := q.Shutdown(ctx); err != nil {
						t.Error(err)
					}
				})
				h, err = collector.Handler(q, &ingest.Server{Write: q.Write}, collector.Auth{})
				if err != nil {
					t.Fatal(err)
				}
			}
			var sends, flushes atomic.Int32
			var failed atomic.Bool
			edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/internal/rpc/insert":
					if r.Header.Get("Content-Type") != "application/octet-stream" || r.Header.Get("Content-Encoding") != map[bool]string{false: "zstd"}[tc.plain] {
						t.Error("unexpected content type or compression")
					}
					if sends.Add(1) == 1 && tc.retry {
						http.Error(w, "synthetic failure before commit", 503)
						return
					}
				case "/internal/rpc/force_flush":
					flushes.Add(1)
				default:
					http.NotFound(w, r)
					return
				}
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, r)
				if rec.Code != 200 && !failed.Swap(true) {
					t.Errorf("receiver returned %d on %s: %.120s", rec.Code, r.URL.Path, rec.Body.String())
				}
				w.WriteHeader(rec.Code)
			}))
			t.Cleanup(edge.Close)
			base, c := testoracle.StartWithFlags(t, "-storageNode="+strings.TrimPrefix(edge.URL, "http://"), "-select.disable", fmt.Sprintf("-insert.disableCompression=%t", tc.plain))
			c.Timeout = 25 * time.Second
			post := func(path string, id logdata.Tenant, data string) {
				req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, strings.NewReader(data))
				if err != nil {
					t.Fatal(err)
				}
				id.SetHeaders(req.Header)
				res, err := c.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				msg, _ := io.ReadAll(io.LimitReader(res.Body, 250))
				if res.StatusCode != 200 {
					t.Fatal(res.Status, string(msg))
				}
			}
			ids := []logdata.Tenant{{Account: 9, Project: 1}, {Account: 9, Project: 2}, {Account: 9, Project: 1}}
			ts := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456789*time.Nanosecond)
			for i, id := range ids {
				post("/insert/jsonline?_stream_fields=service", id, fmt.Sprintf("{\"_msg\":\"event %d ✓\",\"_time\":%q,\"service\":\"bridge\",\"nested\":{\"key\":%d}}\n", i, ts.Add(time.Duration(i)).Format(time.RFC3339Nano), i))
			}
			post("/internal/force_flush", logdata.Tenant{}, "")
			if sends.Load() < 1 || tc.retry && sends.Load() < 2 || flushes.Load() < 1 || failed.Load() {
				t.Fatalf("observed %d sends, %d flushes, failed=%t", sends.Load(), flushes.Load(), failed.Load())
			}
			checkNode(t, target, 3)
			for _, id := range []logdata.Tenant{ids[0], ids[1], {}} {
				res := request{path: queryURL + url.QueryEscape("* | sort by (_time desc)"), tenant: id}.call(t, target.app, 200)
				dec := json.NewDecoder(res.Body)
				for i := len(ids) - 1; i >= 0; i-- {
					if ids[i] != id {
						continue
					}
					var row map[string]string
					if err := dec.Decode(&row); err != nil || row["_time"] != logdata.FormatTime(ts.UnixNano()+int64(i)) || row["_msg"] != fmt.Sprintf("event %d ✓", i) || row["_stream"] != "{service=\"bridge\"}" || row["nested.key"] != fmt.Sprint(i) {
						t.Fatal(id, i, err, row)
					}
				}
				if dec.Decode(new(any)) != io.EOF {
					t.Fatalf("unexpected rows for tenant %s", id)
				}
			}
		})
	}
}

func TestVictoriaInsertRights(t *testing.T) {
	tenant := logdata.Tenant{Account: 432, Project: 95}
	row, err := ingest.AppendNativeV1(nil, tenant, logdata.Row{Time: time.Now().UnixNano(), Fields: map[string]string{"_msg": "insert", "_stream": "{}"}})
	if err != nil {
		t.Fatal(err)
	}
	writer, admin := rand.Text(), rand.Text()
	n := leaf(t, Config{Access: &Access{users: []Identity{{token: writer, Write: true, Tenant: tenant}, {token: admin, Admin: true}}}, DisableInsert: true})
	req := request{method: "POST", headers: map[string]string{"Content-Type": "application/octet-stream"}, body: string(row)}
	limited := database(t, Config{RPCMaxInsertBytes: int64(len(row) - 1)})
	closed := database(t, Config{DisableRPCInsert: true})
	for i, uri := range []string{"/internal/rpc/insert?version=v1", "/internal/insert?version=v1"} {
		req.path = uri
		req.auth = ""
		req.call(t, closed, 404)
		req.call(t, limited, 413)
		req.call(t, n.app, 401)
		req.auth = writer
		req.call(t, n.app, 403)
		req.auth = admin
		req.call(t, n.app, 200)
		checkNode(t, n, int64(i+1))
	}
	req.path = "/internal/rpc/force_flush?version=v1"
	req.body = ""
	req.auth = writer
	req.call(t, n.app, 403)
	req.auth = admin
	req.call(t, n.app, 200)
	req.call(t, closed, 404)
	if got := (request{path: "/metrics", auth: admin}).call(t, n.app, 200); !strings.Contains(got.Body.String(), "vl_rows_ingested_total{type=\"internalinsert\"} 2\n") {
		t.Error("missing internal write counter")
	}
}
