package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestBatchInternLifecycle(t *testing.T) {
	server := Server{Write: func(context.Context, logdata.Tenant, []logdata.Row) error { return nil }}
	b := server.NewBatch(t.Context(), "test", logdata.Tenant{Account: 1}, Options{StreamFields: []string{"app"}})
	add := func() {
		t.Helper()
		f, err := b.Fields([]byte(`{"app":"gateway","_msg":"hello","_time":1798200000123456789}`))
		if err != nil {
			t.Fatal(err)
		}
		if err = b.Add(Record{Fields: f}); err != nil {
			t.Fatal(err)
		}
	}
	add()
	if b.intern != nil {
		t.Fatal("allocated a cache on a single row")
	}
	add()
	first := b.intern
	if first == nil || b.internUntil.Before(time.Now().Add(5*time.Minute)) {
		t.Fatal("expected cache with default lifetime")
	}
	add()
	if b.intern != first {
		t.Fatal("cache was discarded between rows")
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	b.Tenant = logdata.Tenant{Account: 2, Project: 9}
	add()
	if b.intern == first || b.internTenant != b.Tenant {
		t.Fatal("tenant cache survived a change")
	}
	if got := b.pending[0].Fields["_stream_id"]; got != logdata.StreamID(b.Tenant, `{app="gateway"}`) {
		t.Fatal("wrong tenant identity", got)
	}
	previous := b.intern
	b.internUntil = time.Now().Add(-time.Second)
	add()
	if b.intern == previous {
		t.Fatal("expired cache reused")
	}

	s := &Server{InternStringDisableCache: true}
	b = s.NewBatch(t.Context(), "test", logdata.Tenant{}, Options{})
	add()
	add()
	if b.intern != nil {
		t.Fatal("disabled cache used")
	}
	s = &Server{InternStringCacheExpireDuration: time.Nanosecond}
	b = s.NewBatch(t.Context(), "test", logdata.Tenant{}, Options{})
	add()
	add()
	first = b.intern
	if first == nil || !b.internUntil.Before(time.Now().Add(time.Second)) {
		t.Fatal("ignored configured lifetime")
	}
	b.internUntil = time.Now().Add(-time.Second)
	add()
	if b.intern == first {
		t.Fatal("cache did not expire at configured lifetime")
	}
}

// Cross the 1024-row storage flush and reuse stream slots repeatedly. The
// optional release binary receives exactly the same mixed, compressed rows.
func TestJSONLinesBatchReference(t *testing.T) {
	base, client := testoracle.Start(t)
	const count = 1100
	var body bytes.Buffer
	start := time.Now().Add(-time.Minute).UnixNano()
	for i := range count {
		fmt.Fprintf(&body, `{"ts":%d,"id":%d,"app":"node-%02d","zone":"eu","ok":true,"value":-12.125,"http":{"request":{"bytes":%d},"status":201},"msg":"café \"ready\" %d"}`+"\n", start+int64(i), i, i%53, 1234567890123456789+int64(i), i)
	}
	tenant := logdata.Tenant{Account: 19, Project: 23}
	const path = "/insert/jsonline?_msg_field=msg&_time_field=ts&_stream_fields=zone,app"
	h := newJSONReceiver(&Server{})
	w := h.request(t, http.MethodPost, path, body.String(), map[string]string{"AccountID": "19", "ProjectID": "23", "Content-Encoding": "gzip"})
	if w.Code != http.StatusOK || len(h.rows) != count || !slices.Equal(h.tenants, []logdata.Tenant{tenant, tenant}) {
		t.Fatalf("HTTP %d, got %d rows and batches %v", w.Code, len(h.rows), h.tenants)
	}
	send := func(path string, raw []byte) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		tenant.SetHeaders(req.Header)
		if len(raw) > 0 {
			req.Header.Set("Content-Encoding", "gzip")
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
		if err != nil || res.StatusCode/100 != 2 {
			t.Fatalf("reference %s HTTP %d, %v: %.512s", path, res.StatusCode, err, data)
		}
		return data
	}
	send(path, jsonCompressed(t, body.Bytes(), "gzip"))
	send("/internal/force_flush", nil)
	response := send("/select/logsql/query?query=%2A", nil)
	want := make(map[string]map[string]string, count)
	d := json.NewDecoder(bytes.NewReader(response))
	for d.More() {
		var row map[string]string
		if err := d.Decode(&row); err != nil {
			t.Fatal(err)
		}
		delete(row, "_stream_id")
		if want[row["id"]] != nil {
			t.Fatalf("duplicate row %q", row["id"])
		}
		want[row["id"]] = row
	}
	if len(want) != count {
		t.Fatalf("reference returned %d rows, want %d", len(want), count)
	}
	for _, r := range h.rows {
		got := maps.Clone(r.Fields)
		if got["_stream_id"] != logdata.StreamID(tenant, got["_stream"]) {
			t.Fatalf("stream mismatch: %v", got)
		}
		delete(got, "_stream_id")
		if !maps.Equal(got, want[got["id"]]) {
			t.Fatalf("local: %v, reference: %v", got, want[got["id"]])
		}
		delete(want, got["id"])
	}
}

func TestJSONLineCacheParity(t *testing.T) {
	var buf bytes.Buffer
	for i := range 1200 {
		fmt.Fprintf(&buf, `{"service":"node-%d","level":"info","ts":1798200000123456789,"message":"event %d","request":{"status":%d,"addr":"192.0.2.1"},"secret":"drop","hidden":"x","_stream_id":"forged"}`+"\n", i%17, i, i%3+200)
	}
	buf.WriteString("{\"invalid\":01}\n" + `{"a.b":"ambiguous","a":{"b":true}}` + "\n")
	for _, debug := range []bool{true, false} {
		run := func(disabled bool) ([]logdata.Row, Metrics) {
			var rows []logdata.Row
			s := &Server{
				InternStringDisableCache: disabled,
				Write: func(_ context.Context, _ logdata.Tenant, in []logdata.Row) error {
					rows = append(rows, in...)
					return nil
				},
				Debug: func(_ logdata.Tenant, r logdata.Row) { rows = append(rows, r) },
			}
			mux := http.NewServeMux()
			s.RegisterJSON(mux)
			u := "/insert/jsonline?_stream_fields=service,hidden&_msg_field=message&_time_field=ts&ignore_fields=secret,hidden"
			if debug {
				u += "&debug=1"
			}
			req := httptest.NewRequest(http.MethodPost, u, bytes.NewReader(buf.Bytes()))
			req.ContentLength = 16 // force repeated refills with a short transfer hint
			req.Header.Set("AccountID", "9")
			res := httptest.NewRecorder()
			mux.ServeHTTP(res, req)
			if res.Code != 200 || len(rows) != 1200 {
				t.Fatalf("status=%d rows=%d response=%s", res.Code, len(rows), res.Body.String())
			}
			var total uint64
			for i, r := range rows {
				total += uint64(r.Size())
				if r.Fields["_msg"] != fmt.Sprintf("event %d", i) || r.Fields["_stream"] != fmt.Sprintf(`{service="node-%d"}`, i%17) || r.Fields["secret"] != "" || !strings.HasPrefix(r.Fields["_stream_id"], "00000009") {
					t.Fatalf("bad row %d: %v", i, r)
				}
			}
			want := Metrics{Requests: 1, Invalid: 2}
			if debug {
				want.Debug, want.DebugBytes = 1200, total
			} else {
				want.Ingested, want.Bytes = 1200, total
			}
			got := s.Metrics()["jsonline"]
			if got != want {
				t.Fatalf("metrics changed: got %+v, want %+v", got, want)
			}
			return rows, got
		}
		before, m := run(true)
		after, n := run(false)
		if m != n || !slices.EqualFunc(before, after, func(a, b logdata.Row) bool { return a.Time == b.Time && maps.Equal(a.Fields, b.Fields) }) {
			t.Fatal("cache changed visible results")
		}
	}
}

func TestDecodedJSONMatchesGenericNormalization(t *testing.T) {
	longKey := strings.Repeat("a", 129)
	longMsg := strings.Repeat("b", 32000)
	for _, tc := range []struct {
		name, body string
		opts       Options
	}{
		{"controls", `{"key":"a\u0000b","_msg":"\u001b[32mgreen\u001b[0m","escaped":"\uD800","bad":null,"empty":""}`, Options{DecolorizeFields: []string{"_msg"}}},
		{"overlong", `{"` + longKey + `":true}`, Options{}},
		{"ignored", `{"` + longKey + `":true}`, Options{IgnoreFields: []string{"a*"}}},
		{"extras", `{"a":"saved","_msg":"kept"}`, Options{ExtraFields: map[string]string{"a": "", "b": "\xffabc", "": "empty"}}},
		{"bad_extra_name", `{"text":"abc"}`, Options{ExtraFields: map[string]string{"\xff": "value"}}},
		{"preserved", `{"a":{"b":true,"c":false},"_msg":"worker"}`, Options{PreserveJSONKeys: map[string]bool{"a": true}}},
		{"ignored_source", `{"message":"private","_msg":"other"}`, Options{MsgFields: []string{"message"}, IgnoreFields: []string{"_msg"}}},
		{"fragmented", `{"_msg":"` + longMsg + `","service":"handler"}`, Options{StreamFields: []string{"service"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rows []logdata.Row
			s := &Server{
				Now: func() time.Time { return time.Unix(1798200000, 0) },
				Write: func(_ context.Context, _ logdata.Tenant, r []logdata.Row) error {
					rows = append(rows, r...)
					return nil
				},
			}
			newBatch := func() *Batch { return s.NewBatch(t.Context(), "test", logdata.Tenant{}, tc.opts) }
			want := newBatch()
			decoded, err := logdata.FlattenJSON([]byte(tc.body), tc.opts.PreserveJSONKeys)
			if err != nil {
				t.Fatal(err)
			}
			err = want.Add(Record{Fields: decoded})
			// Exercise a transfer hint far smaller than the decoded line.
			request := httptest.NewRequest(http.MethodPost, "/insert/jsonline", strings.NewReader(tc.body))
			request.ContentLength = 10
			actual := newBatch()
			gotErr := jsonLines(actual, httptest.NewRecorder(), request)
			if (gotErr == nil) != (err == nil) || (err != nil && !strings.Contains(gotErr.Error(), err.Error())) {
				t.Fatalf("got %v, generic path got %v", gotErr, err)
			}
			if !slices.EqualFunc(want.pending, actual.pending, func(a, b logdata.Row) bool { return a.Time == b.Time && maps.Equal(a.Fields, b.Fields) }) || actual.bytes != want.bytes || len(rows) != 0 {
				t.Fatalf("generic and JSON normalization differ")
			}
		})
	}
}
