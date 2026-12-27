package ingest

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

type jsonReceiver struct {
	server  *Server
	mux     *http.ServeMux
	rows    []logdata.Row
	tenants []logdata.Tenant
}

func newJSONReceiver(s *Server) *jsonReceiver {
	h := &jsonReceiver{server: s, mux: http.NewServeMux()}
	if s.Write == nil {
		s.Write = func(_ context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
			h.rows = append(h.rows, rows...)
			h.tenants = append(h.tenants, tenant)
			return nil
		}
	}
	if s.Now == nil {
		s.Now = func() time.Time { return time.Unix(1798200000, 789) }
	}
	s.RegisterJSON(h.mux)
	return h
}

func jsonCompressed(t *testing.T, src []byte, encoding string) []byte {
	t.Helper()
	var out bytes.Buffer
	var writer io.WriteCloser
	switch encoding {
	case "":
		return src
	case "gzip":
		writer = gzip.NewWriter(&out)
	case "deflate":
		writer = zlib.NewWriter(&out)
	case "zstd":
		z, err := zstd.NewWriter(&out, zstd.WithEncoderConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		writer = z
	default:
		t.Fatalf("unknown test encoding %q", encoding)
	}
	if _, err := writer.Write(src); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func (h *jsonReceiver) request(t *testing.T, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	wire := jsonCompressed(t, []byte(body), headers["Content-Encoding"])
	r := httptest.NewRequest(method, path, bytes.NewReader(wire))
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	h.mux.ServeHTTP(w, r)
	return w
}

func jsonAssertFields(t *testing.T, row logdata.Row, want map[string]string) {
	t.Helper()
	for k, v := range want {
		if got := row.Fields[k]; got != v {
			t.Errorf("field %q = %q, want %q. Full row %v", k, got, v, row.Fields)
		}
	}
}

type jsonSenderCase struct {
	Name, Path, Response string
	Headers, Want        map[string]string
	Lines                []json.RawMessage
	Absent               []string
	Status               int
}

func jsonSenderCases(t *testing.T) []jsonSenderCase {
	t.Helper()
	var cases []jsonSenderCase
	file, err := os.ReadFile("testdata/json-senders.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(file, &cases); err != nil {
		t.Fatal(err)
	}

	for i := range cases {
		if cases[i].Status == 0 {
			cases[i].Status = http.StatusOK
		}
	}
	return cases
}

func (tc jsonSenderCase) body(t *testing.T) []byte {
	t.Helper()
	var body bytes.Buffer
	for _, line := range tc.Lines {
		if err := json.Compact(&body, line); err != nil {
			t.Fatal(err)
		}
		body.WriteByte('\n')
	}
	return body.Bytes()
}

// These are simulated sender payloads exercised over a real loopback socket,
// including chunked transfers, compression and exactly the configured headers.
func TestJSONSenderFixtures(t *testing.T) {
	cases := jsonSenderCases(t)
	type received struct {
		tenant logdata.Tenant
		rows   []logdata.Row
	}
	out := make(chan received, 1)
	s := &Server{Write: func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		select {
		case out <- received{tenant, rows}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	h := newJSONReceiver(s)
	ts := httptest.NewServer(h.mux)
	defer ts.Close()
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			wire := jsonCompressed(t, tc.body(t), tc.Headers["Content-Encoding"])
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+tc.Path, io.NopCloser(bytes.NewReader(wire)))
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range tc.Headers {
				req.Header.Set(k, v)
			}
			tenant := logdata.Tenant{Account: 42, Project: 35}
			tenant.SetHeaders(req.Header)
			res, err := ts.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			reply, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			if res.StatusCode != tc.Status || res.Header.Get("X-Open-VLogs-Ingested") != "1" || res.Header.Get("X-Open-VLogs-Skipped") != "0" {
				t.Fatalf("%s headers %v: %s", res.Status, res.Header, reply)
			}
			if strings.Contains(tc.Path, "/_bulk") {
				if res.Header.Get("X-Elastic-Product") != "Elasticsearch" || !bytes.Contains(reply, []byte(`"status":201`)) {
					t.Fatal(res.Header, string(reply))
				}
			} else if string(reply) != tc.Response {
				t.Fatalf("unexpected response %q", reply)
			}
			select {
			case packet := <-out:
				if packet.tenant != tenant || len(packet.rows) != 1 {
					t.Fatalf("received %+v", packet)
				}
				row := packet.rows[0]
				jsonAssertFields(t, row, tc.Want)
				if row.Fields["_stream_id"] != logdata.StreamID(tenant, tc.Want["_stream"]) {
					t.Error(row.Fields["_stream_id"])
				}
				for _, field := range tc.Absent {
					if _, ok := row.Fields[field]; ok {
						t.Errorf("unwanted field %q in %v", field, row.Fields)
					}
				}
			default:
				t.Fatal("success was sent before persistence")
			}
		})
	}
}

func TestJSONLineRecoveryAndLimits(t *testing.T) {
	for _, maxBytes := range []int{32, 32768, 65537} {
		t.Run(fmt.Sprint(maxBytes), func(t *testing.T) {
			h := newJSONReceiver(&Server{MaxLineBytes: maxBytes, MaxRequestBytes: 1})
			exact := `{"_msg":"` + strings.Repeat("x", maxBytes-12) + `"}` + "\n"
			if len(exact) != maxBytes {
				t.Fatal(len(exact))
			}
			body := exact + "\nbad\n" + strings.Repeat("z", 200000) + "\n" + `{"_msg":"二"}` + "\r\n" + `{"_msg":"tail"}`
			req := httptest.NewRequest("POST", "/insert/jsonline", iotest.OneByteReader(strings.NewReader(body)))
			w := httptest.NewRecorder()
			h.mux.ServeHTTP(w, req)
			if w.Code != 200 || len(h.rows) != 3 || h.rows[1].Fields["_msg"] != "二" || h.rows[2].Fields["_msg"] != "tail" || w.Header().Get("X-Open-VLogs-Skipped") != "2" {
				t.Fatal(w.Code, w.Header(), w.Body.String(), len(h.rows))
			}
			if m := h.server.Metrics()["jsonline"]; m.Ingested != 3 || m.Invalid != 2 {
				t.Fatal(m)
			}
		})
	}
}

func TestJSONLineValidationAndDebug(t *testing.T) {
	for _, bad := range []string{"not json\nnot json\n", `{"_time":"broken"}`, `[{"_msg":"array"}]`, `{"_msg":"A"}{"_msg":"B"}`, `{"_stream":"{host=\"x\"}","host":"y"}`, "{\"_msg\":\"\xff\"}"} {
		h := newJSONReceiver(&Server{})
		w := h.request(t, "POST", "/insert/jsonline", bad, nil)
		if w.Code != 400 || len(h.rows) != 0 {
			t.Fatalf("%q: %d, %s", bad, w.Code, w.Body.String())
		}
	}
	h := newJSONReceiver(&Server{})
	for _, body := range []string{"", "\n\r\n"} {
		w := h.request(t, "POST", "/insert/jsonline", body, nil)
		if w.Code != 200 || len(h.rows) != 0 {
			t.Fatal(w.Code, h.rows)
		}
	}
	w := h.request(t, "POST", "/insert/jsonline?debug=1", `{"_msg":"debugging"}`, nil)
	if w.Code != 200 || len(h.rows) != 0 || h.server.Metrics()["jsonline"].Debug != 1 {
		t.Fatal(w.Code, h.rows)
	}
	w = h.request(t, "POST", "/insert/jsonline?_msg_field=log.msg&preserve_json_keys=payload.data&extra_fields=zone=eu", `{"log":{"msg":"hi"},"payload":{"data":{"operation":"read"}},"zone":"us"}`, map[string]string{"VL-Msg-Field": "zone"})
	if w.Code != 200 || len(h.rows) != 1 {
		t.Fatal(w.Code, h.rows)
	}
	jsonAssertFields(t, h.rows[0], map[string]string{"_msg": "hi", "_time": "2026-12-25T12:00:00.000000789Z", "payload.data": `{"operation":"read"}`, "zone": "eu"})
}

type jsonReadGate struct {
	recorded *int
	tail     io.Reader
}

func (g jsonReadGate) Read(p []byte) (int, error) {
	if *g.recorded < 1024 {
		return 0, errors.New("handler consumed more than a full batch without a write")
	}
	return g.tail.Read(p)
}

func TestJSONStreamingCommitsBeforeEOF(t *testing.T) {
	for _, path := range []string{"/insert/jsonline", "/insert/elasticsearch/_bulk"} {
		t.Run(path, func(t *testing.T) {
			total := 0
			h := newJSONReceiver(&Server{MaxRequestBytes: 8, Write: func(_ context.Context, _ logdata.Tenant, rows []logdata.Row) error {
				if len(rows) > 1024 {
					t.Fatalf("unbounded batch of %d", len(rows))
				}
				total += len(rows)
				return nil
			}})
			line := `{"_msg":"stream"}` + "\n"
			if strings.HasSuffix(path, "_bulk") {
				line = `{"create":{}}` + "\n" + line
			}
			body := io.MultiReader(strings.NewReader(strings.Repeat(line, 1024)), jsonReadGate{&total, strings.NewReader(strings.Repeat(line, 1025))})
			r := httptest.NewRequest("POST", path, body)
			w := httptest.NewRecorder()
			h.mux.ServeHTTP(w, r)
			if w.Code != 200 || total != 2049 || w.Header().Get("X-Open-VLogs-Ingested") != "2049" {
				t.Fatal(total, w.Code, w.Header())
			}
			if strings.HasSuffix(path, "_bulk") {
				if !json.Valid(w.Body.Bytes()) || strings.Count(w.Body.String(), `"status":201`) != total {
					t.Fatal("bulk item count differs from stored count")
				}
			}
		})
	}
}

func TestJSONStorageFailureIsRetryable(t *testing.T) {
	for _, tc := range []struct{ path, body string }{
		{"/insert/jsonline", `{"_msg":"a"}`},
		{"/insert/elasticsearch/_bulk", `{"index":{}}
{"_msg":"b"}`},
		{"/api/v2/logs", `[{"message":"c"}]`},
		{"/services/collector/event", `{"event":"d"}`},
	} {
		t.Run(tc.path, func(t *testing.T) {
			h := newJSONReceiver(&Server{Write: func(context.Context, logdata.Tenant, []logdata.Row) error { return errors.New("private disk failure") }})
			w := h.request(t, "POST", tc.path, tc.body, nil)
			if w.Code != 503 || strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), "201") || strings.Contains(w.Body.String(), "Success") {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
}

func TestJSONCanonicalMessagePolicy(t *testing.T) {
	const data = `{"log":"\u001b[33mprintable\u001b[0m","kind":"event"}`
	for _, test := range []struct{ arg, want string }{
		{"decolorize_fields=_msg", "printable"},
		{"ignore_fields=_msg", "redacted"},
		{"ignore_fields=log", "redacted"},
		{"extra_fields=_msg=override", "override"},
		{"extra_fields=_msg=override&ignore_fields=_msg", "redacted"},
	} {
		t.Run(test.arg, func(t *testing.T) {
			h := newJSONReceiver(&Server{DefaultMsg: "redacted"})
			w := h.request(t, "POST", "/insert/jsonline?_msg_field=log&"+test.arg, data, nil)
			if w.Code != 200 || len(h.rows) != 1 {
				t.Fatal(w.Code, w.Body.String())
			}
			jsonAssertFields(t, h.rows[0], map[string]string{"_msg": test.want, "kind": "event"})
			if _, ok := h.rows[0].Fields["log"]; ok {
				t.Fatal("retained original message")
			}
		})
	}
}
