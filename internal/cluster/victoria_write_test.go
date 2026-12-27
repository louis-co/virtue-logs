package cluster

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func victoriaClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestVictoriaWriteConfig(t *testing.T) {
	const local = "http://127.0.0.1:9428"
	for _, cfg := range []Config{
		{VictoriaLogsInsert: []string{}},
		{VictoriaLogsInsert: []string{local}, Nodes: []string{local}},
		{VictoriaLogsInsert: []string{local, local + "/"}},
		{VictoriaLogsInsert: []string{"127.0.0.1:9428"}},
		{VictoriaLogsInsert: []string{"http://127.0.0.1:"}},
		{VictoriaLogsInsert: []string{"http://127.0.0.1:65536"}},
		{VictoriaLogsInsert: []string{local + "," + local}},
		{VictoriaLogsInsert: []string{local + "?version=v1"}},
		{VictoriaLogsInsert: []string{local + "#secret"}},
		{VictoriaLogsInsert: []string{"https://user@localhost"}},
		{VictoriaLogsInsert: []string{"https://localhost"}, Profiles: []Profile{{TLS: &tls.Config{InsecureSkipVerify: true}}}},
		{VictoriaLogsInsert: []string{"http://storage.invalid"}, Profiles: []Profile{{Authorization: func() (string, error) { return "", nil }}}},
		{VictoriaLogsInsert: []string{local}, Timeout: -time.Second},
	} {
		if c, err := New(cfg); err == nil {
			c.Close()
			t.Fatalf("accepted invalid configuration: %v", cfg.VictoriaLogsInsert)
		}
	}
}

func TestVictoriaWriteFailClosed(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("unexpected network request")
	}))
	defer s.Close()
	c := victoriaClient(t, Config{VictoriaLogsInsert: []string{s.URL, s.URL + "/second"}})
	ctx := t.Context()
	opts := store.ScanOptions{AllowPartial: true}
	if err := c.Scan(ctx, tenant, opts, nil); err == nil {
		t.Fatal("scan succeeded")
	}
	if _, err := c.ScanCounts(ctx, tenant, opts, search.CountRequest{}, nil, nil); err == nil {
		t.Fatal("count succeeded")
	}
	if _, err := c.Subscribe(ctx, tenant); err == nil {
		t.Fatal("subscription succeeded")
	}
	if _, err := c.Tenants(ctx, 0, 1); err == nil {
		t.Fatal("tenant discovery succeeded")
	}
	if _, err := c.Delete(ctx, tenant, "*", time.Now()); err == nil {
		t.Fatal("delete succeeded")
	}
	for _, change := range []func(map[string]string){
		func(f map[string]string) { f["_time"] = logdata.FormatTime(123) },
		func(f map[string]string) { f["_msg"] = "" },
		func(f map[string]string) { f["_msg"] = strings.Repeat("a", 2<<20) },
		func(f map[string]string) { f["x"] = "\xff" },
		func(f map[string]string) { f["_stream"] = "{malformed}" },
		func(f map[string]string) { f["_stream"] = `{host="absent"}` },
		func(f map[string]string) { f["_stream"], f["host"] = `{host="resource"}`, "shadow" },
		func(f map[string]string) { f["_stream"], f["_msg"] = `{_msg="text"}`, "text" },
	} {
		r := event(1)
		change(r.Fields)
		r.Fields["_stream_id"] = logdata.StreamID(tenant, r.Fields["_stream"])
		if err := c.Write(ctx, tenant, []logdata.Row{event(0), r}); err == nil {
			t.Error("accepted unrepresentable row")
		}
	}
	if err := c.Write(ctx, logdata.Tenant{}, []logdata.Row{event(0)}); err == nil {
		t.Fatal("accepted cross-tenant row")
	}
	for _, n := range c.Nodes() {
		if n.Requests != 0 {
			t.Fatal(n)
		}
	}
}

func TestVictoriaWriteStrictReply(t *testing.T) {
	spare := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("redirected or replayed an ambiguous result")
	}))
	defer spare.Close()
	for name, reply := range map[string]func(http.ResponseWriter){
		"abort":     func(w http.ResponseWriter) { panic(http.ErrAbortHandler) },
		"forbidden": func(w http.ResponseWriter) { w.WriteHeader(403) },
		"redirect":  func(w http.ResponseWriter) { w.Header().Set("Location", spare.URL); w.WriteHeader(307) },
		"accepted":  func(w http.ResponseWriter) { w.WriteHeader(202) },
		"noContent": func(w http.ResponseWriter) { w.WriteHeader(204) },
		"refused": func(w http.ResponseWriter) {
			w.Header().Set(versionHeader, wireVersion)
			w.Header().Set("X-Open-VLogs-Retryable", "1")
			w.WriteHeader(503)
		},
		"busy":        func(w http.ResponseWriter) { w.WriteHeader(429) },
		"body":        func(w http.ResponseWriter) { _, _ = io.WriteString(w, "unexpected") },
		"contentType": func(w http.ResponseWriter) { w.Header().Set("Content-Type", "text/html") },
		"errorHeader": func(w http.ResponseWriter) { w.Header().Set("X-Open-VLogs-Error", "failed") },
		"partial":     func(w http.ResponseWriter) { w.Header().Set("VL-Partial-Response", "true") },
		"trailer": func(w http.ResponseWriter) {
			w.Header().Set("Trailer", "X-Open-VLogs-Error")
			w.WriteHeader(200)
			w.Header().Set("X-Open-VLogs-Error", "failed")
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				reply(w)
			}))
			defer s.Close()
			c := victoriaClient(t, Config{VictoriaLogsInsert: []string{s.URL, spare.URL}})
			if err := c.Write(t.Context(), tenant, []logdata.Row{event(1)}); err == nil {
				t.Fatal("unexpected insert success")
			}
			if n := c.Nodes()[0]; n.Requests != 1 || n.Failures != 1 || n.Inserted != 0 || n.ActiveInserts != 0 {
				t.Fatal(n)
			}
			one := victoriaClient(t, Config{VictoriaLogsInsert: []string{s.URL}})
			if err := one.Flush(t.Context()); err == nil {
				t.Fatal("unexpected flush success")
			}
		})
	}
}

func TestVictoriaWriteTLSAndRetry(t *testing.T) {
	var key atomic.Value
	key.Store("Bearer " + rand.Text())
	var calls atomic.Int32
	node := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != key.Load().(string) || !strings.HasPrefix(r.RequestURI, "/prefix/internal/rpc/") {
			t.Error("incorrect storage identity or prefix")
			w.WriteHeader(401)
		}
	}))
	defer node.Close()
	roots := x509.NewCertPool()
	roots.AddCert(node.Certificate())
	p := Profile{TLS: &tls.Config{RootCAs: roots}, Authorization: func() (string, error) { return key.Load().(string), nil }}
	offline := httptest.NewServer(http.NotFoundHandler())
	offline.Close()
	c := victoriaClient(t, Config{VictoriaLogsInsert: []string{offline.URL, node.URL + "/prefix"}, Profiles: []Profile{{}, p}})
	if err := c.Write(t.Context(), tenant, []logdata.Row{event(0)}); err != nil {
		t.Fatal(err)
	}
	if n := c.Nodes(); n[0].Rerouted != 1 || n[1].Inserted != 1 {
		t.Fatal(n)
	}
	key.Store("Bearer " + rand.Text())
	if err := c.Flush(t.Context()); err == nil || calls.Load() != 2 {
		t.Fatal("flush must contact every node and fail if any is offline", err)
	}
	key.Store("")
	if err := c.Write(t.Context(), tenant, []logdata.Row{event(1)}); err == nil || calls.Load() != 2 {
		t.Fatal("sent with missing credentials", err)
	}
}

func TestVictoriaWriteTimeout(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	}))
	defer s.Close()
	c := victoriaClient(t, Config{VictoriaLogsInsert: []string{s.URL}, Timeout: 100 * time.Millisecond, InsertConcurrency: 1})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := c.Write(ctx, tenant, []logdata.Row{event(1)}); !errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		t.Fatal(err)
	}
	if n := c.Nodes()[0]; n.Active != 0 || n.ActiveInserts != 0 || n.InsertLimit != 1 || n.Inserted != 0 {
		t.Fatal(n)
	}
}

func TestVictoriaWriteReferenceRejection(t *testing.T) {
	for _, flag := range []string{"-insert.disable", "-internalinsert.disable", "-internalinsert.maxRequestSize=8"} {
		t.Run(flag, func(t *testing.T) {
			base, client := testoracle.StartWithFlags(t, flag)
			c := victoriaClient(t, Config{VictoriaLogsInsert: []string{base}})
			if flag == "-insert.disable" {
				res, err := client.Post(base+"/insert/jsonline", "application/stream+json", strings.NewReader(`{"_msg":"disabled"}`))
				if err != nil {
					t.Fatal(err)
				}
				res.Body.Close()
				if res.StatusCode != 400 {
					t.Fatal(res.Status)
				}
			}
			if flag != "-internalinsert.maxRequestSize=8" && c.Probe(t.Context()) == nil {
				t.Fatal("probe missed disabled inserts")
			}
			if err := c.Write(t.Context(), tenant, []logdata.Row{event(0)}); err == nil || !strings.Contains(err.Error(), "HTTP 400") {
				t.Fatal("expected private insert refusal", err)
			}
			if err := c.Flush(t.Context()); err != nil {
				t.Fatal(err)
			}
			req, err := http.NewRequestWithContext(t.Context(), "GET", base+"/select/logsql/query?query=*", nil)
			if err != nil {
				t.Fatal(err)
			}
			tenant.SetHeaders(req.Header)
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if b, err := io.ReadAll(res.Body); err != nil || res.StatusCode != 200 || len(b) != 0 {
				t.Fatalf("unexpected rows or query failure %d %q %v", res.StatusCode, b, err)
			}
		})
	}
}

// Use enough retention to distinguish the epoch from a missing timestamp.
// The remote may otherwise acknowledge an expired row and discard it.
func TestVictoriaWriteReferenceEpoch(t *testing.T) {
	base, client := testoracle.StartWithFlags(t, "-retentionPeriod=100y")
	c := victoriaClient(t, Config{VictoriaLogsInsert: []string{base}})
	if err := c.Probe(t.Context()); err != nil {
		t.Fatal(err)
	}
	var rows []logdata.Row
	for _, ns := range []int64{-1, 0, 0, 1} {
		rows = append(rows, logdata.Row{Time: ns, Fields: map[string]string{
			"_time": logdata.FormatTime(ns), "_msg": "epoch", "_stream": "{}", "_stream_id": logdata.StreamID(tenant, "{}"),
		}})
	}
	if err := c.Write(t.Context(), tenant, rows); err != nil {
		t.Fatal(err)
	}
	if err := c.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(t.Context(), "GET", base+"/select/logsql/query?query=*+%7C+sort+by+(_time)", nil)
	if err != nil {
		t.Fatal(err)
	}
	tenant.SetHeaders(req.Header)
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal(res.Status)
	}
	d := json.NewDecoder(res.Body)
	for _, row := range rows {
		var got map[string]string
		if err := d.Decode(&got); err != nil || got["_time"] != row.Fields["_time"] || got["_msg"] != "epoch" {
			t.Fatalf("wanted timestamp %d, got %v (%v)", row.Time, got, err)
		}
	}
	if err := d.Decode(new(any)); err != io.EOF {
		t.Fatal("unexpected extra event or incomplete response", err)
	}
}
