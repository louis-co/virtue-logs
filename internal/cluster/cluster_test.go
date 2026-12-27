package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

var tenant = logdata.Tenant{Account: 4, Project: 14}

func event(i int) logdata.Row {
	ts := time.Now().Add(-time.Second + time.Duration(i)).UnixNano()
	f := map[string]string{"_time": logdata.FormatTime(ts), "_msg": fmt.Sprintf("synthetic row %d — 日本語\n", i), "_stream": "{}", "_stream_id": logdata.StreamID(tenant, "{}")}
	return logdata.Row{Time: ts, Fields: f}
}
func TestFraming(t *testing.T) {
	var b bytes.Buffer
	rows := []logdata.Row{event(1), event(2), {Time: 9, Fields: map[string]string{}}}
	if err := writeRows(&b, rows); err != nil {
		t.Fatal(err)
	}
	data := b.Bytes()
	for i := range data {
		if _, _, err := readFrame(bytes.NewReader(data[:i])); err == nil {
			t.Fatalf("accepted truncation at %d", i)
		}
		data[i] ^= 1
		if _, _, err := readFrame(bytes.NewReader(data)); err == nil {
			t.Fatalf("checksum accepted mutation at %d", i)
		}
		data[i] ^= 1
	}
	kind, raw, err := readFrame(&b)
	if err != nil || kind != msgRows {
		t.Fatal(err)
	}
	got, err := decodeRows(raw)
	if err != nil || !reflect.DeepEqual(got, rows) {
		t.Fatal(got, err)
	}
	for i := range raw {
		if _, err := decodeRows(raw[:i]); err == nil {
			t.Fatalf("accepted short payload at %d", i)
		}
	}
	if validateInsert(tenant, got) == nil || validateInsert(logdata.Tenant{}, got[:1]) == nil {
		t.Fatal("accepted invalid insert")
	}
}
func FuzzRows(f *testing.F) {
	var data bytes.Buffer
	_ = writeRows(&data, []logdata.Row{event(0)})
	_, b, _ := readFrame(&data)
	f.Add(b)
	f.Add([]byte{0xff, 0x00, 1, 0, 0})
	f.Fuzz(func(t *testing.T, p []byte) {
		if len(p) > 1<<20 {
			t.Skip()
		}
		got, err := decodeRows(p)
		if err != nil {
			return
		}
		var out bytes.Buffer
		if err := writeRows(&out, got); err != nil {
			t.Fatal(err)
		}
		_, raw, err := readFrame(&out)
		if err != nil {
			t.Fatal(err)
		}
		next, err := decodeRows(raw)
		if err != nil || !reflect.DeepEqual(next, got) {
			t.Fatal("round trip failed")
		}
	})
}
func TestNodeSettings(t *testing.T) {
	for _, values := range [][]string{nil, {"", "a"}, {"http://u:p@host"}, {"http://foo?token=bad"}, {"file:///tmp/socket"}, {"a", "http://a:9428/"}, {"https://EXAMPLE.COM/", "https://example.com"}} {
		if _, err := New(Config{Nodes: values}); err == nil {
			t.Errorf("accepted invalid config %v", values)
		}
	}
	c, err := New(Config{Nodes: []string{"a", "b:8090", "https://example.org/rpc"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i, want := range []string{"http://a:9428", "http://b:8090", "https://example.org/rpc"} {
		if c.Nodes()[i].Address != want {
			t.Errorf("expected node %s", want)
		}
	}
}
func start(t *testing.T, s *Server) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	s.Register(mux)
	x := httptest.NewServer(mux)
	t.Cleanup(x.Close)
	return x
}
func connect(t *testing.T, servers ...*httptest.Server) *Client {
	t.Helper()
	cfg := Config{Timeout: time.Second, MaxConcurrent: 1}
	for _, s := range servers {
		cfg.Nodes = append(cfg.Nodes, s.URL)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c
}

type tenantReader struct {
	Reader
	ids []logdata.Tenant
}

func (r tenantReader) Tenants(context.Context, int64, int64) ([]logdata.Tenant, error) {
	return r.ids, nil
}

func TestTenantOrderFullUint32Range(t *testing.T) {
	want := []logdata.Tenant{{}, {Project: 1 << 31}, {Account: 1}, {Account: 1<<32 - 1}}
	a := start(t, &Server{Reader: tenantReader{ids: []logdata.Tenant{want[1], want[3]}}})
	b := start(t, &Server{Reader: tenantReader{ids: []logdata.Tenant{want[0], want[1], want[2]}}})
	got, err := connect(t, a, b).Tenants(t.Context(), 0, 0)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("merged tenants %v, want %v, error %v", got, want, err)
	}
}

func TestNoReplayAfterConnectionLoss(t *testing.T) {
	var attempts, replays atomic.Int64
	lost := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			t.Error(err)
			return
		}
		attempts.Add(1)
		// Drop a fully received insert without sending a single response byte.
		panic(http.ErrAbortHandler)
	}))
	t.Cleanup(lost.Close)
	spare := start(t, &Server{Write: func(context.Context, logdata.Tenant, []logdata.Row) error {
		replays.Add(1)
		return nil
	}})
	c := connect(t, lost, spare)
	if err := c.Write(t.Context(), tenant, []logdata.Row{event(0)}); err == nil || attempts.Load() != 1 || replays.Load() != 0 {
		t.Fatalf("attempts %d, replays %d, err %v", attempts.Load(), replays.Load(), err)
	}
}

func TestDoNotReplayAmbiguousWrites(t *testing.T) {
	var accepted, wrong atomic.Int64
	ackLost := start(t, &Server{Write: func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		accepted.Add(int64(len(rows)))
		return errors.New("flush failed after WAL sync")
	}})
	spare := start(t, &Server{Write: func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		wrong.Add(int64(len(rows)))
		return nil
	}})
	c := connect(t, ackLost, spare)
	if err := c.Write(t.Context(), tenant, []logdata.Row{event(0)}); err == nil {
		t.Error("reported successful write")
	}
	if accepted.Load() != 1 || wrong.Load() != 0 {
		t.Error("write was replayed")
	}
	full := start(t, &Server{ReadOnly: func() bool { return true }, Write: func(context.Context, logdata.Tenant, []logdata.Row) error {
		t.Error("went past read-only check")
		return nil
	}})
	c = connect(t, full, spare)
	if err := c.Write(t.Context(), tenant, []logdata.Row{event(2)}); err != nil {
		t.Fatal(err)
	}
	if wrong.Load() != 1 || c.Nodes()[0].Rerouted != 1 {
		t.Fatal("failed to retry confirmed rejection")
	}
}

func TestAuthenticatedTLSAndVersion(t *testing.T) {
	key := "Bearer " + rand.Text()
	mux := http.NewServeMux()
	(&Server{}).Register(mux)
	n := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != key {
			http.Error(w, "unauthorized", 401)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer n.Close()
	roots := x509.NewCertPool()
	roots.AddCert(n.Certificate())
	for _, auth := range []string{key, ""} {
		profile := Profile{TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
		if auth != "" {
			profile.Authorization = func() (string, error) { return auth, nil }
		}
		c, err := New(Config{Nodes: []string{n.URL}, Profiles: []Profile{profile}})
		if err != nil {
			t.Fatal(err)
		}
		err = c.Probe(t.Context())
		c.Close()
		if (err == nil) != (auth == key) {
			t.Fatalf("unexpected authentication outcome %v", err)
		}
		b, _ := json.Marshal(c.Nodes())
		if strings.Contains(string(b), key) {
			t.Fatal("exposed authorization")
		}
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", rpcRoot+"health", nil))
	if w.Code != http.StatusUpgradeRequired {
		t.Fatal(w.Code)
	}
	for _, m := range []string{"insert", "select/scan", "delete/run_task"} {
		w = httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("POST", rpcRoot+m, nil))
		if w.Code != http.StatusNotFound {
			t.Fatal("disabled method registered", m)
		}
	}
}

func TestRejectRedirectAndTruncation(t *testing.T) {
	var hits atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { hits.Add(1) }))
	defer target.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, 307) }))
	defer redirect.Close()
	c := connect(t, redirect)
	if c.Probe(t.Context()) == nil || hits.Load() != 0 {
		t.Fatal("followed redirect")
	}
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", mime)
		w.Header().Set(versionHeader, wireVersion)
		_ = writeRows(w, []logdata.Row{event(0)})
		// Deliberately omit the end marker.
	}))
	defer broken.Close()
	c = connect(t, broken)
	for _, partial := range []bool{true, false} {
		totals := 0
		err := c.Scan(t.Context(), tenant, store.ScanOptions{AllowPartial: partial}, func(rows []logdata.Row) error { totals += len(rows); return nil })
		if err == nil || totals != 1 {
			t.Errorf("truncated scan %d %v", totals, err)
		}
	}
}

func TestIndependentQueuesAndClose(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	n := start(t, &Server{Reader: db, Write: db.Write, MaxConcurrent: 1})
	c := connect(t, n)
	sub, err := c.Subscribe(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	if err = sub.History(t.Context(), store.ScanOptions{}, func([]logdata.Row) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err = c.Write(t.Context(), tenant, []logdata.Row{event(1)}); err != nil {
		t.Fatal(err)
	}
	select {
	case rows := <-sub.Updates():
		if len(rows) != 1 {
			t.Fatal("missing updates")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout")
	}
	if err = c.Scan(t.Context(), tenant, store.ScanOptions{}, func([]logdata.Row) error { return io.EOF }); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	sub.Close()
	if n := c.Nodes()[0].Active; n != 0 {
		t.Fatal(n)
	}
	if _, err = c.open(context.WithValue(t.Context(), hopKey{}, maxHops), c.nodes[0], "health", request{}, nil); err == nil {
		t.Fatal("unbounded recursion")
	}
}
