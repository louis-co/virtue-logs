package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

const readFlag = "-internalselect.victoriaLogs"

func TestVictoriaReadRole(t *testing.T) {
	t.Setenv("OPEN_VLOGS_USER", "")
	t.Setenv("OPEN_VLOGS_PASSWORD", "")
	if _, err := parseOptions(readFlag); err == nil {
		t.Fatal("accepted an open private reader")
	}
	for _, args := range [][]string{
		{"-select.disable"}, {"-internalselect.disable"},
		{"-storageNode=127.0.0.1:9429"},
		{"-readBridge.openVLogs=http://127.0.0.1:9428"},
		{"-readBridge.victoriaLogs=http://127.0.0.1:9428"},
		{"-insert.victoriaLogs=http://127.0.0.1:9428", "-select.disable"},
		{"-httpListenAddr=:9428"}, {"-httpListenAddr=127.0.0.1:9428,192.0.2.1:9429"},
		{"-httpListenAddr=[::]:9428"}, {"-httpListenAddr=logs.test:9428"},
	} {
		if _, err := parseOptions(append(args, readFlag, "-auth.file=access.json")...); err == nil {
			t.Errorf("accepted %v", args)
		}
	}
	for _, args := range [][]string{
		{"-select.disablePublic", "-insert.disable"},
		{"-httpListenAddr=unix:/tmp/test.sock"},
		{"-httpListenAddr=127.0.0.1:9428,[::1]:9429"},
		{"-httpListenAddr=:9428", "-tls"},
	} {
		if _, err := parseOptions(append(args, readFlag, "-auth.file=access.json")...); err != nil {
			t.Errorf("rejected %v: %v", args, err)
		}
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "reader.json")
	t.Setenv("OV_TEST_LIMITED", rand.Text())
	if err := os.WriteFile(path, []byte(`[{"token_env":"OV_TEST_LIMITED","read":true}]`), 0600); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "do-not-create")
	o, err := parseOptions(readFlag, "-auth.file="+path, "-storageDataPath="+data, "-httpListenAddr=127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := o.run(t.Context()); err == nil || !strings.Contains(err.Error(), "administrator") {
		t.Fatal("reader-only policy", err)
	}
	if _, err := os.Stat(data); !os.IsNotExist(err) {
		t.Fatal("opened storage before role validation", err)
	}
}

// Exercise a released combined insert/select frontend through the full server
// router, including credentials and visibility, rather than only the wire mux.
func TestVictoriaReadCombinedReference(t *testing.T) {
	if os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY") == "" {
		t.Skip("set OPEN_VLOGS_TEST_REFERENCE_BINARY")
	}
	t.Setenv("OPEN_VLOGS_USER", "")
	t.Setenv("OPEN_VLOGS_PASSWORD", "")
	admin, reader := rand.Text(), rand.Text()
	t.Setenv("OV_TEST_READER", reader)
	t.Setenv("OV_TEST_ADMIN", admin)
	p := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(p, []byte(`[{"token_env":"OV_TEST_ADMIN","admin":true},{"token_env":"OV_TEST_READER","read":true,"tenant":{"account_id":7,"project_id":4}}]`), 0600); err != nil {
		t.Fatal(err)
	}
	o, err := parseOptions(readFlag, "-auth.file="+p, "-select.disablePublic", "-insert.disablePublic")
	if err != nil {
		t.Fatal(err)
	}
	if err = o.access.Load(p); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	o.config.DB = db
	a, err := app.New(o.config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	edge := httptest.NewServer(a)
	t.Cleanup(edge.Close)
	start := func(token string) (string, *http.Client) {
		return testoracle.StartWithFlags(t, "-storageNode="+strings.TrimPrefix(edge.URL, "http://"), "-storageNode.bearerToken="+token, "-search.allowPartialResponse=false")
	}
	front, c := start(admin)
	c.Timeout = 20 * time.Second
	post := func(base, path string, tenant logdata.Tenant, body string, ok bool) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		tenant.SetHeaders(req.Header)
		if strings.HasPrefix(path, "/select/") {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		res, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(io.LimitReader(res.Body, 65536))
		if err != nil {
			t.Fatal(err)
		}
		if ok && (res.StatusCode != 200 || strings.HasPrefix(path, "/select/") && res.Header.Get("VL-Partial-Response") != "false") {
			t.Fatalf("%s failed: HTTP %d, response bytes=%d", path, res.StatusCode, len(b))
		}
		if !ok && (res.StatusCode < 400 || bytes.Contains(b, []byte("private-event"))) {
			t.Fatalf("unsafe failure %s HTTP %d", path, res.StatusCode)
		}
		return b
	}
	ts := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456789*time.Nanosecond)
	form := url.Values{"start": {ts.Format(time.RFC3339Nano)}, "end": {ts.Add(time.Second).Format(time.RFC3339Nano)}, "query": {"* | fields _time, _msg, host"}, "allow_partial_response": {"0"}}
	ids := []logdata.Tenant{{Account: 7, Project: 4}, {Account: 7, Project: 5}}
	for i, id := range ids {
		line := fmt.Sprintf("{\"_msg\":\"private-event-%d\",\"host\":\"web\",\"_time\":%q}\n", i, ts.Format(time.RFC3339Nano))
		post(front, "/insert/jsonline?_stream_fields=host", id, line+line, true)
	}
	post(front, "/internal/force_flush", logdata.Tenant{}, "", true)
	const query = "/select/logsql/query"
	verify := func(base string) {
		for i, id := range ids {
			b := post(base, query, id, form.Encode(), true)
			d := json.NewDecoder(bytes.NewReader(b))
			for range 2 {
				var row map[string]string
				if err := d.Decode(&row); err != nil || row["_msg"] != fmt.Sprintf("private-event-%d", i) || row["host"] != "web" || row["_time"] != ts.Format(time.RFC3339Nano) {
					t.Fatalf("unexpected response for %v: %q (%v)", id, b, err)
				}
			}
			if err := d.Decode(&struct{}{}); err != io.EOF {
				t.Fatal("extra occurrence", err)
			}
		}
		if len(bytes.TrimSpace(post(base, query, logdata.Tenant{}, form.Encode(), true))) != 0 {
			t.Fatal("cross-tenant data")
		}
	}
	checkDiscovery := func(base string, allowed bool) {
		t.Helper()
		window := url.Values{"start": {form.Get("start")}, "end": {form.Get("end")}}
		res, err := c.PostForm(base+"/select/tenant_ids", window)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(res.Body, 65536))
		if err != nil {
			t.Fatal(err)
		}
		if !allowed {
			if res.StatusCode < 400 || bytes.Contains(raw, []byte("account_id")) {
				t.Fatal("tenant list exposed without a current admin credential")
			}
			return
		}
		var got []logdata.Tenant
		if res.StatusCode != 200 || json.Unmarshal(raw, &got) != nil || !slices.Equal(got, ids) {
			t.Fatalf("tenant discovery HTTP %d, IDs %v", res.StatusCode, got)
		}
	}
	verify(front)
	checkDiscovery(front, true)
	denied, _ := start(reader)
	checkDiscovery(denied, false)
	post(denied, query, ids[0], form.Encode(), false)
	replacement := rand.Text()
	t.Setenv("OV_TEST_ADMIN", replacement)
	if err := o.access.Reload(); err != nil {
		t.Fatal(err)
	}
	post(front, query, ids[0], form.Encode(), false)
	checkDiscovery(front, false)
	next, _ := start(replacement)
	verify(next)
	checkDiscovery(next, true)
}
