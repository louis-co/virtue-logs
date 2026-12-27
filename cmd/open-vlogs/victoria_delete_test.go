package main

import (
	"crypto/rand"
	"encoding/json"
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

func TestVictoriaDeleteRole(t *testing.T) {
	t.Setenv("OPEN_VLOGS_USER", "")
	t.Setenv("OPEN_VLOGS_PASSWORD", "")
	const flag = "-internaldelete.victoriaLogs"
	const enable = "-internaldelete.enable"
	for _, args := range [][]string{
		{flag}, {flag, enable}, {flag, "-auth.file=access.json"},
	} {
		if _, err := parseOptions(args...); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
	parse := func(args ...string) (*options, error) {
		return parseOptions(append(args, flag, enable, "-auth.file=access.json")...)
	}
	for _, arg := range []string{
		"-storageNode=127.0.0.1:9429", "-httpListenAddr.useProxyProtocol",
		"-readBridge.openVLogs=http://127.0.0.1:9428",
		"-readBridge.victoriaLogs=http://127.0.0.1:9428",
		"-insert.victoriaLogs=http://127.0.0.1:9428",
		"-httpListenAddr=:9428", "-httpListenAddr=127.0.0.1:9428,192.0.2.1:9429",
		"-httpListenAddr=[::]:9428", "-httpListenAddr=logs.test:9428",
	} {
		if _, err := parse(arg); err == nil {
			t.Errorf("accepted %s", arg)
		}
	}
	if _, err := parse("-httpListenAddr=127.0.0.1:9428,[::1]:9429", "-httpListenAddr.useProxyProtocol=false,true"); err == nil {
		t.Fatal("accepted PROXY protocol on the second listener")
	}
	for _, args := range [][]string{
		{"-select.disable", "-insert.disable"}, {"-httpListenAddr=unix:/tmp/test.sock"},
		{"-httpListenAddr=127.0.0.1:9428,[::1]:9429"}, {"-httpListenAddr=:9428", "-tls"},
	} {
		if o, err := parse(args...); err != nil || !o.config.VictoriaDelete || o.config.EnableDelete || o.config.VictoriaRead {
			t.Errorf("incorrect storage role for %v: %v", args, err)
		}
	}
	dir := t.TempDir()
	p := filepath.Join(dir, "reader.json")
	t.Setenv("OV_TEST_READER", rand.Text())
	if err := os.WriteFile(p, []byte(`[{"token_env":"OV_TEST_READER","read":true}]`), 0600); err != nil {
		t.Fatal(err)
	}
	data := filepath.Join(dir, "do-not-create")
	o, err := parseOptions(flag, enable, "-auth.file="+p, "-storageDataPath="+data, "-httpListenAddr=127.0.0.1:0")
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

func TestVictoriaDeleteCombinedReference(t *testing.T) {
	if os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY") == "" {
		t.Skip("set OPEN_VLOGS_TEST_REFERENCE_BINARY")
	}
	t.Setenv("OPEN_VLOGS_USER", "")
	t.Setenv("OPEN_VLOGS_PASSWORD", "")
	admin, reader := rand.Text(), rand.Text()
	t.Setenv("OV_TEST_READER", reader)
	t.Setenv("OV_TEST_ADMIN", admin)
	p := filepath.Join(t.TempDir(), "policy.json")
	if err := os.WriteFile(p, []byte(`[{"token_env":"OV_TEST_ADMIN","admin":true},{"token_env":"OV_TEST_READER","read":true,"tenant":{"account_id":258,"project_id":7}}]`), 0600); err != nil {
		t.Fatal(err)
	}
	o, err := parseOptions("-internaldelete.enable", "-internaldelete.victoriaLogs", "-auth.file="+p, "-select.disablePublic", "-insert.disablePublic")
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
	defer db.Close()
	o.config.DB = db
	a, err := app.New(o.config)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	edge := httptest.NewServer(a)
	defer edge.Close()
	start := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456789*time.Nanosecond).UnixNano()
	tenant := logdata.Tenant{Account: 258, Project: 7}
	neighbor := logdata.Tenant{Account: 258, Project: 8}
	const stream = `{host="worker"}`
	all := []string{"first", "second", "case", "exclusive"}
	for _, id := range []logdata.Tenant{tenant, neighbor} {
		var rows []logdata.Row
		for i, msg := range all {
			ns := start + []int64{0, 1, 1, 2}[i]
			value := "red"
			if msg == "case" {
				value = "Red"
			}
			rows = append(rows, logdata.Row{Time: ns, Fields: map[string]string{
				"_time": logdata.FormatTime(ns), "_msg": msg, "job_id": value, "host": "worker", "_stream": stream, "_stream_id": logdata.StreamID(id, stream),
			}})
		}
		if err := db.WriteStrict(t.Context(), id, rows); err != nil {
			t.Fatal(err)
		}
	}
	check := func(id logdata.Tenant, want []string) {
		t.Helper()
		var got []string
		err := db.Scan(t.Context(), id, store.ScanOptions{}, func(rows []logdata.Row) error {
			for _, r := range rows {
				got = append(got, r.Fields["_msg"])
			}
			return nil
		})
		want = slices.Clone(want)
		slices.Sort(got)
		slices.Sort(want)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("tenant %v: got %v, want %v, err %v", id, got, want, err)
		}
	}
	send := func(token string, want int) {
		t.Helper()
		front, c := testoracle.StartWithFlags(t, "-storageNode="+edge.Listener.Addr().String(), "-storageNode.bearerToken="+token, "-delete.enable", "-insert.disable", "-search.allowPartialResponse=false")
		filter := "_time:[" + logdata.FormatTime(start) + "," + logdata.FormatTime(start+2) + ") AND job_id:=red"
		form := url.Values{"filter": {filter}}
		r, err := http.NewRequestWithContext(t.Context(), "POST", front+"/delete/run_task", strings.NewReader(form.Encode()))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		tenant.SetHeaders(r.Header)
		resp, err := c.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(io.LimitReader(resp.Body, 65536))
		if err != nil || resp.StatusCode != want || strings.Contains(string(b), token) {
			t.Fatalf("front HTTP %d, want %d, response length %d", resp.StatusCode, want, len(b))
		}
		if want == 200 {
			var result struct {
				ID string `json:"task_id"`
			}
			if json.Unmarshal(b, &result) != nil || result.ID == "" {
				t.Fatal("missing task ID")
			}
		}
	}
	send(reader, 502)
	check(tenant, all)
	check(neighbor, all)
	send(admin, 200)
	check(tenant, all[2:])
	check(neighbor, all)
}
