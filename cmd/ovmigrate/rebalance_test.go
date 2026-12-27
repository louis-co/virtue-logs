package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRebalanceFlags(t *testing.T) {
	base := []string{"-source", "http://127.0.0.1:1", "-destination", "http://127.0.0.1:2", "-start", "1ns", "-end", "2ns"}
	get := func(string) string { return "" }
	for _, extra := range [][]string{
		{"-tenants", "all"}, {"-quiesced"}, {"-plan", "anything"},
		{"-rebalance"}, {"-rebalance", "-tenants", "bad"},
		{"-rebalance", "-tenants", "1,2,"}, {"-rebalance", "-tenants", "1", "-tenants", "2"},
		{"-rebalance", "-tenants", "all", "-source-tenant", "0"},
		{"-rebalance", "-tenants", "all", "-destination-tenant", "0"},
		{"-rebalance", "-tenants", "all", "-reconcile"},
	} {
		if _, err := parse(append(base, extra...), get, nil); err == nil {
			t.Errorf("accepted %v", extra)
		}
	}
	c, err := parse(append(base, "-rebalance", "-tenants", "42:1, 7:3"), get, nil)
	if err != nil || !c.rebalance || c.all || c.Write || c.Resume || len(c.tenants) != 2 || c.tenants[1].String() != "7:3" {
		t.Fatal("invalid selection", err)
	}
	var help bytes.Buffer
	if code := execute(t.Context(), []string{"-help"}, get, &bytes.Buffer{}, &help); code != 0 || !strings.Contains(help.String(), "-rebalance") {
		t.Fatal("missing rebalance help")
	}
}

func TestRebalancePreviewOutput(t *testing.T) {
	var mutations atomic.Int64
	pool := func(source bool) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/api/cluster/probe":
				port := 2000
				if source {
					port = 1000
				}
				fmt.Fprintf(w, `{"ok":true,"nodes":[{"State":"reachable","Address":"http://127.0.0.1:%d"}]}`, port)
			case "/select/tenant_ids":
				if source {
					fmt.Fprint(w, `[{"account_id":7,"project_id":9}]`)
				} else {
					fmt.Fprint(w, "[]")
				}
			case "/select/logsql/query":
				w.Header().Set("AccountID", "7")
				w.Header().Set("ProjectID", "9")
				w.Header().Set("X-Open-VLogs-Query-Scope", "full")
				w.Header().Set("X-Open-VLogs-Durability", "sync")
				w.Header().Set("X-Open-VLogs-Tenant", "7:9")
				w.Header().Set("VL-Partial-Response", "false")
				switch {
				case r.FormValue("query") == "*" && source:
					fmt.Fprintln(w, `{"_time":"2026-06-01T12:00:00.123456789Z","_msg":"sensitive-synthetic-message","_stream":"{}","_stream_id":"opaque"}`)
				case r.FormValue("query") != "*":
					count := 0
					if source {
						count = 1
					}
					fmt.Fprintf(w, `{"ovmigrate_count":"%d"}`, count)
				}
			default:
				mutations.Add(1)
				w.WriteHeader(403)
			}
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	root := t.TempDir()
	args := []string{"-rebalance", "-tenants", "all", "-source", pool(true).URL, "-destination", pool(false).URL,
		"-start", "1780315200123456789ns", "-end", "1780315200123456790ns", "-state", filepath.Join(root, "state")}
	var out, diag bytes.Buffer
	get := func(string) string { return "" }
	if code := execute(t.Context(), args, get, &out, &diag); code != 0 || !strings.Contains(out.String(), "tenant=7:9") || !strings.Contains(out.String(), "missing=1") {
		t.Fatal(code, diag.String())
	}
	_, plan, found := strings.Cut(out.String(), "plan_sha256=")
	plan = strings.TrimSpace(plan)
	if !found || len(plan) != 64 || strings.Contains(out.String(), "sensitive-synthetic-message") {
		t.Fatal("invalid report")
	}
	out.Reset()
	if code := execute(t.Context(), append(args, "-json", "-plan", plan, "-verify"), get, &out, &diag); code != 2 {
		t.Fatal(code, diag.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var summary map[string]any
	if len(lines) != 2 || json.Unmarshal([]byte(lines[1]), &summary) != nil || summary["equal"] != false || summary["complete"] != true || summary["plan_sha256"] != plan || summary["mode"] != "rebalance-verify" {
		t.Fatal("invalid JSON report")
	}
	for _, extra := range [][]string{{"-write", "-plan", plan}, {"-write", "-quiesced"}, {"-write", "-plan", strings.Repeat("0", 64), "-quiesced"}} {
		out.Reset()
		if code := execute(t.Context(), append(args, extra...), get, &out, &diag); code != 1 {
			t.Error("unexpected write")
		}
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 || mutations.Load() != 0 {
		t.Error("unexpected mutation", err)
	}
}
