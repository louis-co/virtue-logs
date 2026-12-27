package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/louis-co/open-vlogs/internal/migrate"
)

func TestInventoryFlags(t *testing.T) {
	get := func(string) string { return "" }
	base := []string{"-source", "http://127.0.0.1:1", "-destination", "http://127.0.0.1:2", "-start", "1ns", "-end", "2ns", "-verify", "-tenants=all"}
	c, err := parse(append(base, "-require-source-scope", "-window=1s", "-json"), get, io.Discard)
	if err != nil || !c.inventory || c.rebalance || !c.verify || !c.json || !c.RequireSourceScope || c.Write {
		t.Fatalf("inventory mode: %v", err)
	}
	for _, bad := range []string{"-write", "-write=false", "-source-tenant=0:0", "-destination-tenant=8:10", "-verify=false", "-tenants=all", "-resume", "-state=confidential", "-stage-limit=1", "-batch-rows=1", "-quiesced", "-plan=confidential", "-allow-deletion-markers", "-reconcile", "-rebalance=false", "-mirror-hold=1s", "-check-mirror=confidential", "-replay-queries=confidential", "-map-stream-id=confidential", "-version"} {
		if _, err := parse(append(base, bad), get, io.Discard); err == nil || strings.Contains(err.Error(), "confidential") {
			t.Errorf("unexpected validation for %q: %v", bad, err)
		}
	}
	for _, bad := range []string{"-tenants=1:1", "-tenants=0:0,2:1", "-tenants="} {
		if _, err := parse(append(base[:len(base)-1:len(base)-1], bad), get, io.Discard); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestInventoryCommand(t *testing.T) {
	const private = "private-inventory-test"
	var requests atomic.Int64
	serve := func(id int) string {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.Method != "POST" {
				t.Error("expected a POST")
			}
			w.Header().Set("Content-Type", "application/json")
			if r.URL.Path == "/select/tenant_ids" {
				if id < 0 {
					http.Error(w, private, 403)
					return
				}
				if id == 0 {
					fmt.Fprint(w, "[]")
					return
				}
				fmt.Fprintf(w, `[{"account_id":7,"project_id":%d}]`, id)
				return
			}
			if r.URL.Path != "/select/logsql/query" {
				t.Errorf("unexpected action %q", r.URL.Path)
				http.Error(w, "unavailable", 503)
				return
			}
			a, b := r.Header.Get("AccountID"), r.Header.Get("ProjectID")
			w.Header().Set("Content-Type", "application/stream+json")
			w.Header().Set("VL-Partial-Response", "false")
			w.Header().Set("X-Open-VLogs-Durability", "sync")
			w.Header().Set("X-Open-VLogs-Query-Scope", "full")
			w.Header().Set("X-Open-VLogs-Tenant", a+":"+b)
			w.Header().Set("AccountID", a)
			w.Header().Set("ProjectID", b)
			n := 0
			if id != 0 && b == fmt.Sprint(id) {
				n = 1
			}
			if r.FormValue("query") == "*" {
				if n > 0 {
					fmt.Fprintf(w, `{"_time":"2026-06-01T12:00:00.123456789Z","_msg":%q,"_stream":"{}","_stream_id":"opaque"}`, private)
				}
				return
			}
			fmt.Fprintf(w, `{"ovmigrate_count":"%d"}`, n)
		}))
		t.Cleanup(s.Close)
		return s.URL
	}
	get := func(key string) string {
		if strings.Contains(key, "WRITE_") {
			t.Error("unexpected request for write credentials")
		}
		return ""
	}
	for _, tc := range []struct{ src, dst, exit, missing, extra int }{
		{9, 9, 0, 0, 0}, {9, 0, 2, 1, 0}, {9, 10, 2, 1, 1}, {0, 0, 1, 0, 0}, {9, -1, 1, 0, 0},
	} {
		args := []string{"-verify", "-tenants=all", "-source", serve(tc.src), "-destination", serve(tc.dst), "-start", "1780315200123456789ns", "-end", "1780315200123456790ns"}
		for _, asJSON := range []bool{false, true} {
			var out, diag bytes.Buffer
			code := execute(t.Context(), append(args, fmt.Sprintf("-json=%t", asJSON)), get, &out, &diag)
			if code != tc.exit || strings.Contains(diag.String()+out.String(), private) {
				t.Fatalf("case %+v: exit=%d %s", tc, code, diag.String())
			}
			if !asJSON {
				if !strings.Contains(out.String(), fmt.Sprintf("inventory complete=%t equal=%t", code != 1, code == 0)) {
					t.Fatal(out.String())
				}
				continue
			}
			lines := strings.Split(strings.TrimSpace(out.String()), "\n")
			var s struct {
				Type, Mode      string
				Complete, Equal bool
				migrate.InventorySummary
			}
			if err := json.Unmarshal([]byte(lines[len(lines)-1]), &s); err != nil || s.Mode != "inventory" || s.Type != "summary" || s.Complete != (code != 1) || s.Equal != (code == 0) || s.MissingTenants != tc.missing || s.ExcessTenants != tc.extra || s.Acknowledged != 0 {
				t.Fatalf("case %+v report: %s", tc, out.String())
			}
		}
	}
	if requests.Load() == 0 {
		t.Fatal("no requests")
	}
}
