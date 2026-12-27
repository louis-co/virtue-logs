package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestOptions(t *testing.T) {
	get := func(name string) string {
		if name == "OVMIGRATE_TIMEOUT" {
			return "40s"
		}
		return "http://127.0.0.1:1"
	}
	input := []string{"-source-tenant", "7:9", "-start", "2026-06-01T14:00:00.123456789+02:00", "-end", "1780315200123456790ns", "-window", "1ns"}
	opts, err := parse(input, get, nil)
	if err != nil || opts.Timeout != 40*time.Second || opts.Window != time.Nanosecond || opts.End.Sub(opts.Start) != time.Nanosecond || opts.SourceTenant.String() != "7:9" || opts.DestinationTenant != opts.SourceTenant || opts.Write || opts.Resume {
		t.Fatal("invalid defaults", err)
	}
	for _, bad := range [][]string{
		{"-source-tenant", ":7"}, {"-destination-tenant", "7:"}, {"-verify", "-write"}, {"-verify", "-resume"}, {"-window", "bad"}, {"unknown"}, {"-unknown"},
		{"-start", "2026-06-01T12:00:00.0000000001Z"}, {"-end", "bad"}, {"-start", "yesterday"},
	} {
		var out, diagnostic bytes.Buffer
		code := execute(t.Context(), append(input, bad...), get, &out, &diagnostic)
		if code != 1 || out.Len() != 0 || diagnostic.Len() == 0 {
			t.Errorf("invalid input accepted: %v", bad)
		}
	}
	var out, diagnostic bytes.Buffer
	if code := execute(t.Context(), []string{"-help"}, get, &out, &diagnostic); code != 0 || !strings.Contains(diagnostic.String(), "Default mode is read-only") {
		t.Error("missing help")
	}
}

func TestCommandReadOnly(t *testing.T) {
	backend := func(hasRows bool) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != "POST" || r.URL.Path != "/select/logsql/query" {
				t.Error("unexpected write or endpoint")
			}
			if err := r.ParseForm(); err != nil {
				t.Error(err)
			}
			w.Header().Set("AccountID", r.Header.Get("AccountID"))
			w.Header().Set("ProjectID", r.Header.Get("ProjectID"))
			w.Header().Set("Content-Type", "application/stream+json")
			w.Header().Set("VL-Partial-Response", "false")
			w.Header().Set("X-Open-VLogs-Query-Scope", "full")
			w.Header().Set("X-Open-VLogs-Durability", "sync")
			w.Header().Set("X-Open-VLogs-Tenant", "0:0")
			if r.Form.Get("query") == "*" {
				if hasRows {
					fmt.Fprintln(w, `{"_time":"2026-06-01T12:00:00.123456789Z","_msg":"test","_stream":"{}","_stream_id":"opaque"}`)
				}
				return
			}
			if hasRows {
				fmt.Fprintln(w, `{"ovmigrate_count":"1"}`)
			} else {
				fmt.Fprintln(w, `{"ovmigrate_count":"0"}`)
			}
		}))
		t.Cleanup(s.Close)
		return s
	}
	src, dst := backend(true), backend(false)
	args := []string{"-source", src.URL, "-destination", dst.URL, "-start", "1780315200123456789ns", "-end", "1780315200123456790ns"}
	get := func(string) string { return "" }
	var out, diag bytes.Buffer
	if code := execute(t.Context(), args, get, &out, &diag); code != 0 || !strings.Contains(out.String(), "missing=1") {
		t.Fatal(code, out.String(), diag.String())
	}
	out.Reset()
	if code := execute(t.Context(), append(args, "-json", "-verify"), get, &out, &diag); code != 2 {
		t.Fatal(code, diag.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	var summary map[string]any
	if len(lines) != 2 || json.Unmarshal([]byte(lines[1]), &summary) != nil || summary["equal"] != false || summary["complete"] != true || summary["mode"] != "verify" || summary["missing"] != float64(1) || summary["source_scope"] != "full" || summary["destination_scope"] != "full" {
		t.Fatal("invalid summary", out.String())
	}
	out.Reset()
	if code := execute(t.Context(), append(args, "-verify", "-destination", src.URL), get, &out, &diag); code != 0 || !strings.Contains(out.String(), "equal") {
		t.Error("failed equality comparison")
	}
	out.Reset()
	if code := execute(t.Context(), append(args, "-write", "-destination", src.URL), get, &out, &diag); code != 1 || !strings.Contains(out.String(), "incomplete") {
		t.Error("failed to reject self-copy")
	}
}
