package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const (
	mapSourceID = "0000000800000002aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	mapDestID   = "0000000800000002bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	mapStart    = "2026-06-01T12:00:00Z"
	mapEnd      = "2026-06-01T13:00:00Z"
	mapEmpty    = `{"n":"0","nl":"0","ni":"0","ids":"0","streams":"0"}` + "\n"
)

func streamArgs(src, dst, sourceTenant string, ids ...string) []string {
	args := []string{"-source", src, "-destination", dst, "-source-tenant", sourceTenant, "-start", mapStart, "-end", mapEnd, "-json"}
	for _, id := range ids {
		args = append(args, "-map-stream-id", id)
	}
	return args
}

func TestStreamMapValidation(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("network access before validation") }))
	defer s.Close()
	args := streamArgs(s.URL, "http://127.0.0.1:1", "8:2", mapSourceID)
	check := func(input []string, env map[string]string) {
		t.Helper()
		var out, diag bytes.Buffer
		code := execute(t.Context(), input, func(k string) string { return env[k] }, &out, &diag)
		if code != 1 || diag.Len() == 0 || strings.Contains(out.String()+diag.String(), "secret-fixture") || strings.Contains(out.String()+diag.String(), mapSourceID) {
			t.Error("accepted invalid input or leaked data")
		}
	}
	for _, extra := range [][]string{
		{"-write=false"}, {"-verify"}, {"-resume"}, {"-state=secret-fixture"}, {"-rebalance"}, {"-reconcile"}, {"-check-mirror=secret-fixture"}, {"-replay-queries=secret-fixture"}, {"-version"}, {"-window=1m"},
		{"-destination-tenant="}, {"-destination-tenant=8"}, {"-destination-tenant=08:10"}, {"-destination-tenant=8:010"}, {"-destination-tenant=8:4294967296"}, {"-destination-tenant=secret-fixture"},
		{"-source-tenant=7:9", "-destination-tenant=8:2"}, // selected ID belongs to destination only
		{"-source-tenant=8"}, {"-source-tenant=08:2"}, {"-source-tenant=8:3"}, {"-source-tenant=4294967296:2"},
		{"-start=0ns"}, {"-start=2026-04-01T00:00:00Z"}, {"-end=" + mapStart}, {"-end=9999-01-01T00:00:00Z"}, {"-end=" + time.Now().UTC().Add(time.Hour).Format(time.RFC3339)},
		{"-timeout=0"}, {"-timeout=6m"}, {"-map-stream-id="}, {"-map-stream-id=*"}, {"-map-stream-id=" + strings.ToUpper(mapSourceID)}, {"-map-stream-id=" + mapSourceID[:47] + "g"},
		{"-source=http://secret-fixture@127.0.0.1"}, {"-destination=" + s.URL + "/"}, {"-destination=" + s.URL + "/secret-fixture"}, {"-destination=" + s.URL + "?secret-fixture"}, {"-destination="},
	} {
		check(append(args, extra...), nil)
	}
	withoutSource := append(append([]string{}, args[:4]...), args[6:]...)
	withoutSource[len(withoutSource)-1] = strings.Repeat("0", 48)
	check(withoutSource, nil)
	check(append(withoutSource, "-destination-tenant=8:10"), nil)
	for _, dest := range []string{"8:2", "0:0", "4294967295:4294967295"} {
		c, err := parse(append(args, "-destination-tenant="+dest), func(string) string { return "" }, io.Discard)
		if err != nil || c.DestinationTenant.String() != dest || c.SourceTenant.String() != "8:2" {
			t.Errorf("invalid tenant selection for destination %s", dest)
		}
	}
	check(args, map[string]string{"OVMIGRATE_DESTINATION_USERNAME": "secret-fixture"})
	check(args, map[string]string{"OVMIGRATE_DESTINATION_CA_FILE": t.TempDir() + "/secret-fixture"})
	check(args, map[string]string{"OVMIGRATE_SOURCE_USERNAME": "secret-fixture", "OVMIGRATE_SOURCE_BEARER_TOKEN": "secret-fixture"})
	for i := range 100 {
		args = append(args, fmt.Sprintf("-map-stream-id=0000000800000002%032x", i))
	}
	check(args, nil)
}

func mapFixture(id string) string {
	return fmt.Sprintf(`{"n":"2","nl":"2","ni":"2","ids":"1","streams":"1","id":%q,"labels":"{app=\"private\"}","first":%q,"last":%q}`+"\n", id, mapStart, mapStart)
}

func streamHeaders(h http.Header, account, project string, scoped bool) {
	h.Set("AccountID", account)
	h.Set("ProjectID", project)
	h.Set("VL-Partial-Response", "false")
	h.Set("Content-Type", "application/stream+json")
	if scoped {
		h.Set("X-Open-VLogs-Query-Scope", "full")
		h.Set("X-Open-VLogs-Tenant", account+":"+project)
	}
}

func TestStreamMapLookups(t *testing.T) {
	for _, tc := range []struct {
		fault, status string
		code, calls   int
	}{
		{"ok", "mapped", 0, 4}, {"missing_source", "source_not_found", 2, 1}, {"missing_destination", "destination_not_found", 2, 3},
		{"source_collision", "ambiguous", 2, 1}, {"source_many", "ambiguous", 2, 2}, {"destination_many", "ambiguous", 2, 3}, {"destination_collision", "ambiguous", 2, 4},
		{"wrong_id", "", 1, 1}, {"wrong_tenant", "", 1, 3}, {"superset", "", 1, 3}, {"moved", "", 1, 4}, {"late_failure", "", 1, 5}, {"denied", "", 1, 1}, {"no_scope", "", 1, 3}, {"scope_change", "", 1, 2},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			var calls atomic.Int32
			server := func(dst bool) *httptest.Server {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					n := calls.Add(1)
					q := r.FormValue("query")
					if r.Method != "POST" || r.RequestURI != "/select/logsql/query" || r.Header.Get("AccountID") != "8" || r.Header.Get("ProjectID") != "2" || r.FormValue("start") != mapStart || r.FormValue("end") != mapEnd || r.FormValue("timeout") != "3s" || r.FormValue("allow_partial_response") != "0" || len(r.Form) != 5 || !strings.HasSuffix(q, streamStats) {
						t.Error("unexpected request")
					}
					if dst {
						if r.Header.Get("Authorization") != "Bearer private-destination" || (n != 3 && n != 4) {
							t.Error("wrong destination request")
						}
					} else if u, p, ok := r.BasicAuth(); !ok || u != "fixture" || p != "private-source" || n == 3 || n == 4 {
						t.Error("wrong source request")
					}
					if (n == 1 && q != "_stream_id:"+mapSourceID+streamStats) || (n == 4 && q != "_stream_id:"+mapDestID+streamStats) || ((n == 2 || n == 3) && !strings.Contains(q, `filter ovlabels:="{app=\"private\"}"`)) {
						t.Error("expected exact lookup")
					}
					streamHeaders(w.Header(), "8", "2", dst)
					body := mapFixture(mapSourceID)
					if dst {
						body = mapFixture(mapDestID)
					}
					switch {
					case tc.fault == "denied":
						http.Error(w, "private upstream response", 403)
						return
					case tc.fault == "missing_source" && n == 1, tc.fault == "missing_destination" && n == 3, tc.fault == "moved" && n == 4:
						body = mapEmpty
					case tc.fault == "source_collision" && n == 1, tc.fault == "destination_collision" && n == 4:
						body = strings.Replace(body, `"streams":"1"`, `"streams":"2"`, 1)
					case tc.fault == "source_many" && n == 2, tc.fault == "destination_many" && n == 3:
						body = strings.Replace(body, `"ids":"1"`, `"ids":"2"`, 1)
					case tc.fault == "wrong_id" && n == 1:
						body = mapFixture(mapDestID)
					case tc.fault == "wrong_tenant" && n == 3:
						body = strings.Replace(body, "00000008", "00000009", 1)
					case tc.fault == "superset" && n == 3:
						body = strings.Replace(body, `{app=`, `{zone=\"east\",app=`, 1)
					case tc.fault == "late_failure" && n == 5:
						body = ""
					case tc.fault == "no_scope" && n == 3:
						w.Header().Del("X-Open-VLogs-Query-Scope")
					case tc.fault == "scope_change" && n == 2:
						streamHeaders(w.Header(), "8", "2", true)
					}
					io.WriteString(w, body)
				}))
				t.Cleanup(s.Close)
				return s
			}
			src, dst := server(false), server(true)
			get := func(k string) string {
				if strings.Contains(k, "WRITE_") {
					t.Error("write credential accessed")
				}
				return map[string]string{"OVMIGRATE_SOURCE_URL": src.URL, "OVMIGRATE_DESTINATION_URL": dst.URL, "OVMIGRATE_SOURCE_USERNAME": "fixture", "OVMIGRATE_SOURCE_PASSWORD": "private-source", "OVMIGRATE_DESTINATION_BEARER_TOKEN": "private-destination", "OVMIGRATE_TIMEOUT": "3s"}[k]
			}
			requested := 1
			args := streamArgs("", "", "8:2", strings.ToUpper(mapSourceID))
			if tc.fault == "late_failure" {
				requested++
				args = append(args, "-map-stream-id="+mapDestID)
			}
			var out, diag bytes.Buffer
			code := execute(t.Context(), args, get, &out, &diag)
			if code != tc.code || int(calls.Load()) != tc.calls || strings.Contains(out.String()+diag.String(), "private") || strings.Contains(diag.String(), mapSourceID) || (code == 1) != (diag.Len() > 0) {
				t.Fatalf("exit=%d calls=%d or privacy violation", code, calls.Load())
			}
			dec := json.NewDecoder(&out)
			if code != 1 {
				var m streamMapping
				if dec.Decode(&m) != nil || m.Type != "stream" || m.Source != mapSourceID || m.Status != tc.status || (code == 0 && m.Destination != mapDestID) || (code == 2 && m.Destination != "") {
					t.Error("wrong mapping")
				}
			}
			var summary struct {
				Complete          bool
				Mapped, Requested int
				Mode              string
			}
			if dec.Decode(&summary) != nil || summary.Mode != "stream-map" || summary.Complete != (code != 1) || summary.Requested != requested || (summary.Mapped == 1) != (code == 0) || dec.Decode(new(any)) != io.EOF {
				t.Error("invalid summary or partial mapping output")
			}
		})
	}
}

func TestStreamMapTenantRemap(t *testing.T) {
	const srcID = "0000000700000009aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const dstID = "000000080000000abbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	for _, tc := range []struct {
		name          string
		badRead       int
		header, value string
	}{
		{"mapped", 0, "", ""},
		{"source_scope", 1, "X-Open-VLogs-Tenant", "8:10"},
		{"source_id", 1, "", dstID},
		{"source_reverse_project", 2, "ProjectID", "10"},
		{"destination_account", 3, "AccountID", "7"},
		{"destination_scope", 3, "X-Open-VLogs-Tenant", "7:9"},
		{"destination_id", 3, "", srcID},
		{"destination_reverse_scope", 4, "X-Open-VLogs-Tenant", "7:9"},
		{"destination_reverse_id", 4, "", srcID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := func(account, project, id string) string {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					n := int(calls.Add(1))
					if r.Method != http.MethodPost || r.RequestURI != "/select/logsql/query" ||
						r.Header.Get("AccountID") != account || r.Header.Get("ProjectID") != project ||
						(n <= 2) != (id == srcID) {
						t.Error("unexpected lookup route or tenant")
					}
					h := w.Header()
					streamHeaders(h, account, project, true)
					returned := id
					if n == tc.badRead {
						if tc.header == "" {
							returned = tc.value
						} else {
							h.Set(tc.header, tc.value)
						}
					}
					io.WriteString(w, mapFixture(returned))
				}))
				t.Cleanup(s.Close)
				return s.URL
			}
			args := streamArgs(server("7", "9", srcID), server("8", "10", dstID), "7:9", srcID)
			var out, diag bytes.Buffer
			code := execute(t.Context(), append(args, "-destination-tenant=8:10"), func(string) string { return "" }, &out, &diag)
			if tc.badRead == 0 {
				var row streamMapping
				if code != 0 || calls.Load() != 4 || diag.Len() != 0 || json.NewDecoder(&out).Decode(&row) != nil ||
					row.Source != srcID || row.Destination != dstID || row.Status != "mapped" {
					t.Fatalf("remapped lookup failed: exit=%d calls=%d", code, calls.Load())
				}
				return
			}
			if code != 1 || int(calls.Load()) != tc.badRead || diag.Len() == 0 ||
				out.String() != `{"type":"summary","mode":"stream-map","complete":false,"requested":1,"mapped":0}`+"\n" ||
				strings.Contains(diag.String(), srcID) || strings.Contains(diag.String(), dstID) || strings.Contains(diag.String(), "private") {
				t.Fatalf("wrong-tenant evidence not rejected privately: exit=%d calls=%d", code, calls.Load())
			}
		})
	}
}

func TestStreamMapIncomplete(t *testing.T) {
	for _, fault := range []string{"redirect", "tenant", "duplicate", "scope", "missing", "partial", "late", "range", "status", "media", "encoding", "empty", "short", "clipped", "extra", "oversize", "duplicate_key", "time", "labels", "count", "unknown", "timeout", "cancel"} {
		t.Run(fault, func(t *testing.T) {
			src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h := w.Header()
				streamHeaders(h, "8", "2", false)
				body := mapFixture(mapSourceID)
				switch fault {
				case "redirect":
					http.Redirect(w, r, "/private", 307)
					return
				case "tenant":
					h.Set("ProjectID", "1")
				case "duplicate":
					h.Add("AccountID", "8")
				case "scope":
					h.Set("X-Open-VLogs-Query-Scope", "restricted")
				case "missing":
					h.Del("VL-Partial-Response")
				case "partial":
					h.Set("VL-Partial-Response", "true")
				case "late":
					h.Add("Trailer", "X-Open-VLogs-Error")
					w.WriteHeader(200)
					h.Set("X-Open-VLogs-Error", "private")
				case "range":
					h.Set("Content-Range", "private")
				case "status":
					w.WriteHeader(206)
				case "media":
					h.Set("Content-Type", "application/json")
				case "encoding":
					h.Set("Content-Encoding", "private")
				case "empty":
					body = ""
				case "short":
					h.Set("Content-Length", "9999")
				case "clipped":
					body = strings.TrimSuffix(body, "\n")
				case "extra":
					body += mapEmpty
				case "oversize":
					body = strings.Repeat(" ", 128<<10) + body
				case "duplicate_key":
					body = strings.Replace(body, `"n":`, `"\u006e":"2","n":`, 1)
				case "time":
					body = strings.ReplaceAll(body, mapStart, mapEnd)
				case "labels":
					body = strings.Replace(body, "app=", `app=\"a\",app=`, 1)
				case "count":
					body = strings.Replace(body, `"nl":"2"`, `"nl":"1"`, 1)
				case "unknown":
					body = strings.Replace(body, `"first"`, `"_msg"`, 1)
				case "timeout":
					time.Sleep(20 * time.Millisecond)
				}
				io.WriteString(w, body)
			}))
			defer src.Close()
			dst := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				t.Error("contacted destination after invalid source response")
			}))
			defer dst.Close()
			args := streamArgs(src.URL, dst.URL, "8:2", mapSourceID)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if fault == "timeout" {
				args = append(args, "-timeout=1ms")
			}
			if fault == "cancel" {
				cancel()
			}
			var out, diag bytes.Buffer
			code := execute(ctx, args, func(string) string { return "" }, &out, &diag)
			if code != 1 || diag.Len() == 0 || !strings.Contains(out.String(), `"complete":false`) || strings.Contains(out.String()+diag.String(), "private") || strings.Contains(out.String()+diag.String(), mapSourceID) {
				t.Error("failed to reject incomplete response privately")
			}
		})
	}
}
