package migrate

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const replayItem = `{"name":"private-name","api":"query","order":"ordered","query":"private-query","start":"2026-06-01T12:00:00Z","end":"2026-06-01T13:00:00Z"}`
const replayFile = `{"tenant":"8:2","requests":[` + replayItem + `]}`

func replayPath(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "private-file")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReplayManifest(t *testing.T) {
	ctx := t.Context()
	tenants, requests, err := loadReplay(ctx, "../../examples/query-replay/service-activity.json")
	if err != nil || tenants.source.String() != "8:2" || tenants.destination != tenants.source || len(requests) != 6 {
		t.Fatal(err)
	}
	if requests[1].form.Get("time") != "2026-06-01T13:00:00Z" || requests[2].form.Get("offset") != "1h" || strings.Join(requests[3].form["field"], ",") != "service,region" {
		t.Fatal("incorrect panel inputs")
	}
	for _, bad := range []string{
		"null", replayFile + "{}", strings.Repeat(" ", replayManifestLimit+1),
		strings.Replace(replayFile, `"tenant"`, `"tenant":"9:2","\u0074enant"`, 1),
		strings.Replace(replayFile, "8:2", "08:2", 1),
		strings.Replace(replayFile, "8:2", "8", 1),
		strings.Replace(replayFile, replayItem, "", 1),
		strings.Replace(replayFile, replayItem, replayItem+","+replayItem, 1),
		strings.Replace(replayFile, replayItem, strings.Repeat(replayItem+",", 100)+replayItem, 1),
		strings.Replace(replayFile, "private-name", "", 1),
		strings.Replace(replayFile, "ordered", "auto", 1),
		strings.Replace(replayFile, "2026-06-01T12:00:00Z", "now-5m", 1),
		strings.Replace(replayFile, "13:00:00Z", "13:00:00.1234567890Z", 1),
		strings.Replace(replayFile, "13:00:00Z", "11:00:00Z", 1),
		strings.Replace(replayFile, "2026-06-01", "2025-06-01", 1),
		strings.Replace(replayFile, `"api":"query"`, `"api":"hits"`, 1),
		strings.Replace(replayFile, `"api":"query"`, `"api":"stats_query_range","step":"1ms"`, 1),
		strings.Replace(replayFile, `"api":"query"`, `"api":"hits","step":"1m","fields":["service","service"]`, 1),
		strings.Replace(replayFile, `"api":"query"`, `"api":"../delete"`, 1),
		strings.Replace(replayFile, `"api":"query"`, `"api":"query?authKey=private"`, 1),
		strings.Replace(replayFile, `"api"`, `"API"`, 1),
		strings.Replace(replayFile, `"query":"private-query"`, `"query":"x","query":"y"`, 1),
	} {
		if _, _, err := loadReplay(ctx, replayPath(t, bad)); err == nil || strings.Contains(err.Error(), "private") {
			t.Errorf("invalid manifest: %.80q: %v", bad, err)
		}
	}
	for _, query := range []string{"", "  ", strings.Repeat("x", 16385), "Options (ignore_global_time_filter=true) *", "* | union (OPTIONS(allow_partial_response=true) *)", "* | StrEam_ConText before 2", "service:$service", "level:in(${severity:doublequote})"} {
		if _, _, err := loadReplay(ctx, replayPath(t, strings.Replace(replayFile, "private-query", query, 1))); err == nil {
			t.Errorf("unsafe query: %.80s", query)
		}
	}
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("contacted before full validation") }))
	defer s.Close()
	for _, extra := range []string{`"limit":null`, `"limit":0`, `"limit":10001`, `"limit":"10"`, `"step":"1h"`, `"time":"now"`, `"path":"/insert/jsonline"`, `"authKey":"private"`, `"headers":{}`, `"tenant":"2:9"`, `"destination_tenant":"2:9"`, `"extra_filters":"*"`, `"allow_partial_response":true`, `"params":{"query":"*"}`} {
		next := strings.Replace(replayItem, "private-name", "second", 1)
		manifest := strings.Replace(replayFile, replayItem, replayItem+",{"+extra+","+next[1:], 1)
		c := ReplayConfig{s.URL, s.URL + "/", replayPath(t, manifest), time.Second}
		if _, err := Replay(ctx, c, nil, nil); err == nil || !strings.Contains(err.Error(), "request 2") {
			t.Errorf("unexpected validation of %s: %v", extra, err)
		}
	}
}

func TestReplayTransport(t *testing.T) {
	var received atomic.Int32
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received.Add(1)
		if r.Header.Get("Authorization") != "Bearer destination-private" {
			t.Error("wrong destination auth")
		}
		w.Header().Set("X-Open-VLogs-Query-Scope", "full")
		w.Header().Set("X-Open-VLogs-Tenant", "8:2")
		replayHeaders(w.Header())
		fmt.Fprintln(w, `{"_msg":"private-entry"}`)
	}))
	defer dst.Close()
	get := func(k string) string {
		if strings.Contains(k, "WRITE_") {
			t.Error("looked up write credential")
		}
		return map[string]string{sourceEnv + "USERNAME": "user", sourceEnv + "PASSWORD": "source-private", destinationEnv + "BEARER_TOKEN": "destination-private"}[k]
	}
	c := ReplayConfig{DestinationURL: dst.URL, Manifest: replayPath(t, replayFile), Timeout: time.Second}
	for _, fault := range []string{"redirect", "status", "empty-status", "missing", "partial", "duplicate", "scope", "tenant", "tenant-trailer", "late", "range", "media", "truncated", "oversized", "ok"} {
		t.Run(fault, func(t *testing.T) {
			src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				u, p, ok := r.BasicAuth()
				if !ok || u != "user" || p != "source-private" || r.Method != "POST" || r.RequestURI != "/select/logsql/query" || r.Header.Get("AccountID") != "8" || r.Header.Get("ProjectID") != "2" || r.FormValue("query") != "private-query" || r.FormValue("allow_partial_response") != "0" {
					t.Error("incorrect request")
				}
				h := w.Header()
				replayHeaders(h)
				switch fault {
				case "redirect":
					http.Redirect(w, r, dst.URL+"/insert/jsonline?private", 307)
					return
				case "status":
					http.Error(w, "private-response", 403)
					return
				case "empty-status":
					w.WriteHeader(204)
					return
				case "missing":
					h.Del("VL-Partial-Response")
				case "partial":
					h.Set("VL-Partial-Response", "true")
				case "duplicate":
					h.Add("VL-Partial-Response", "false")
				case "scope":
					h.Set("X-Open-VLogs-Query-Scope", "restricted")
				case "tenant":
					h.Set("ProjectID", "9")
				case "tenant-trailer":
					h.Set("Trailer", "AccountID")
				case "late":
					h.Set("Trailer", "X-Open-VLogs-Error")
				case "range":
					h.Set("Content-Range", "0-1")
				case "media":
					h.Set("Content-Type", "text/html")
				case "truncated":
					h.Set("Content-Length", "500")
				case "oversized":
					io.WriteString(w, strings.Repeat("x", replayBodyLimit+1))
					return
				}
				fmt.Fprintln(w, `{"_msg":"private-entry"}`)
				if fault == "late" {
					h.Set("X-Open-VLogs-Error", "private-response")
				}
				if fault == "tenant-trailer" {
					h.Set("AccountID", "9")
				}
			}))
			defer src.Close()
			c.SourceURL = src.URL
			s, err := Replay(t.Context(), c, get, nil)
			if fault == "ok" {
				if err != nil || s.Compared != 1 || s.Different != 0 || received.Load() != 1 {
					t.Fatal(s, err)
				}
			} else if err == nil || s.Compared != 0 || received.Load() != 0 || strings.Contains(err.Error(), "private") {
				t.Fatal(s, err)
			}
		})
	}
	for _, base := range []string{"http://private.example", "https://private@example.com", "https://example.com/path", "https://example.com?authKey=private", "https://example.com#private", "https://example.com/%2f"} {
		if _, err := replayEndpoint(base, logdata.Tenant{}, time.Second, sourceEnv, get); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatal(err)
		}
	}
}

func replayHeaders(h http.Header) {
	h.Set("AccountID", "8")
	h.Set("ProjectID", "2")
	h.Set("Content-Type", "application/stream+json")
	h.Set("VL-Partial-Response", "false")
}

func TestReplayContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		replayHeaders(w.Header())
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		cancel()
	}))
	defer s.Close()
	c := ReplayConfig{s.URL, "http://127.0.0.1:1", replayPath(t, replayFile), time.Second}
	if _, err := Replay(ctx, c, nil, nil); err == nil {
		t.Fatal("accepted canceled read")
	}
	if _, err := Replay(ctx, c, nil, nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReplayPreflightAndOutput(t *testing.T) {
	var calls atomic.Int32
	serve := func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		replayHeaders(w.Header())
		w.Header().Set("X-Open-VLogs-Query-Scope", "full")
		w.Header().Set("X-Open-VLogs-Tenant", "8:2")
		fmt.Fprintln(w, `{"_msg":"private-entry"}`)
	}
	src := httptest.NewServer(http.HandlerFunc(serve))
	defer src.Close()
	dst := httptest.NewServer(http.HandlerFunc(serve))
	defer dst.Close()
	c := ReplayConfig{src.URL, dst.URL, replayPath(t, replayFile), time.Second}
	for _, change := range []func(*ReplayConfig){
		func(c *ReplayConfig) { c.Manifest = t.TempDir() },
		func(c *ReplayConfig) { c.SourceURL = "http://private@example.com" },
		func(c *ReplayConfig) { c.DestinationURL += "?authKey=private" },
		func(c *ReplayConfig) { c.DestinationURL = c.SourceURL + "/" },
		func(c *ReplayConfig) { c.Timeout = 0 },
		func(c *ReplayConfig) { c.Timeout = 6 * time.Minute },
	} {
		bad := c
		change(&bad)
		if _, err := Replay(t.Context(), bad, nil, nil); err == nil || strings.Contains(err.Error(), "private") || calls.Load() != 0 {
			t.Fatal(err)
		}
	}
	s, err := Replay(t.Context(), c, nil, func(ReplayReport) error { return errors.New("private-output") })
	if err == nil || strings.Contains(err.Error(), "private") || calls.Load() != 2 || s.Compared != 1 {
		t.Fatal(err)
	}
}

func TestReplayTenantPreflight(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("contacted server before tenant validation")
	}))
	defer s.Close()
	for _, fields := range []string{
		`"destination_tenant":"8:10"`,
		`"tenant":null,"destination_tenant":"8:10"`,
		`"tenant":"7:9","destination_tenant":null`,
		`"tenant":"7:9","destination_tenant":0`,
		`"tenant":"7:9","destination_tenant":""`,
		`"tenant":"7:9","destination_tenant":"0"`,
		`"tenant":"7:9","destination_tenant":"8:"`,
		`"tenant":"7:9","destination_tenant":":10"`,
		`"tenant":"7:9","destination_tenant":"08:10"`,
		`"tenant":"7:9","destination_tenant":"8:010"`,
		`"tenant":"7:9","destination_tenant":"8:4294967296"`,
		`"tenant":"7:9","destination_tenant":"4294967296:10"`,
		`"tenant":"7:9","destination_tenant":"private-value"`,
		`"tenant":"7:9","Destination_Tenant":"8:10"`,
		`"tenant":"7:9","destination_tenant":"8:10","private-field":true`,
		`"tenant":"7:9","destination_tenant":"8:10","destination_\u0074enant":"0:0"`,
	} {
		path := replayPath(t, strings.Replace(replayFile, `"tenant":"8:2"`, fields, 1))
		c := ReplayConfig{s.URL, "http://127.0.0.1:1", path, time.Second}
		if _, err := Replay(t.Context(), c, nil, nil); err == nil || strings.Contains(err.Error(), "private") {
			t.Errorf("invalid tenant fields %s: %v", fields, err)
		}
	}
}

func TestReplayMappedScope(t *testing.T) {
	for api, body := range map[string]string{
		"query":             "{\"_stream_id\":\"7:9\",\"_msg\":\"private-body\"}\n",
		"hits":              strings.Replace(replayHits, "checkout", "7:9", 1),
		"stats_query":       strings.Replace(replayVector, "west", "7:9", 1),
		"stats_query_range": strings.Replace(replayMatrix, "events", "7:9", 1),
	} {
		fields := `"api":"` + api + `"`
		if api == "hits" || api == "stats_query_range" {
			fields += `,"step":"1m"`
		}
		doc := strings.Replace(replayFile, `"8:2"`, `"7:9","destination_tenant":"0:0"`, 1)
		path := replayPath(t, strings.Replace(doc, `"api":"query"`, fields, 1))
		for _, tc := range []struct {
			name, badSide, header, value string
		}{
			{"match", "", "", ""},
			{"different", "", "", ""},
			{"source account", "source", "AccountID", "0"},
			{"source project", "source", "ProjectID", "0"},
			{"destination account", "destination", "AccountID", "7"},
			{"destination project", "destination", "ProjectID", "9"},
			{"source scope", "source", "X-Open-VLogs-Tenant", "0:0"},
			{"destination scope", "destination", "X-Open-VLogs-Tenant", "7:9"},
		} {
			t.Run(api+"/"+tc.name, func(t *testing.T) {
				server := func(side, account, project string) *httptest.Server {
					s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path != "/select/logsql/"+api || r.Header.Get("AccountID") != account || r.Header.Get("ProjectID") != project || r.FormValue("query") != "private-query" {
							t.Errorf("incorrect %s request", side)
						}
						h := w.Header()
						replayHeaders(h)
						if api != "query" {
							h.Set("Content-Type", "application/json")
						}
						h.Set("AccountID", account)
						h.Set("ProjectID", project)
						h.Set("X-Open-VLogs-Query-Scope", "full")
						h.Set("X-Open-VLogs-Tenant", account+":"+project)
						if side == tc.badSide {
							h.Set(tc.header, tc.value)
						}
						// Tenant-looking values in rows and series must stay literal.
						result := body
						if side == "destination" && tc.name == "different" {
							result = strings.Replace(body, "7:9", "0:0", 1)
						}
						io.WriteString(w, result)
					}))
					t.Cleanup(s.Close)
					return s
				}
				src := server("source", "7", "9")
				dst := server("destination", "0", "0")
				c := ReplayConfig{src.URL, dst.URL, path, time.Second}
				summary, err := Replay(t.Context(), c, nil, nil)
				if tc.badSide != "" {
					if err == nil || !strings.Contains(err.Error(), "request 1 "+tc.badSide) || strings.Contains(err.Error(), "private") || summary.Compared != 0 {
						t.Fatal(summary, err)
					}
					return
				}
				want := ReplaySummary{Compared: 1}
				if tc.name == "different" {
					want.Different = 1
				}
				if err != nil || summary != want {
					t.Fatal(summary, err)
				}
			})
		}
	}
}
