package main

import (
	"bytes"
	"context"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type environment map[string]string

func (e environment) lookup(k string) (string, bool) { s, ok := e[k]; return s, ok }

func invoke(t *testing.T, env environment, stdin string, args ...string) (int, string, string) {
	t.Helper()
	var out, diagnostics bytes.Buffer
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	code := run(ctx, args, env.lookup, strings.NewReader(stdin), &out, &diagnostics)
	return code, out.String(), diagnostics.String()
}

func TestDirectRequestAndTLS(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != "POST" || r.URL.Path != "/store/select/logsql/query" || r.URL.Query().Get("ref") != "desk" {
			t.Errorf("wrong destination %s %s", r.Method, r.URL)
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		for k, want := range map[string]string{"query": "{app=\"a+b\"} # look", "start": "1h", "end": "now", "limit": "12"} {
			if got := r.PostForm.Get(k); got != want {
				t.Errorf("form %s=%q want %q", k, got, want)
			}
		}
		for k, want := range map[string]string{"AccountID": "0", "ProjectID": "456", "X-Filter": "a,b", "X-Trace": "(a,b)", "X-Test": "fake-key", "Authorization": "Bearer test-value"} {
			if got := r.Header.Get(k); got != want {
				t.Errorf("wrong %s", k)
			}
		}
		fmt.Fprintln(w, `{"z":"first","a":"second"}`)
	}))
	defer ts.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	env := environment{"VLOGSCLI_ACCOUNT_ID": "123", "VLOGSCLI_PROJECT_ID": "456", "VLOGSCLI_BEARER_TOKEN": "test-value", "SYNTHETIC_KEY": "fake-key"}
	code, out, diag := invoke(t, env, "", "-datasource.url", ts.URL+"/store/select/logsql/query?ref=desk", "-tlsCAFile", ca, "-accountID=0", "-header", `X-Filter: "a,b",X-Trace: (a,b)`, "-header=X-Test: env:SYNTHETIC_KEY", "-since", "1h", "-end", "now", "-limit", "12", "-q", `{app="a+b"} # look`)
	if code != 0 || calls.Load() != 1 || out != "{\"z\":\"first\",\"a\":\"second\"}\n" || diag != "" {
		t.Fatal(code, out, diag)
	}
}

func TestPipelines(t *testing.T) {
	queries := make(chan string, 8)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			t.Error(r.URL.Path)
		}
		queries <- r.FormValue("query")
		if r.FormValue("format") == "csv" {
			w.Header().Set("Content-Type", "text/csv")
			fmt.Fprint(w, "name\nsample\n")
			return
		}
		fmt.Fprintln(w, `{"_msg":"hello there"}`)
	}))
	defer ts.Close()
	env := environment{"VLOGSCLI_URL": ts.URL}
	input := "\\s\n# first\n{app=\"a;b\"}\n | fields _msg; # done\n\\c\nfoo # x;\n\n\\logfmt\n'bar#;';\n\\csv\n* | fields name;\n\\m\n\"q\""
	code, out, diag := invoke(t, env, input)
	want := "{\"_msg\":\"hello there\"}\nhello there\n_msg=\"hello there\"\nname\nsample\n{\n  \"_msg\": \"hello there\"\n}\n"
	if code != 0 || out != want || diag != "" {
		t.Fatalf("status %d, stdout %q stderr %q", code, out, diag)
	}
	for _, query := range []string{"{app=\"a;b\"}\n | fields _msg", "foo", "'bar#;'", "* | fields name", "\"q\""} {
		select {
		case got := <-queries:
			if got != query {
				t.Errorf("got query %q want %q", got, query)
			}
		default:
			t.Fatal("missing query")
		}
	}
	code, out, diag = invoke(t, env, "\\c\n*; *;\nq\nshould_not_execute;\n")
	if code != 0 || out != "hello there\nhello there\n" || diag != "" || len(queries) != 2 {
		t.Fatal(code, out, diag, len(queries))
	}
}

func TestTailCancellationAndLimits(t *testing.T) {
	closed := make(chan struct{}, 4)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/tail" {
			t.Error(r.URL.Path)
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		if r.Form.Get("query") == "wait" {
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			closed <- struct{}{}
			return
		}
		for k, want := range map[string]string{"query": "error", "start_offset": "15m", "offset": "0s", "refresh_interval": "25ms", "limit": "", "start": ""} {
			if got := r.Form.Get(k); got != want {
				t.Errorf("%s got %q want %q", k, got, want)
			}
		}
		for _, v := range []string{"first", "second", "third"} {
			fmt.Fprintf(w, "{\"_time\":\"123\",\"_msg\":%q}\n", v)
		}
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		closed <- struct{}{}
	}))
	defer ts.Close()
	env := environment{"VLOGSCLI_URL": ts.URL}
	base := []string{"-since=15m", "-tail.offset=0s", "-tail.refreshInterval=25ms", "-format=compact", "-limit=2"}
	for _, input := range []string{"\\tail error;\n", ""} {
		args := slices.Clone(base)
		if input == "" {
			args = append(args, "-tail", "error")
		}
		code, out, diag := invoke(t, env, input, args...)
		if code != 0 || out != "123 first\n123 second\n" || diag != "" {
			t.Fatal(code, out, diag)
		}
	}
	code, out, diag := invoke(t, env, "", "-tail", "-timeout=100ms", "wait")
	if code != 1 || out != "" || !strings.Contains(diag, "deadline exceeded") {
		t.Fatal(code, out, diag)
	}
	for range 3 {
		select {
		case <-closed:
		case <-time.After(2 * time.Second):
			t.Fatal("upstream remained active after cancellation")
		}
	}
}

func TestClientRefusesRedirectAndHidesAuthentication(t *testing.T) {
	var leaked atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { leaked.Store(true) }))
	defer other.Close()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); !ok || u != "test-user" || p != "fake-pass" {
			t.Error("missing basic auth")
		}
		switch r.FormValue("query") {
		case "redirect":
			http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
		case "unauthorized":
			http.Error(w, "sensitive server content", http.StatusUnauthorized)
		case "bad":
			http.Error(w, "echo fake-pass "+r.Header.Get("Authorization"), http.StatusBadRequest)
		case "incomplete":
			w.Header().Set("Trailer", "X-Open-VLogs-Error")
			w.Header().Set("VL-Partial-Response", "true")
			fmt.Fprintln(w, `{"_msg":"partial"}`)
			w.Header().Set("X-Open-VLogs-Error", "incomplete response")
		}
	}))
	defer ts.Close()
	env := environment{"VLOGSCLI_URL": ts.URL, "VLOGSCLI_USERNAME": "test-user", "SYNTHETIC_PASSWORD": "fake-pass"}
	for q, needle := range map[string]string{"redirect": "307", "unauthorized": "401", "bad": "[redacted]", "incomplete": "incomplete"} {
		code, out, diag := invoke(t, env, "", "-password", "env:SYNTHETIC_PASSWORD", q)
		if code != 1 || !strings.Contains(diag, needle) || strings.Contains(diag+out, "fake-pass") || strings.Contains(diag+out, "sensitive server content") || strings.Contains(diag+out, "Basic ") {
			t.Errorf("%s unsafe or missing diagnostic", q)
		}
		if q == "incomplete" && (!strings.Contains(out, "partial") || !strings.Contains(diag, "partial")) {
			t.Error(out, diag)
		}
	}
	if leaked.Load() {
		t.Fatal("followed HTTP redirect")
	}
}

func TestEnvironmentAndEndpointSelection(t *testing.T) {
	env := environment{"DEMO_datasource_url": "https://example.org/custom/query?x=1", "DEMO_limit": "30", "DEMO_projectID": "8", "VLOGSCLI_PROJECT_ID": "6"}
	c, err := configure([]string{"-envflag.enable", "-envflag.prefix", "DEMO_", "-limit=5"}, env.lookup, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if c.limit != 5 || c.headers.Get("ProjectID") != "8" {
		t.Fatal("bad override order")
	}
	for mode, path := range map[operation]string{query: "query", tail: "tail", histogram: "hits"} {
		got, err := c.endpoint(mode)
		if err != nil || got != "https://example.org/custom/"+path+"?x=1" {
			t.Error(mode, got, err)
		}
	}
	c.source = "https://example.org/custom"
	if _, err := c.endpoint(tail); err == nil {
		t.Error("invented endpoint")
	}
	c.tailURL = "https://example.org/stream"
	if got, err := c.endpoint(tail); err != nil || got != c.tailURL {
		t.Error(got, err)
	}
	c.hitsURL = "https://example.org/charts"
	if got, err := c.endpoint(histogram); err != nil || got != c.hitsURL {
		t.Error(got, err)
	}
}

func TestUsageAndValidation(t *testing.T) {
	env := environment{"VLOGSCLI_BEARER_TOKEN": "fake-value"}
	for _, args := range [][]string{
		{"-bearerToken=file:///does-not-exist"}, {"-bearerToken=https://example.org/secret"}, {"-password=env:MISSING"},
		{"-header=Authorization: Bearer duplicate"}, {"-header=AccountID: 4294967296"}, {"-header=ProjectID: -1"},
		{"-header=bad"}, {"-header=foo: bar\nx: injected"}, {"-header=Content-Length: 4"}, {"-header=x: {oops"},
		{"-datasource.url=https://user:pass@example.org/"}, {"-tail", "-histogram"}, {"-format=unknown"}, {"-limit=-1"}, {"-start=now", "-since=1h"},
		{"-query=*", "extra"}, {"-top=0"}, {"-pager=invalid"}, {"-not-a-real-flag=fake-value"},
	} {
		code, out, diag := invoke(t, env, "", args...)
		if code != 2 || out != "" || diag == "" || strings.Contains(diag, "fake-value") {
			t.Errorf("bad usage response for %q", args[0])
		}
	}
	for _, arg := range []string{"-version", "-help"} {
		code, out, diag := invoke(t, env, "", arg)
		if code != 0 || !strings.Contains(out+diag, "vlogscli") || strings.Contains(out+diag, "fake-value") {
			t.Error("bad usage output")
		}
	}
}

func TestHistogramRequest(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path != "/select/logsql/hits" || r.Form.Encode() != (url.Values{"query": {"error"}, "field": {"app", "level"}, "step": {"30s"}, "fields_limit": {"3"}, "start": {"1h"}}).Encode() {
			t.Error(r.URL.Path, r.Form)
		}
		fmt.Fprintln(w, `{"hits":[{"fields":{"app":"cart","level":"error"},"timestamps":["a","b","c","d","e"],"values":[1,0,3,2,4],"total":10}]}`)
	}))
	defer ts.Close()
	for _, format := range []string{"compact", "csv", "json"} {
		code, out, diag := invoke(t, environment{"VLOGSCLI_URL": ts.URL}, "", "-histogram", "-step=30s", "-top=3", "-group=app,level", "-buckets=3", "-since=1h", "-format="+format, "error")
		if code != 0 || diag != "" {
			t.Fatal(code, diag)
		}
		switch format {
		case "compact":
			for _, part := range []string{"app=cart level=error", "10 events", "2 × 30s", "a  1  █", "c  5  █", "e  4  █"} {
				if !strings.Contains(out, part) {
					t.Error(out, part)
				}
			}
		case "csv":
			if strings.Count(out, "\n") != 6 || !strings.Contains(out, "app=cart level=error,b,0") {
				t.Error(out)
			}
		case "json":
			if !strings.Contains(out, `"values":[1,0,3,2,4]`) {
				t.Error(out)
			}
		}
	}
}

func TestPagerQuitCancelsUpstream(t *testing.T) {
	dir := t.TempDir()
	// Simulate a user quitting less after the first line of a slow response.
	script := "#!/bin/sh\nIFS= read -r first\n[ -z \"$VLOGSCLI_BEARER_TOKEN\" ] && [ \"$LESSSECURE\" = 1 ] && [ \"$LESSHISTFILE\" = - ] || exit 23\nprintf '%s\\n' \"$first\"\n"
	if err := os.WriteFile(filepath.Join(dir, "less"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	t.Setenv("VLOGSCLI_BEARER_TOKEN", "synthetic-secret-never-pass-to-pager")
	done := make(chan struct{})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		fmt.Fprintln(w, "{\"_msg\":\"first\"}")
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	defer ts.Close()
	var out, diag bytes.Buffer
	s := session{config: settings{pager: "always", format: "compact", source: ts.URL}, client: ts.Client(), out: &out, diagnostics: &diag, ttyOut: true}
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	if err := s.execute(ctx, "*"); err != nil || out.String() != "first\n" {
		t.Fatalf("error=%v output=%q diag=%q", err, out.String(), diag.String())
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("upstream remained blocked after pager quit")
	}
}
