package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

const replayExample = "../../examples/query-replay/service-activity.json"

func TestReplayReference(t *testing.T) {
	source, client := testoracle.Start(t)
	now := func() time.Time { return time.Date(2026, 6, 1, 13, 0, 0, 0, time.UTC) }
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	api := http.NewServeMux()
	receiver := &ingest.Server{Write: db.Write, WriteStrict: db.WriteStrict, Now: now}
	receiver.RegisterJSON(api)
	receiver.RegisterNative(api)
	(&search.Server{Source: db, Now: now}).Register(api)
	dst := httptest.NewServer(api)
	defer dst.Close()
	post := func(base string, tenant logdata.Tenant, path, body string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/stream+json")
		tenant.SetHeaders(req.Header)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != 200 {
			t.Fatal(res.StatusCode)
		}
	}
	const path = "/insert/jsonline?_stream_fields=service,region,host"
	const line = `{"_time":"2026-06-01T12:59:%02dZ","_msg":"synthetic-private","service":"checkout","region":"eu-central-1","level":"error","host":"api-1","trace_id":"trace-1"}` + "\n"
	events := fmt.Sprintf(line, 3) + fmt.Sprintf(line, 4) + fmt.Sprintf(line, 5)
	check := func(manifest string, want, different int) {
		t.Helper()
		var out, diag bytes.Buffer
		code := execute(t.Context(), []string{"-replay-queries=" + manifest, "-source", source, "-destination", dst.URL, "-json"}, func(string) string { return "" }, &out, &diag)
		if code != want || diag.Len() != 0 || strings.Contains(out.String(), "synthetic-private") || strings.Contains(out.String(), "checkout") {
			t.Fatalf("exit %d %s %s", code, &out, &diag)
		}
		dec := json.NewDecoder(&out)
		for i := 1; i <= 6; i++ {
			var row struct {
				Request     int
				Equal       bool
				Source      int `json:"source_items"`
				Destination int `json:"destination_items"`
			}
			if err := dec.Decode(&row); err != nil || row.Request != i || row.Equal != (want == 0) || row.Source < 1 || row.Destination < 1 {
				t.Fatalf("request %d: %+v %v", i, row, err)
			}
		}
		var summary struct {
			Complete, Equal     bool
			Compared, Different int
		}
		if err := dec.Decode(&summary); err != nil || !summary.Complete || summary.Equal != (want == 0) || summary.Compared != 6 || summary.Different != different || dec.Decode(new(any)) != io.EOF {
			t.Fatal(summary, err)
		}
	}
	same := logdata.Tenant{Account: 8, Project: 2}
	post(source, same, path, events)
	post(dst.URL, same, path, events)
	post(source, same, "/internal/force_flush", "")
	check(replayExample, 0, 0)
	// One extra occurrence changes every panel and both alert results.
	post(dst.URL, same, path, fmt.Sprintf(line, 5))
	check(replayExample, 2, 6)

	// Populate the remapped destination only through the migration CLI.
	from := logdata.Tenant{Account: 7, Project: 9}
	to := logdata.Tenant{Account: 8, Project: 10}
	post(source, from, path, events)
	post(source, from, "/internal/force_flush", "")
	dir := t.TempDir()
	args := []string{"-source", source, "-destination", dst.URL, "-source-tenant", from.String(), "-destination-tenant", to.String(),
		"-start=2026-06-01T12:00:00Z", "-end=2026-06-01T13:00:00Z", "-write", "-state", filepath.Join(dir, "state.json"), "-temp-dir", dir}
	var diag bytes.Buffer
	if code := execute(t.Context(), args, func(string) string { return "" }, io.Discard, &diag); code != 0 {
		t.Fatalf("fixture migration exited %d: %s", code, &diag)
	}
	example, err := os.ReadFile(replayExample)
	if err != nil {
		t.Fatal(err)
	}
	mapped := filepath.Join(dir, "mapped.json")
	body := bytes.Replace(example, []byte(`"8:2"`), []byte(`"7:9", "destination_tenant": "8:10"`), 1)
	if err := os.WriteFile(mapped, body, 0600); err != nil {
		t.Fatal(err)
	}
	check(mapped, 0, 0)
	post(dst.URL, to, path, fmt.Sprintf(line, 5))
	check(mapped, 2, 6)
}

func TestReplayReferenceDenied(t *testing.T) {
	source, _ := testoracle.StartWithFlags(t, "-httpAuth.username=fixture", "-httpAuth.password=fixture")
	var out, diag bytes.Buffer
	dst := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("contacted destination after denial") }))
	defer dst.Close()
	code := execute(t.Context(), []string{"-replay-queries", replayExample, "-source", source, "-destination", dst.URL}, func(string) string { return "" }, &out, &diag)
	if code != 1 || !strings.Contains(diag.String(), "HTTP 401") || !strings.Contains(out.String(), "complete=false") {
		t.Fatal(code, &out, &diag)
	}
}
