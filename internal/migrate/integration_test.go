package migrate

import (
	"bytes"
	"context"
	"encoding/json"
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

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	logs "go.opentelemetry.io/proto/otlp/logs/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"
)

func testConfig(t testing.TB) Config {
	t.Helper()
	start := time.Now().UTC().Add(-time.Minute).Truncate(time.Second).Add(123456789)
	c := Defaults()
	c.Start = start
	c.End = start.Add(10 * time.Nanosecond)
	c.Window = 5 * time.Nanosecond
	c.SourceTenant = logdata.Tenant{Account: 7, Project: 9}
	c.DestinationTenant = logdata.Tenant{Account: 8, Project: 10}
	c.TempDir = t.TempDir()
	c.StatePath = filepath.Join(c.TempDir, "checkpoint.json")
	c.BatchRows = 2
	c.IndexRows = 2
	return c
}

func database(t testing.TB, hook func(http.Handler) http.Handler) *httptest.Server {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	api, err := app.New(app.Config{DB: db})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := api.Close(); err != nil {
			t.Error(err)
		}
	})
	var handler http.Handler = api
	if hook != nil {
		handler = hook(handler)
	}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

func insert(t testing.TB, url, path, contentType string, tenant logdata.Tenant, body []byte) {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), "POST", url+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	tenant.SetHeaders(r.Header)
	r.Header.Set("Content-Type", contentType)
	client := http.Client{Timeout: 5 * time.Second}
	res, err := client.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, res.Body)
	_ = res.Body.Close()
	if res.StatusCode/100 != 2 {
		t.Fatalf("fixture POST %s HTTP %d", path, res.StatusCode)
	}
}

func events(t testing.TB, c Config, target bool, offsets ...int) {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	for _, i := range offsets {
		row := map[string]string{"_time": logdata.FormatTime(c.Start.UnixNano() + int64(i)), "_msg": fmt.Sprintf("request %d ⚙", i), "app": "cart", "zone": "west, \"depot\"\nline"}
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	base, tenant := c.SourceURL, c.SourceTenant
	if target {
		base, tenant = c.DestinationURL, c.DestinationTenant
	}
	insert(t, base, "/insert/jsonline?_stream_fields=app,zone", "application/stream+json", tenant, buf.Bytes())
}

func seed(t testing.TB, c Config) {
	t.Helper()
	events(t, c, false, -1, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
	field := func(value string) *common.KeyValue {
		return &common.KeyValue{Key: "service.name", Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: value}}}
	}
	rec := &logs.LogRecord{
		TimeUnixNano: uint64(c.Start.UnixNano() + 6),
		Body:         &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: "shadowed"}},
		Attributes:   []*common.KeyValue{field("worker")},
	}
	scope := &logs.ScopeLogs{LogRecords: []*logs.LogRecord{rec}}
	group := &logs.ResourceLogs{Resource: &resource.Resource{Attributes: []*common.KeyValue{field("checkout")}}, ScopeLogs: []*logs.ScopeLogs{scope}}
	data, err := proto.Marshal(&collector.ExportLogsServiceRequest{ResourceLogs: []*logs.ResourceLogs{group}})
	if err != nil {
		t.Fatal(err)
	}
	insert(t, c.SourceURL, "/insert/opentelemetry/v1/logs", "application/x-protobuf", c.SourceTenant, data)
	copyConfig := c
	copyConfig.SourceTenant = logdata.Tenant{}
	events(t, copyConfig, false, 0)
	insert(t, c.SourceURL, "/internal/force_flush", "application/stream+json", c.SourceTenant, nil)
}

func exercise(t *testing.T, c Config) {
	t.Helper()
	seed(t, c)
	var stages []Report
	track := func(r Report) error { stages = append(stages, r); return nil }
	preview, err := Run(t.Context(), c, nil, track)
	if err != nil {
		t.Fatal(err)
	}
	if preview.Missing != 13 || preview.Source != 13 || preview.Destination != 0 || preview.Windows != 2 || preview.Acknowledged != 0 {
		t.Fatalf("unexpected preview %+v", preview)
	}
	if files, _ := os.ReadDir(c.TempDir); len(files) != 0 {
		t.Fatal("dry-run left state or temporary files")
	}
	if !stages[0].Before.Spilled || stages[0].Before.Source.Unique != 5 || stages[1].Before.Source.Shadows != 1 {
		t.Fatal("missing duplicate or shadowed row", stages)
	}
	c.Write = true
	stages = nil
	migrated, err := Run(t.Context(), c, nil, track)
	if err != nil {
		t.Fatal(err)
	}
	if !migrated.Equal() || migrated.Acknowledged != 13 || migrated.Destination != 13 {
		t.Fatal(migrated)
	}
	for _, r := range stages {
		if r.Status != "copied" || r.After == nil || r.Before.Source != r.After.Target {
			t.Error("incorrect readback", r)
		}
	}
	state, err := os.ReadFile(c.StatePath)
	if err != nil || bytes.Contains(state, []byte(c.SourceURL)) || bytes.Contains(state, []byte("request")) {
		t.Fatal("checkpoint contains raw data")
	}
	if info, err := os.Stat(c.StatePath); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("checkpoint permissions")
	}
	if _, err := Run(t.Context(), c, nil, nil); err == nil {
		t.Fatal("unexpected implicit replay")
	}
	c.Resume = true
	stages = nil
	complete, err := Run(t.Context(), c, nil, track)
	if err != nil || complete.Acknowledged != 0 || len(stages) != 2 || stages[0].Status != "rechecked" {
		t.Fatal(complete, err)
	}
	r, err := http.NewRequest("GET", c.DestinationURL+"/select/logsql/query?query=%2A", nil)
	if err != nil {
		t.Fatal(err)
	}
	c.DestinationTenant.SetHeaders(r.Header)
	res, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	dec := json.NewDecoder(res.Body)
	count, shadows := 0, 0
	for dec.More() {
		var row map[string]string
		if err := dec.Decode(&row); err != nil {
			t.Fatal(err)
		}
		count++
		if row["service.name"] == "worker" && row["_stream"] == `{service.name="checkout"}` {
			shadows++
		}
		if row["_stream_id"] != logdata.StreamID(c.DestinationTenant, row["_stream"]) {
			t.Fatal("wrong stream ID")
		}
	}
	if count != 13 || shadows != 1 {
		t.Fatal("unexpected destination count or collision", count, shadows)
	}
}

func TestFreshDatabase(t *testing.T) {
	c := testConfig(t)
	c.SourceURL = database(t, nil).URL
	c.DestinationURL = database(t, nil).URL
	exercise(t, c)
}

func TestReferenceMigration(t *testing.T) {
	c := testConfig(t)
	c.SourceURL, _ = testoracle.Start(t)
	c.DestinationURL = database(t, nil).URL
	exercise(t, c)
}

func TestReconcileLostAcknowledgement(t *testing.T) {
	for _, accepted := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("accepted_%d", accepted), func(t *testing.T) {
			c := testConfig(t)
			c.SourceURL = database(t, nil).URL
			var interrupted atomic.Bool
			c.DestinationURL = database(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/insert/native" && r.ContentLength > 0 && interrupted.CompareAndSwap(false, true) {
						if accepted > 0 {
							if accepted == 1 {
								// Two identical events. Commit only one, simulating
								// a prefix written before the connection failed.
								b, err := io.ReadAll(r.Body)
								if err != nil || len(b)%2 != 0 {
									t.Error("bad fixture")
								}
								r.ContentLength = int64(len(b) / 2)
								r.Body = io.NopCloser(bytes.NewReader(b[:len(b)/2]))
							}
							sink := httptest.NewRecorder()
							next.ServeHTTP(sink, r)
							if sink.Code != 200 {
								t.Error("failed to commit simulated prefix")
							}
						}
						http.Error(w, "lost response", 503)
						return
					}
					next.ServeHTTP(w, r)
				})
			}).URL
			events(t, c, false, 0, 0, 0, 0)
			events(t, c, true, 0)
			c.Write = true
			_, err := Run(t.Context(), c, nil, nil)
			if err == nil || !strings.Contains(err.Error(), "uncertain batch") {
				t.Fatalf("first attempt: %v", err)
			}
			c.Resume = true
			recovered, err := Run(t.Context(), c, nil, nil)
			if err != nil || !recovered.Equal() || recovered.Acknowledged != uint64(3-accepted) || recovered.Destination != 4 {
				t.Fatal(recovered, err)
			}
		})
	}
}

func TestWriteGuardRails(t *testing.T) {
	c := testConfig(t)
	c.SourceURL = database(t, nil).URL
	c.DestinationURL = database(t, nil).URL
	events(t, c, false, 0, 0, 1)
	events(t, c, true, 0, 1, 1)
	c.Write = true
	status, err := Run(t.Context(), c, nil, nil)
	if err == nil || status.Acknowledged != 0 || status.Missing != 1 || status.Excess != 1 {
		t.Fatal("equal counts with different multiplicity", status, err)
	}
	c.Resume = true
	c.SourceTenant.Project++
	if _, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "different migration") {
		t.Error("checkpoint accepted different tenant")
	}
}

func TestSTOPAndRecheck(t *testing.T) {
	c := testConfig(t)
	c.SourceURL = database(t, nil).URL
	c.DestinationURL = database(t, nil).URL
	events(t, c, false, 0, 1, 6)
	c.Write = true
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	summary, err := Run(ctx, c, nil, func(r Report) error { stop(); return nil })
	if !errors.Is(err, context.Canceled) || summary.Acknowledged != 2 {
		t.Fatal(summary, err)
	}
	c.Resume = true
	summary, err = Run(t.Context(), c, nil, nil)
	if err != nil || summary.Acknowledged != 1 || summary.Destination != 3 {
		t.Fatal(summary, err)
	}
	events(t, c, true, 1)
	if _, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "previously verified") {
		t.Fatal("undetected drift", err)
	}
}

func TestCheckpointLock(t *testing.T) {
	c := testConfig(t)
	j, err := openJournal(c)
	if err != nil {
		t.Fatal(err)
	}
	c.Resume = true
	if _, err := openJournal(c); err == nil {
		t.Error("allowed concurrent owners")
	}
	j.close()
	if err := os.WriteFile(c.StatePath, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := openJournal(c); err == nil {
		t.Error("allowed malformed checkpoint")
	}
}
