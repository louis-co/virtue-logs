package collector

import (
	"bytes"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func TestMirrorConflictRestart(t *testing.T) {
	q, a, b, begin := mirrorQueue(t, 1, 0)
	state, err := q.mirrorStep(begin, begin.Targets)
	if err != nil {
		t.Fatal(err)
	}
	tenant := logdata.Tenant{Account: 7, Project: 9}
	row := testRow("private-line", "edge")
	row.Fields["host"] = "checkout"
	good := testRow("valid", "edge")
	for range 2 {
		if err := q.Write(t.Context(), tenant, []logdata.Row{good, row}); !errors.Is(err, ingest.ErrStreamConflict) {
			t.Fatal("expected refusal", err)
		}
		delete(row.Fields, "host")
	}
	release := begin
	release.ID, release.Action, release.HoldMillis = state.ID, "release", 0
	if _, err := q.mirrorStep(release, release.Targets); err == nil {
		t.Fatal("conflict did not cancel hold")
	}
	if q.Ready() || a.requests.Load() != 0 || b.requests.Load() != 0 {
		t.Fatal("refused batch reached a receiver or left relay ready")
	}
	if info, err := os.Stat(filepath.Join(q.mirrorDir, labelConflictMarker)); err != nil || info.Size() != 0 || info.Mode().Perm()&0077 != 0 {
		t.Fatal("expected private empty marker", info, err)
	}
	if err := stopQueue(q); err != nil {
		t.Fatal(err)
	}
	first, second := a.destination(), b.destination()
	first.URL += "/insert/native"
	second.URL += "/insert/multitenant/native"
	reopened, err := (RelayOptions{MirrorKey: Secret{Env: "OV_QUEUE_CONTROL"}}).Open(Config{Dir: q.dir, Destinations: []Destination{first, second}, Queues: 1}, Auth{})
	if err != nil {
		t.Fatal(err)
	}
	defer stopQueue(reopened)
	if _, err := reopened.mirrorStep(begin, begin.Targets); err == nil || !strings.Contains(err.Error(), "conflicting stream labels") || reopened.Ready() {
		t.Fatal("restart lost refusal", err)
	}
	if err := reopened.Write(t.Context(), tenant, []logdata.Row{good}); err != nil {
		t.Fatal(err)
	}
	drain(t, reopened)
	for _, r := range []*receiver{a, b} {
		if got := r.read(); len(got) != 1 || got[0].tenant != tenant || got[0].row.Fields["_msg"] != "valid" {
			t.Fatal("unrelated delivery failed", got)
		}
	}
}

func TestMirrorConflictMarkerFailure(t *testing.T) {
	q, _, _, _ := mirrorQueue(t, 1, 0)
	original := q.mirrorDir
	// Simulate an unavailable directory without relying on permissions.
	moved := original + "-away"
	if err := os.Rename(original, moved); err != nil {
		t.Fatal(err)
	}
	row := testRow("private", "edge")
	row.Fields["host"] = "checkout"
	reject := func() {
		if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{row}); !errors.Is(err, ingest.ErrStreamConflict) || q.Ready() {
			t.Fatal("expected refusal", err)
		}
	}
	reject()
	if err := q.WaitEmpty(t.Context()); err == nil || !strings.Contains(err.Error(), "marker") {
		t.Fatal("missing disk failure", err)
	}
	if err := os.Rename(moved, original); err != nil {
		t.Fatal(err)
	}
	reject()
	drain(t, q)
}

func TestMirrorConflictInputs(t *testing.T) {
	const raw = `{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"edge"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1780315200123456789","body":{"stringValue":"private-line"},"attributes":[{"key":"service.name","value":{"stringValue":"checkout"}}]}]}]}]}`
	var req collector.ExportLogsServiceRequest
	if err := protojson.Unmarshal([]byte(raw), &req); err != nil {
		t.Fatal(err)
	}
	pb, err := proto.Marshal(&req)
	if err != nil {
		t.Fatal(err)
	}
	row := testRow("private-line", "edge")
	row.Fields["host"] = "checkout"
	native, err := ingest.AppendNativeV1(nil, logdata.Tenant{}, row)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path, ct string
		data           []byte
	}{
		{"json", "/v1/logs", "application/json", []byte(raw)},
		{"explicit-selected", "/v1/logs?_stream_fields=service.name", "application/json", []byte(raw)},
		{"explicit-other", "/v1/logs?_stream_fields=zone", "application/json", []byte(raw)},
		{"protobuf", "/insert/opentelemetry/v1/logs", "application/x-protobuf", pb},
		{"native", "/insert/native?version=v1", "application/octet-stream", native},
		{"preserve", "/insert/multitenant/native?version=v1&preserve_stream_labels=1", "application/octet-stream", native},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, a, b, begin := mirrorQueue(t, 1, 0)
			s := &ingest.Server{}
			q.BindIngest(s)
			h, err := Handler(q, s, Auth{})
			if err != nil {
				t.Fatal(err)
			}
			r := httptest.NewRequest(http.MethodPost, tc.path, bytes.NewReader(tc.data))
			r.Header.Set("Content-Type", tc.ct)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != 503 || strings.TrimSpace(w.Body.String()) != ingest.ErrStreamConflict.Error() || w.Header().Get("X-Open-VLogs-Ingested") != "0" || w.Header().Get("X-Open-VLogs-Skipped") != "0" {
				t.Fatalf("unexpected rejection %d %q %v", w.Code, w.Body.String(), w.Header())
			}
			if _, err := q.mirrorStep(begin, begin.Targets); err == nil || q.Ready() {
				t.Fatal("conflict did not invalidate mirror")
			}
			if a.requests.Load() != 0 || b.requests.Load() != 0 {
				t.Fatal("rewritten event escaped")
			}
			report := string((RelayOptions{}).Report(q, s, nil))
			if !strings.Contains(report, "ovagent_mirror_label_conflict 1\n") || strings.Contains(report, "checkout") {
				t.Fatal("missing or unredacted conflict metric")
			}
		})
	}
}
