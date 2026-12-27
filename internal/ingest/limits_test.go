package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type untouched struct{ t *testing.T }

func (u untouched) Read([]byte) (int, error) { u.t.Fatal("body read before admission"); return 0, nil }

func TestBoundHTTPAndGRPCInserts(t *testing.T) {
	s := &Server{MaxConcurrent: 1, MaxQueueDuration: 10 * time.Millisecond, Write: func(context.Context, logdata.Tenant, []logdata.Row) error { return nil }}
	mux := http.NewServeMux()
	s.RegisterJSON(mux)
	if err := s.enter(t.Context()); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", "/insert/jsonline", untouched{t}))
	if w.Code != 429 || w.Header().Get("Retry-After") == "" {
		t.Fatal(w.Code, w.Header())
	}
	svc := otlpLogsService{server: s}
	_, err := svc.Export(t.Context(), &collector.ExportLogsServiceRequest{})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatal(err)
	}
	s.gate.Leave()
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, httptest.NewRequest("POST", "/insert/jsonline", strings.NewReader("{\"_msg\":\"admitted\"}")))
	if w.Code != 200 || w.Header().Get("X-Open-VLogs-Ingested") != "1" {
		t.Fatal(w.Code, w.Header())
	}
	if st := s.Queue(); st.Active != 0 || st.Waiting != 0 || st.Timeouts != 2 {
		t.Fatal(st)
	}
	metrics := s.Metrics()["jsonline"]
	if metrics.Bytes == 0 || metrics.Ingested != 1 {
		t.Fatal(metrics)
	}
}
