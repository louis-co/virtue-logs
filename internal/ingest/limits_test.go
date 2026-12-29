package ingest

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

func TestSmallCommitWaitsForSink(t *testing.T) {
	for _, fail := range []bool{false, true} {
		s := &Server{}
		s.EnableSmallCommits()
		if err := s.gate.Enter(t.Context(), 1, time.Second); err != nil {
			t.Fatal(err)
		}
		s.gate.Leave()
		started, finish := make(chan struct{}), make(chan struct{})
		s.Write = func(context.Context, logdata.Tenant, []logdata.Row) error {
			close(started)
			<-finish
			if fail {
				return errors.New("WAL sync failed")
			}
			return nil
		}
		mux := http.NewServeMux()
		s.RegisterJSON(mux)
		w := httptest.NewRecorder()
		w.Code = 0 // Distinguish an unwritten recorder from a premature 200.
		done := make(chan struct{})
		go func() {
			defer close(done)
			mux.ServeHTTP(w, httptest.NewRequest("POST", "/insert/jsonline", strings.NewReader(`{"_msg":"pending"}`)))
		}()
		select {
		case <-started:
		case <-done:
			t.Fatal("returned without writing")
		case <-time.After(5 * time.Second):
			close(finish)
			t.Fatal("write never started")
		}
		if n, capacity := s.SmallCommits(); n != 1 || capacity != 32 || s.Queue().Active != 0 {
			t.Error("expected final write to hold only a commit slot")
		}
		if w.Code != 0 || w.Header().Get("X-Open-VLogs-Ingested") != "" {
			t.Error("responded before commit")
		}
		close(finish)
		<-done
		want, accepted := 200, "1"
		if fail {
			want, accepted = 503, "0"
		}
		if w.Result().StatusCode != want || w.Header().Get("X-Open-VLogs-Ingested") != accepted {
			t.Fatal(w.Code, w.Header())
		}
		if n, _ := s.SmallCommits(); n != 0 || s.Queue().Active != 0 {
			t.Fatal("leaked admission slot")
		}
	}
}

func TestSmallCommitFallback(t *testing.T) {
	for _, tc := range []string{"full", "explicit", "large", "chunked", "compressed", "no local sink"} {
		t.Run(tc, func(t *testing.T) {
			s := &Server{}
			if tc == "explicit" {
				s.MaxConcurrent = 1
			}
			if tc != "no local sink" {
				s.EnableSmallCommits()
			}
			if tc == "full" {
				for range cap(s.smallCommits) {
					s.smallCommits <- struct{}{}
				}
			}
			if err := s.gate.Enter(t.Context(), 1, time.Second); err != nil {
				t.Fatal(err)
			}
			s.gate.Leave()
			before, _ := s.SmallCommits()
			s.Write = func(context.Context, logdata.Tenant, []logdata.Row) error {
				if s.Queue().Active != 1 {
					t.Error("lost original admission slot")
				}
				return nil
			}
			body := `{"_msg":"hello"}`
			if tc == "large" {
				body += strings.Repeat(" ", 4096)
			}
			if tc == "compressed" {
				var buf bytes.Buffer
				z := gzip.NewWriter(&buf)
				if _, err := z.Write([]byte(body)); err != nil {
					t.Fatal(err)
				}
				if err := z.Close(); err != nil {
					t.Fatal(err)
				}
				body = buf.String()
			}
			r := httptest.NewRequest("POST", "/insert/jsonline", strings.NewReader(body))
			if tc == "chunked" {
				r.ContentLength = -1
			}
			if tc == "compressed" {
				r.Header.Set("Content-Encoding", "gzip")
			}
			w := httptest.NewRecorder()
			s.HTTP("jsonline", jsonLines)(w, r)
			if n, _ := s.SmallCommits(); n != before || s.Queue().Active != 0 || w.Code != 200 {
				t.Fatal("unexpected admission or status", n, s.Queue(), w.Code)
			}
		})
	}
}

func TestSmallCommitBackpressure(t *testing.T) {
	// Force only two parser slots, independent of the host CPU count.
	s := &Server{MaxQueueDuration: 50 * time.Millisecond}
	s.EnableSmallCommits()
	if err := s.gate.Enter(t.Context(), 2, time.Second); err != nil {
		t.Fatal(err)
	}
	s.gate.Leave()
	started := make(chan struct{}, 35)
	finish := make(chan struct{})
	s.Write = func(context.Context, logdata.Tenant, []logdata.Row) error {
		started <- struct{}{}
		<-finish
		return nil
	}
	h := s.HTTP("jsonline", jsonLines)
	var wg sync.WaitGroup
	defer func() {
		close(finish)
		wg.Wait()
		if n, _ := s.SmallCommits(); n != 0 || s.Queue().Active != 0 {
			t.Error("leaked slots")
		}
	}()
	for range 34 {
		wg.Go(func() {
			w := httptest.NewRecorder()
			h(w, httptest.NewRequest("POST", "/insert/jsonline", strings.NewReader(`{"_msg":"pending"}`)))
			if w.Code != 200 {
				t.Errorf("admitted write returned %d", w.Code)
			}
		})
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("write failed to reach sink")
		}
	}
	if n, _ := s.SmallCommits(); n != 32 || s.Queue().Active != 2 {
		t.Fatal("wrong slot usage", n, s.Queue())
	}
	w := httptest.NewRecorder()
	h(w, httptest.NewRequest("POST", "/insert/jsonline", untouched{t}))
	if w.Code != 429 {
		t.Fatal("expected backpressure", w.Code)
	}
}
