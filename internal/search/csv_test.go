package search

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestCSVStageBudget(t *testing.T) {
	f := setup(t)
	f.srv.MaxMemory = 1024
	const query = "* | generate_sequence 10000"
	var want strings.Builder
	want.WriteString("missing,_msg\n")
	for i := range 10000 {
		fmt.Fprintf(&want, ",%d\n", i)
	}
	for _, framed := range []string{"0", "1"} {
		v := url.Values{"query": {query + " | fields missing,_msg"}, "format": {"csv"}, "stream_framing": {framed}}
		w := f.request(t, "query", v)
		got := w.Body.Bytes()
		if framed == "1" {
			var complete bool
			if got, complete = unframe(got); !complete {
				t.Fatal("missing completion frame")
			}
		}
		if w.Code != 200 || string(got) != want.String() || w.Result().Trailer.Get("X-Open-VLogs-Error") != "" {
			t.Fatalf("framed=%s: HTTP %d %.150q", framed, w.Code, got)
		}
	}
	// Wildcards and post-projection transforms still need the observed
	// schema. An explicit sort still needs to retain its own input.
	for _, suffix := range []string{" | fields _m*", " | fields _msg | rename _msg as msg", " | fields _msg | sort by (_msg)"} {
		w := f.request(t, "query", url.Values{"query": {query + suffix}, "format": {"csv"}})
		if w.Code != 422 || !strings.Contains(w.Body.String(), ErrMemory.Error()) || w.Header().Get("Content-Disposition") != "" {
			t.Errorf("%s: HTTP %d %.150q", suffix, w.Code, w.Body.String())
		}
	}
	if got := f.srv.Totals.MemoryRejected.Load(); got != 3 {
		t.Errorf("memory rejections = %d", got)
	}
}

type csvSource struct {
	Source
	scan func(store.ScanOptions, func([]ql.Row) error) error
}

func (s csvSource) Scan(_ context.Context, _ logdata.Tenant, o store.ScanOptions, emit func([]ql.Row) error) error {
	return s.scan(o, emit)
}

func TestCSVSingleScan(t *testing.T) {
	for _, tc := range []struct {
		query, want string
		stream      bool
	}{
		{"* | fields z,a", "z,a\n雪,\n,2\n", true},
		{"* | keep z,a | filter * | head 2", "z,a\n雪,\n,2\n", true},
		{"* | fields *", "a,z\n,雪\n2,\n", false},
		{"* | fields z,a | rename a as b", "b,z\n,雪\n2,\n", false},
	} {
		t.Run(tc.query, func(t *testing.T) {
			w := httptest.NewRecorder()
			scans := 0
			src := csvSource{scan: func(o store.ScanOptions, emit func([]ql.Row) error) error {
				scans++
				o.Stats.RowsRead++
				if err := emit([]ql.Row{{Fields: map[string]string{"z": "雪"}}}); err != nil {
					return err
				}
				if (w.Body.Len() > 0) != tc.stream {
					t.Fatalf("unexpected output before second batch: %q", w.Body.String())
				}
				o.Stats.RowsRead++
				return emit([]ql.Row{{Fields: map[string]string{"a": "2"}}})
			}}
			s := Server{Source: src}
			r := httptest.NewRequest("GET", "/select/logsql/query?format=csv&query="+url.QueryEscape(tc.query), nil)
			s.serve(w, r, "query")
			if scans != 1 || s.Totals.RowsRead.Load() != 2 || s.Totals.RowsFound.Load() != 2 || w.Code != 200 || w.Body.String() != tc.want {
				t.Fatalf("scans=%d read=%d found=%d HTTP %d %q", scans, s.Totals.RowsRead.Load(), s.Totals.RowsFound.Load(), w.Code, w.Body.String())
			}
		})
	}
}

func TestCSVScopedProjection(t *testing.T) {
	f := setup(t)
	v := url.Values{"format": {"csv"}, "query": {"* | fields trace,app,secret,_msg"}, "extra_filters": {"level:=error"}, "hidden_fields_filters": {"secret"}}
	req := httptest.NewRequest("GET", "/select/logsql/query?"+v.Encode(), nil)
	customer.SetHeaders(req.Header)
	req = req.WithContext(WithPolicy(req.Context(), Policy{Filters: []string{"trace:=t1"}, Hidden: []string{"trace"}}))
	w := httptest.NewRecorder()
	f.mux.ServeHTTP(w, req)
	if w.Code != 200 || w.Header().Get("X-Open-VLogs-Query-Scope") != "restricted" || w.Body.String() != "trace,app,secret,_msg\n,cart,,payment error order 81\n" {
		t.Fatalf("HTTP %d %v %q", w.Code, w.Header(), w.Body.String())
	}
}

func TestCSVLateFailure(t *testing.T) {
	f := setup(t)
	f.srv.AllowPartial = true
	for _, framed := range []string{"0", "1"} {
		for _, partial := range []bool{false, true} {
			t.Run(fmt.Sprintf("framed=%s/partial=%t", framed, partial), func(t *testing.T) {
				f.srv.Source = lateFailure{f.db, partial}
				// Read to EOF over a real HTTP connection so the error must be
				// declared as a trailer before the first batch is sent.
				server := httptest.NewServer(f.mux)
				defer server.Close()
				v := url.Values{"format": {"csv"}, "query": {"* | fields _msg"}, "stream_framing": {framed}, "allow_partial_response": {framed}}
				req, err := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/select/logsql/query?"+v.Encode(), nil)
				if err != nil {
					t.Fatal(err)
				}
				customer.SetHeaders(req.Header)
				res, err := server.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				got, err := io.ReadAll(res.Body)
				if err != nil {
					t.Fatal(err)
				}
				if framed == "1" {
					var complete bool
					if got, complete = unframe(got); complete {
						t.Fatal("completed a failed download")
					}
				}
				if res.StatusCode != 200 || !bytes.HasPrefix(got, []byte("_msg\nstart order 81\n")) || bytes.Contains(got, []byte("disconnected")) || res.Trailer.Get("X-Open-VLogs-Error") == "" {
					t.Fatalf("framed=%s partial=%t: HTTP %d %.200q %v", framed, partial, res.StatusCode, got, res.Trailer)
				}
			})
		}
	}
	if f.srv.Totals.Partial.Load() != 2 || f.srv.Failed.Load() != 4 {
		t.Fatal("incorrect partial or failed query count")
	}
}

func TestCSVLenientPartialHeader(t *testing.T) {
	f := setup(t)
	f.srv.Source = csvSource{scan: func(o store.ScanOptions, emit func([]ql.Row) error) error {
		if !o.AllowPartial {
			t.Fatal("expected a lenient scan")
		}
		if err := emit([]ql.Row{{Fields: map[string]string{"a": "value"}}}); err != nil {
			return err
		}
		o.Stats.Partial = true
		return nil
	}}
	w := f.request(t, "query", url.Values{"format": {"csv"}, "query": {"options(allow_partial_response=true) * | fields a"}})
	if w.Code != 200 || w.Result().Header.Get("VL-Partial-Response") != "true" || w.Body.String() != "a\nvalue\n" {
		t.Fatalf("HTTP %d %v %q", w.Code, w.Result().Header, w.Body.String())
	}
}

func TestCSVStartupError(t *testing.T) {
	f := setup(t)
	f.srv.Source = csvSource{scan: func(store.ScanOptions, func([]ql.Row) error) error { return ErrMemory }}
	// A header larger than encoding/csv's buffer must not leak before
	// startup errors have been checked.
	q := "* | fields " + strings.Repeat("x", 3000) + "," + strings.Repeat("y", 3000)
	w := f.request(t, "query", url.Values{"format": {"csv"}, "query": {q}, "stream_framing": {"1"}})
	if w.Code != 422 || w.Header().Get("X-Open-VLogs-Framing") != "" || w.Body.String() != ErrMemory.Error()+"\n" {
		t.Fatalf("HTTP %d %v %.150q", w.Code, w.Header(), w.Body.String())
	}
}

func TestCSVWriterStopsScan(t *testing.T) {
	for _, failure := range []error{context.Canceled, io.ErrClosedPipe, io.ErrShortWrite} {
		t.Run(failure.Error(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			p, err := Compile(ctx, nil, Request{Query: "* | generate_sequence 10000 | fields _msg", MaxBytes: 1024})
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			err = serveCSV(ndjsonSink(func(b []byte) (int, error) {
				calls++
				switch failure {
				case context.Canceled:
					cancel()
					return len(b), nil
				case io.ErrShortWrite:
					return len(b) - 1, nil
				default:
					return 0, failure
				}
			}), p)
			if calls != 1 || !errors.Is(err, failure) {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestCSVCancelInsideRecord(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	src := csvSource{scan: func(_ store.ScanOptions, emit func([]ql.Row) error) error {
		return emit([]ql.Row{{Fields: map[string]string{"text": strings.Repeat("雪,\n", 10000)}}})
	}}
	p, err := Compile(ctx, src, Request{Query: "* | fields text"})
	if err != nil {
		t.Fatal(err)
	}
	writes := 0
	err = serveCSV(ndjsonSink(func(b []byte) (int, error) {
		writes++
		cancel()
		return len(b), nil
	}), p)
	if writes != 1 || !errors.Is(err, context.Canceled) {
		t.Fatalf("writes=%d err=%v", writes, err)
	}
}

func TestCSVCanceledDownload(t *testing.T) {
	f := setup(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.srv.Source = csvSource{scan: func(_ store.ScanOptions, emit func([]ql.Row) error) error {
		if err := emit([]ql.Row{{Fields: map[string]string{"a": "value"}}}); err != nil {
			return err
		}
		cancel()
		return nil
	}}
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/select/logsql/query?query="+url.QueryEscape("* | fields a")+"&format=csv&stream_framing=1", nil)
	w := httptest.NewRecorder()
	f.mux.ServeHTTP(w, r)
	if body, ok := unframe(w.Body.Bytes()); ok || string(body) != "a\nvalue\n" || f.srv.Failed.Load() != 1 || w.Result().Trailer.Get("X-Open-VLogs-Error") == "" {
		t.Fatalf("completed=%t body=%q failures=%d trailer=%v", ok, body, f.srv.Failed.Load(), w.Result().Trailer)
	}
}
