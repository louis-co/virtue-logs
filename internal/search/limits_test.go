package search

import (
	"bytes"
	"log"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestQueryBudget(t *testing.T) {
	f := setup(t)
	f.srv.MaxQueryLen = 8
	for key, values := range map[string][]string{"query": {"123456789"}, "extra_filters": {"f:aa", "f:bbb"}, "extra_stream_filters": {"{a=\"aaa\"}"}} {
		v := url.Values{"query": {"*"}}
		v[key] = values
		r := f.request(t, "query", v)
		if r.Code != 400 || !strings.Contains(r.Body.String(), "maxQueryLen") {
			t.Fatal(key, r.Code, r.Body.String())
		}
	}
	if f.srv.Failed.Load() != 3 {
		t.Fatal(f.srv.Failed.Load())
	}
	f.srv.MaxConcurrent = 1
	f.srv.MaxQueueDuration = 10 * time.Millisecond
	if err := f.srv.enter(t.Context()); err != nil {
		t.Fatal(err)
	}
	r := f.request(t, "query", url.Values{"query": {"*"}})
	if r.Code != 429 || r.Header().Get("Retry-After") == "" {
		t.Fatal(r.Code)
	}
	f.srv.gate.Leave()
	if s := f.srv.Queue(); s.Waiting != 0 || s.Timeouts != 1 {
		t.Fatal(s)
	}
	f.srv.LogSlowDuration = time.Nanosecond
	var buf bytes.Buffer
	old := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(old)
	r = f.request(t, "query", url.Values{"query": {"payment"}})
	if r.Code != 200 || f.srv.Totals.Slow.Load() != 1 || f.srv.Totals.RowsRead.Load() == 0 || f.srv.Totals.RowsFound.Load() != 1 || f.srv.Totals.BytesRead.Load() == 0 ||
		!strings.Contains(buf.String(), "slow query") || strings.Contains(buf.String(), "payment") {
		t.Fatal(r.Code, buf.String())
	}
	for query, want := range map[string]int{"*": 7, "options(parallel_readers=1) *": 1, "options(concurrency=2) *": 2} {
		p, err := Compile(t.Context(), f.db, Request{Query: query, DefaultParallelReaders: 7})
		if err != nil || p.Scan.Parallelism != want {
			t.Fatalf("%q: %v, plan %+v", query, err, p)
		}
	}
}
