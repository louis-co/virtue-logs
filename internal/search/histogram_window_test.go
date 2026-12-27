package search

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestChartRangesMatchRows(t *testing.T) {
	db := benchColumnData(t, "service", 8192, 4<<20)
	// Keep one out-of-order batch live beside the ordered parts.
	var batch []logdata.Row
	for i := range 192 {
		ns := fixed.Add(-time.Duration(i*33) * time.Millisecond).UnixNano()
		batch = append(batch, logdata.Row{Time: ns, Fields: map[string]string{"_time": logdata.FormatTime(ns), "_msg": "pending", "_stream": "{}", "_stream_id": logdata.StreamID(customer, "{}"), "level": []string{"error", "info", "warn"}[i%3]}})
	}
	if err := db.Write(t.Context(), customer, batch); err != nil {
		t.Fatal(err)
	}
	build := func(src Source) *http.ServeMux {
		m := http.NewServeMux()
		srv := &Server{Source: src, Now: func() time.Time { return fixed }}
		srv.Register(m)
		return m
	}
	web, rows := build(db), build(originalRows{db})
	for _, field := range []string{"", "level", "service", "_stream_id", "absent", "status"} {
		for _, test := range []struct {
			q, step, offset string
			exact, policy   bool
		}{
			{"*", "937ms", "179ms", true, false},
			{"*", "1s", "-333ms", false, false},
			{"*", "1h", "1ms", true, false},
			{"*", "5ms", "0s", true, false},
			{"level:=info", "311ms", "-1s", true, false},
			{"level:in(error,warn)", "1s", "4s", false, false},
			{"*", "1s", "-500ms", false, true},
		} {
			v := url.Values{"query": {test.q}, "step": {test.step}, "offset": {test.offset}, "fields_limit": {"4"},
				"start": {logdata.FormatTime(fixed.Add(-7986*time.Millisecond + 31*time.Nanosecond).UnixNano())},
				"end":   {logdata.FormatTime(fixed.Add(-23*time.Millisecond + 76*time.Nanosecond).UnixNano())}}
			if field != "" {
				v.Set("field", field)
			}
			if test.exact {
				v.Set("exact_time_range", "1")
			}
			query := func(mux *http.ServeMux) []byte {
				r := httptest.NewRequest(http.MethodPost, "/select/logsql/hits", strings.NewReader(v.Encode()))
				r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				customer.SetHeaders(r.Header)
				if test.policy {
					r = r.WithContext(WithPolicy(r.Context(), Policy{Filters: []string{"level:=info"}, Hidden: []string{"service"}}))
				}
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, r)
				if w.Code != 200 || w.Header().Get("VL-Partial-Response") != "false" {
					t.Fatalf("%v: %d %.500s", v, w.Code, w.Body.Bytes())
				}
				return w.Body.Bytes()
			}
			if got, want := query(web), query(rows); !bytes.Equal(got, want) {
				t.Fatalf("chart differs for %v: %.500s vs %.500s", v, got, want)
			}
		}
	}
	req := Request{Tenant: customer, Now: fixed, Query: "*", MaxBytes: 470}
	p, err := Compile(t.Context(), db, req)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := p.collectHits([]string{"level"}, time.Second, 0); !errors.Is(err, ErrMemory) {
		t.Fatal("ignored chart budget", err)
	}
	req.MaxBytes = 0
	ctx, cancel := context.WithCancel(t.Context())
	p, err = Compile(ctx, db, req)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := p.collectHits([]string{"level"}, time.Second, 0); !errors.Is(err, context.Canceled) {
		t.Fatal("ignored cancellation", err)
	}
}

func TestOrderedBucketBoundaries(t *testing.T) {
	db := benchColumnData(t, "service", 1024, 1<<20)
	checked := 0
	err := db.ScanBlocks(t.Context(), customer, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		s, err := b.SelectTime(0, 0)
		if err != nil {
			return err
		}
		v, err := b.Column("level")
		if err != nil {
			return err
		}
		if !b.Ordered() || v.Codes() == nil {
			t.Fatal("expected sorted dictionary source")
		}
		times := make([]int64, s.Len())
		for i := range times {
			switch {
			case i < s.Len()/4:
				times[i] = math.MinInt64 + int64(i/2)
			case i >= 3*s.Len()/4:
				times[i] = math.MaxInt64 - int64(s.Len()-i-1)/2
			default:
				times[i] = int64(i-s.Len()/2) / 2
			}
		}
		for _, step := range []time.Duration{7, 64, 1001, math.MaxInt64} {
			for _, offset := range []time.Duration{math.MinInt64, -333, 0, 17, math.MaxInt64} {
				for _, selection := range []store.Selection{s, s.Slice(17, s.Len()-63), s.Filter(func(i int) bool { return i%7 != 0 })} {
					makeH := func() *histogram {
						return &histogram{fields: []string{"level"}, step: step, offset: offset, series: map[string]*hitSeries{}, first: math.MaxInt64, last: math.MinInt64, maxBytes: 1 << 24}
					}
					want, got := makeH(), makeH()
					for i := range selection.Len() {
						idx := selection.At(i)
						if err := want.add(want.group(v.At(idx), nil), ql.Bucket(times[idx], step, offset), 1); err != nil {
							return err
						}
					}
					if err := got.orderedBuckets(v, times, selection); err != nil {
						return err
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("range differs, step=%d offset=%d n=%d", step, offset, selection.Len())
					}
					checked++
				}
			}
		}
		return nil
	})
	if err != nil || checked < 60 {
		t.Fatal(err, checked)
	}
}
