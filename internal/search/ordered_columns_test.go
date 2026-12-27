package search

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func orderedFixture(t testing.TB, cache int64) *store.DB {
	t.Helper()
	db, err := store.Open(t.TempDir(), store.Options{Now: func() time.Time { return fixed }, DisableBackground: true, CacheBytes: cache, CacheMisses: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	// Multiple parts overlap on the same exact nanosecond. Include a
	// constant-time part and unordered live writes larger than one page.
	for part, n := range []int{810, 331, 698, 1179} {
		rows := make([]ql.Row, n)
		for j := range rows {
			i := (j*31 + part) % n
			delta := []int{8, i % 17, (i*3)%31 - 8, (i*7)%29 - 5}[part]
			ns := fixed.Add(-time.Minute + time.Duration(delta)*time.Nanosecond).UnixNano()
			app := []string{"auth", "gateway", "catalog"}[(i+part)%3]
			stream := `{app="` + app + `"}`
			f := map[string]string{"_time": logdata.FormatTime(ns), "_msg": fmt.Sprintf("event %d", j), "_stream": stream,
				"_stream_id": logdata.StreamID(customer, stream), "app": app, "id": fmt.Sprintf("%d-%d", part, j),
				"cost": strconv.Itoa((i * 17) % 331), "token": "private",
				"mixed": []string{"-3", "1000ms", "1s", "25", "a10", "a1", "192.0.2.1", "9.5", "9223372036854775809"}[i%9]}
			if i%4 != 0 {
				f["hint"] = "ok"
			}
			if i%11 == 0 {
				f["existing"] = "source"
			}
			if i%13 == 0 {
				f["opt.x"] = "value"
			}
			rows[j] = ql.Row{Time: ns, Fields: f}
		}
		if err := db.Write(t.Context(), customer, rows); err != nil {
			t.Fatal(err)
		}
		if part != 3 {
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
	}
	return db
}

func TestOrderedColumnParity(t *testing.T) {
	db := orderedFixture(t, 4<<20)
	for _, tc := range []Request{
		{Query: "* | first 5 (_time) | keep id"},
		{Query: "* | last 5 (_time) | keep id"},
		{Query: "* | first 5 (_time desc) | fields id,_time,_stream_id"},
		{Query: "* | last 5 (_time desc) | keep id,app"},
		{Query: "hint:* | last 31 (_time) | keep id,hint"},
		{Query: "hint:* | first 19 (_time) | offset 3 | head 11 | keep id"},
		{Query: "hint:* | first 31 (_time) | keep id,absent"},
		{Query: "app:=auth | order by (_time) desc | offset 37 | limit 94 | fields id, _msg"},
		{Query: "app:=gateway | sort (_time desc) desc offset 11 limit 63 | keep id"},
		{Query: "* | sort by (_time) desc | limit 517 | keep id,app"},
		{Query: "* | sort by (_time) desc | offset 1300 | limit 300 | keep id,app"},
		{Query: "* | first 120 (_time)", Limit: 17, Offset: 33},
		{Query: "* | last 3 (_time) | keep opt.*,id"},
		{Query: "* | first 4 (_time) | filter hint:* | keep id"},
		{Query: "* | last 15 (_time) rank as existing | keep id,existing"},
		{Query: "* | first 5 (cost desc) | keep id"},
		{Query: "hint:* | last 115 (cost desc) | fields id"},
		{Query: "* | sort (mixed) desc | limit 33 | fields id"},
		{Query: "* | sort (absent) desc limit 5 | keep id"},
		{Query: "* | first 133 (app)"},
		{Query: "* | last 33 (_stream_id) | keep id,_stream"},
		{Query: "* | first 10 (opt.x) | fields id"},
		{Query: "* | last 4 (mixed)"},
		{Query: "* | first 7 (_time desc,cost,app desc) | fields id"},
		{Query: "* | last 4 (_time) partition by (app) rank as pos | fields id,pos"},
		{Query: "* | sort (cost desc,_time) partition by (hint) limit 11 rank as pos | keep pos,id"},
		{Query: "* | fields _time,id | first 2 (_time)"},
		{Query: "* | stats by (app) count() n | first 2 (n desc,app) | fields app"},
		{Query: "* | last 5 (_time) | fields id", Start: fixed.Add(-time.Minute + 8).UnixNano(), End: fixed.Add(-time.Minute + 9).UnixNano()},
		{Query: "hint:* | first 3 (_time) | keep id,token", Policy: []string{"app:=catalog"}, Hidden: []string{"token"}},
		{Query: "* | last 7 (_time) | keep id,app", ExtraStream: []string{`{"app":"gateway"}`}},
		{Query: "* | sort by (_time) desc | limit 19 | keep id,app", Extra: []string{"app:=auth"}},
		{Query: "options(time_offset=5s) * | first 3 (_time) | fields _time,id"},
		{Query: "(app:=catalog or app:=auth) | last 3 (_time) | fields _time,id"},
		{Query: "* | first 3 (_time) | keep id", Tenant: logdata.Tenant{Account: 32, Project: 19}},
	} {
		t.Run(tc.Query, func(t *testing.T) {
			if tc.Tenant == (logdata.Tenant{}) {
				tc.Tenant = customer
			}
			tc.Now = fixed
			read := func(src Source) ql.Result {
				p, err := Compile(t.Context(), src, tc)
				if err != nil {
					t.Fatal(err)
				}
				res, err := p.Collect()
				if err != nil {
					t.Fatal(err)
				}
				return res
			}
			got, want := read(db), read(originalRows{db})
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("ordered rows differ, got %.450v want %.450v", got, want)
			}
			if len(tc.Hidden) > 0 {
				for _, r := range got.Rows {
					if _, ok := r.Fields["token"]; ok {
						t.Error("redaction bypass")
					}
				}
			}
		})
	}
}

func TestOrderedPageBudgetAndCancellation(t *testing.T) {
	db := orderedFixture(t, -1)
	for _, query := range []string{"* | first 4 (_time) | keep id", "* | last 7 (_time)", "* | first 6 (mixed) | fields id"} {
		req := Request{Tenant: customer, Now: fixed, Query: query, MaxBytes: 100}
		p, err := Compile(t.Context(), db, req)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.Collect(); !errors.Is(err, ErrMemory) {
			t.Fatal("ignored budget", query, err)
		}
		req.MaxBytes = 0
		ctx, cancel := context.WithCancel(t.Context())
		p, err = Compile(ctx, db, req)
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		if _, err = p.Collect(); !errors.Is(err, context.Canceled) {
			t.Fatal("ignored cancellation", query, err)
		}
	}
}

func TestOrderedPageSkipsUnrelatedColumns(t *testing.T) {
	db := benchColumnData(t, "service", 8192, -1)
	read := func(src Source, q string) (ql.Result, store.ScanStats) {
		p, err := Compile(t.Context(), src, Request{Tenant: customer, Now: fixed, Query: q})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := p.Collect()
		if err != nil {
			t.Fatal(err)
		}
		return rows, p.Stats
	}
	for _, query := range []string{
		"service:* | first 10 (_time) | keep service",
		"level:* | last 10 (_time) | fields service",
		"* | sort (_time) desc limit 10 | keep id,_stream_id",
		"* | first 10 (duration_ms desc,service) | keep seq",
	} {
		out, used := read(db, query)
		want, base := read(originalRows{db}, query)
		if !reflect.DeepEqual(out, want) || used.BytesRead*2 >= base.BytesRead || used.ValuesRead >= base.ValuesRead {
			t.Fatalf("%s: column work %+v, reference %+v", query, used, base)
		}
	}
	r, _ := read(db, "* | first 10 (_time) | query_stats")
	if len(r.Rows) != 1 || strings.TrimSpace(r.Rows[0].Fields["RowsFound"]) != "8192" {
		t.Fatal("diagnostic scan was clipped")
	}
}

// The root's key comes from a different part and can have a completely
// different representation from the next block's compact integer column.
func TestOrderedPageAcrossValueTypes(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{Now: func() time.Time { return fixed }, DisableBackground: true, CacheMisses: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	keys := []string{"-230", "00017", "1.25", "5ms", "9007199254740993", "18446744073709551615", "text", ""}
	for part, n := range []int{12, 1201, 601} {
		rows := make([]ql.Row, n)
		for j := range rows {
			ns := fixed.Add(-time.Minute + time.Duration(part*3000+j)*time.Nanosecond).UnixNano()
			f := map[string]string{"_time": logdata.FormatTime(ns), "_msg": "x", "_stream": "{}", "_stream_id": logdata.StreamID(customer, "{}"), "id": fmt.Sprintf("%d-%d", part, j)}
			for idx, k := range keys {
				v := k
				if part != 0 {
					v = strconv.Itoa((j*139 + part) % 289)
				}
				if v != "" {
					f["k"+strconv.Itoa(idx)] = v
				}
			}
			rows[j] = ql.Row{Time: ns, Fields: f}
		}
		if err := db.Write(t.Context(), customer, rows); err != nil {
			t.Fatal(err)
		}
		if err := db.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	compact := false
	err = db.ScanBlocks(t.Context(), customer, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		v, err := b.Column("k2")
		compact = compact || v.Unsigned16() != nil
		return err
	})
	if err != nil || !compact {
		t.Fatal("expected dense integer test block", err)
	}
	for idx := range keys {
		for _, op := range []string{"first", "last"} {
			q := fmt.Sprintf("* | %s 9 (k%d) | fields id,k%d", op, idx, idx)
			read := func(src Source) ql.Result {
				p, err := Compile(t.Context(), src, Request{Tenant: customer, Now: fixed, Query: q})
				if err != nil {
					t.Fatal(err)
				}
				out, err := p.Collect()
				if err != nil {
					t.Fatal(err)
				}
				return out
			}
			if got, want := read(db), read(originalRows{db}); !reflect.DeepEqual(got, want) {
				t.Fatalf("%s: got %v want %v", q, got, want)
			}
		}
	}
}
