package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestVictoriaReadRowsAdmission(t *testing.T) {
	var keys []string
	for i := range 17 {
		keys = append(keys, "k"+strconv.Itoa(i))
	}
	for _, bad := range []string{
		"sort", "sort by ()", "sort by (*)", "sort by (a, a)", "sort by (a desc, \"a\")",
		"sort by (_stream)", "sort by (_stream_id)", "sort by (n asc)", "sort by (n desc desc)",
		"sort by (a, b) offset 2", "sort by (n) limit 0", "sort by (n) limit -1", "sort by (n) limit 01",
		"sort by (n) limit 1000000000", "sort by (n) partition by (host)", "sort by (n) | sort by (host)",
		"sort by (n) | limit 1", "sort by (" + strings.Join(keys, ", ") + ")", "fields host | sort by (n)",
		"sort by (n) | uniq by (host)", "uniq by (n) | fields n", "uniq by (n) | sort by (n)",
		"uniq by (n) limit 2", "uniq by (host) with hits limit 10", "uniq by (n desc)", "uniq by (*)",
		"uniq by (hits) with hits", "uniq by (a, a)", "uniq by (a, b:10)", "fields host | uniq by (n)",
		"uniq by (host:in(* | fields host))", "uniq by (n) with hits | stats_remote count(*) as n",
		"top 3 by (host)", "stats by (n) count(*) as count", "stats by (n) count(*) as hits limit 10",
		"stats by (hits) count(*) as hits", "stats by (n) count(n) as hits", "stats by (n) sum(n) as hits",
		"stats by (n) count(*) as hits | fields n", "stats by (n) count(*) as hits, count(*) as other",
	} {
		if (&vlRead{op: "query"}).compile(t.Context(), vlTestWindow+" | "+bad, 1) {
			t.Errorf("admitted %q", bad)
		}
	}
	for _, stage := range []string{"sort by (host, n desc) limit 1", "uniq by (n) with hits", "stats by (host) count(*) as hits"} {
		query := vlTestWindow + " | " + stage
		if (&vlRead{op: "streams"}).compile(t.Context(), query, 1) {
			t.Errorf("metadata accepted %q", query)
		}
		for _, changes := range []map[string]string{
			{"allow_partial_response": "true"}, {"hidden_fields_filters": "[]"}, {"duplicate:query": query},
		} {
			changes["query"] = query
			if _, err := parseVLRead(t.Context(), vlTestRequest(t, "query", "", changes), "query"); err == nil {
				t.Errorf("accepted %v", changes)
			}
		}
	}
}

func vlRowsRequest(t *testing.T, stage string) *vlRead {
	t.Helper()
	r := vlTestRequest(t, "query", "", map[string]string{"query": vlTestWindow + " | " + stage})
	q, err := parseVLRead(t.Context(), r, "query")
	if err != nil {
		t.Fatal(stage, err)
	}
	return q
}

func TestVictoriaReadRowsWire(t *testing.T) {
	// The frontend sorts again. Check storage ordering, projection and
	// truncation independently, including the empty key and decimal hits.
	values := []string{"a-2", "a2", "a10", "a", "a0", "a b", "10", "-2", "2", "-10", "-2.5", "", "-2"}
	ordered := []string{"", "-10", "-2.5", "-2", "-2", "2", "10", "a", "a0", "a2", "a10", "a b", "a-2"}
	for _, tc := range []struct {
		stage string
		want  []string
		hits  bool
	}{
		{"sort by (n) | fields n", ordered, false},
		{"fields n | sort by (n desc) limit 5", []string{"a-2", "a b", "a10", "a2", "a0"}, false},
		{"fields n | sort by (n desc) desc limit 4", ordered[:4], false},
		{"uniq by (n)", slices.Compact(slices.Clone(ordered)), false},
		{"uniq by (n) with hits", slices.Compact(slices.Clone(ordered)), true},
		{"stats by (n) count(*) as hits", slices.Compact(slices.Clone(ordered)), true},
	} {
		q := vlRowsRequest(t, tc.stage)
		data, err := q.run(t.Context(), func(_ context.Context, _ logdata.Tenant, _ store.ScanOptions, visit func([]logdata.Row) error) error {
			for _, v := range values {
				row := vlStatsRow(q)
				if v != "" {
					row.Fields["n"] = v
				}
				if err := visit([]logdata.Row{row}); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		var want []byte
		for _, v := range tc.want {
			if tc.hits {
				want = vlConstant(append(want, 0, 1, 2), "n", v)
				count := "1"
				if v == "-2" {
					count = "2"
				}
				want = vlConstant(want, "hits", count)
			} else {
				want = vlConstant(append(want, 0, 1, 1), "n", v)
			}
		}
		want = append(binary.BigEndian.AppendUint64(nil, uint64(len(want))), want...)
		if !bytes.HasPrefix(data, want) || !bytes.Contains(data, vlConstant(nil, "RowsFound", "13")) {
			t.Errorf("%s: got %.300q, want %q", tc.stage, data, want)
		}
	}
}

func TestVictoriaReadRowsFailures(t *testing.T) {
	for _, v := range []string{"+2", "-0", "0.3", "1.38", "1.0", "1e2", "2ms", "09", "a02", "a2b", "NaN", "Inf", "-Infinity", "1000000000000000", strings.Repeat("x", 1025)} {
		if _, err := parseVLRowValue(v); !errors.Is(err, errVLReadData) {
			t.Errorf("accepted %.50q", v)
		}
	}
	late := errors.New("late failure")
	for _, stage := range []string{"sort by (n) limit 1", "uniq by (n) with hits", "stats by (n) count(*) as hits"} {
		q := vlRowsRequest(t, stage)
		for _, want := range []error{late, context.Canceled, errVLReadLimit, errVLReadData} {
			ctx, cancel := context.WithCancel(t.Context())
			data, err := q.run(ctx, func(_ context.Context, _ logdata.Tenant, opts store.ScanOptions, visit func([]logdata.Row) error) error {
				row := vlStatsRow(q)
				if err := visit([]logdata.Row{row}); err != nil {
					return err
				}
				switch want {
				case late:
					return late
				case context.Canceled:
					cancel()
				case errVLReadLimit:
					return visit(slices.Repeat([]logdata.Row{row}, vlReadRows))
				case errVLReadData:
					opts.Stats.Partial = true
				}
				return nil
			})
			cancel()
			if !errors.Is(err, want) || len(data) != 0 {
				t.Fatalf("%s: got %d bytes, %v, want %v", stage, len(data), err, want)
			}
		}
	}
}
