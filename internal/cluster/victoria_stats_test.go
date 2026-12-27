package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestVictoriaReadStatsAdmission(t *testing.T) {
	var names, calls []string
	for i := range 17 {
		name := fmt.Sprintf("n%d", i)
		names = append(names, name)
		calls = append(calls, "count(*) as "+name)
	}
	for _, bad := range []string{
		"count(*)", "count() as n", "count(host*) as n", "sum_len(*) as b", "sum_len(_time) as b",
		"sum(*) as s", "count(*) as n, avg(n, m) as mean", "count(*) as n, count(host) as n",
		"count(*) as n limit 1", "count(*) as n | fields n", "count(*) as n | sort by (_time)",
		"by (host) count(*) as host", "by (host, host) count(*) as n", "by (host:2) count(*) as n",
		"by (_time:month) count(*) as n", "by (_time:0) count(*) as n", "by (_time:32d) count(*) as n",
		"by (_time:1s offset 32d) count(*) as n", "by (_time:1s offset) count(*) as n", "by (_time:-1s) count(*) as n",
		"count(*) if (host:in(* | fields host)) as n", "count(*) if (host:=red or host:=blue) as n",
		"count(*) if (_time:5m) as n", "count(*) if (" + strings.Repeat("host:=red ", 16) + ") as n",
		"by (" + strings.Join(names, ", ") + ") count(*) as n", strings.Join(calls, ", "), "count(" + strings.Join(names, ", ") + ") as n",
	} {
		if (&vlRead{op: "query"}).compile(t.Context(), vlTestWindow+" | stats_remote "+bad, 1) {
			t.Fatalf("accepted %q", bad)
		}
	}
	for _, prefix := range []string{"*", vlTestWindow + " | fields host", vlTestWindow + " | sort by (_time)"} {
		if (&vlRead{op: "query"}).compile(t.Context(), prefix+" | stats_remote count(*) as n", 1) {
			t.Fatalf("accepted %q before stats_remote", prefix)
		}
	}
	if (&vlRead{op: "streams"}).compile(t.Context(), vlTestWindow+" | stats_remote count(*) as n", 1) {
		t.Fatal("metadata accepted a remote reduction")
	}
}

func vlStatsRequest(t *testing.T, raw string) *vlRead {
	t.Helper()
	r := vlTestRequest(t, "query", "", map[string]string{"query": vlTestWindow + " | stats_remote " + raw})
	q, err := parseVLRead(t.Context(), r, "query")
	if err != nil {
		t.Fatal(raw, err)
	}
	return q
}

func vlStatsRow(q *vlRead) logdata.Row {
	f := map[string]string{"_time": logdata.FormatTime(q.filter.Start), "_msg": "ok", "host": "red", "_stream": `{host="red"}`}
	f["_stream_id"] = logdata.StreamID(q.tenant, f["_stream"])
	return logdata.Row{Time: q.filter.Start, Fields: f}
}

func TestVictoriaReadStatsWire(t *testing.T) {
	// Uncompressed block bytes observed between two released v1.57.0
	// nodes. A count of 16,665 needs three bytes inside the string.
	for _, tc := range []struct {
		expr  string
		n     int
		block string
	}{
		{`count(*) as "count(*)"`, 16665, "\x00\x01\x01\x08count(*)\x00\x03\x99\x82\x01"},
		{`count(*) as "count(*)"`, 0, "\x00\x01\x01\x08count(*)\x00\x01\x00"},
		{"by (host) count(*) as n", 0, ""},
		{"by (host) count(*) as n", 3, "\x00\x01\x02\x04host\x00\x03red\x01n\x00\x01\x03"},
		{"by (absent, host) count(*) as n", 3, "\x00\x01\x03\x06absent\x00\x00\x04host\x00\x03red\x01n\x00\x01\x03"},
	} {
		q := vlStatsRequest(t, tc.expr)
		data, err := q.run(t.Context(), func(_ context.Context, _ logdata.Tenant, _ store.ScanOptions, visit func([]logdata.Row) error) error {
			return visit(slices.Repeat([]logdata.Row{vlStatsRow(q)}, tc.n))
		})
		if err != nil {
			t.Fatal(err)
		}
		if tc.block != "" {
			want := append(binary.BigEndian.AppendUint64(nil, uint64(len(tc.block))), tc.block...)
			if !bytes.HasPrefix(data, want) {
				t.Fatalf("%s: got %.80x, want %x", tc.expr, data, want)
			}
			data = data[len(want):]
		}
		if len(data) < 9 || binary.BigEndian.Uint64(data) != uint64(len(data)-8) || data[8] != 1 ||
			!bytes.Contains(data, vlConstant(nil, "RowsFound", strconv.Itoa(tc.n))) || !bytes.HasSuffix(data, vlConstant(nil, "QueryCompleteness", "3")) {
			t.Fatalf("bad terminal frame for %s: %x", tc.expr, data)
		}
	}
}

func TestVictoriaReadStatsFailures(t *testing.T) {
	late := errors.New("late failure")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"partial", errVLReadData}, {"late", late}, {"cancel", context.Canceled},
		{"scan", errVLReadLimit}, {"groups", errVLReadLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			q := vlStatsRequest(t, "by (host, id) count(*) as n")
			data, err := q.run(ctx, func(_ context.Context, _ logdata.Tenant, opts store.ScanOptions, visit func([]logdata.Row) error) error {
				row := vlStatsRow(q)
				if err := visit([]logdata.Row{row}); err != nil {
					return err
				}
				switch tc.name {
				case "late":
					return late
				case "cancel":
					cancel()
				case "partial":
					opts.Stats.Partial = true
				case "scan":
					return visit(slices.Repeat([]logdata.Row{row}, vlReadRows))
				case "groups":
					rows := make([]logdata.Row, 11000)
					for i := range rows {
						rows[i] = vlStatsRow(q)
						rows[i].Fields["id"] = strconv.Itoa(i)
					}
					return visit(rows)
				}
				return nil
			})
			if !errors.Is(err, tc.want) || len(data) != 0 {
				t.Fatalf("got %d bytes, %v, want %v", len(data), err, tc.want)
			}
		})
	}
}

func TestVictoriaReadStatsBuckets(t *testing.T) {
	for _, group := range []string{"_time:1s offset 300ms", "_time:1000000000 offset 300000000", "_time:1s offset -700ms"} {
		q := vlStatsRequest(t, "by ("+group+", host) count(*) as n, count(*) if (host:=blue) as blue, rate() as r, sum_len(_msg) as b")
		data, err := q.run(t.Context(), func(_ context.Context, _ logdata.Tenant, _ store.ScanOptions, visit func([]logdata.Row) error) error {
			for _, delta := range []int64{699999999, 700000000, 700000000} {
				row := vlStatsRow(q)
				row.Time += delta
				row.Fields["_time"] = logdata.FormatTime(row.Time)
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
		for i, stamp := range []string{"2026-09-30T23:59:59.7Z", "2026-10-01T00:00:00.7Z"} {
			n := byte(i + 1)
			want = vlConstant(append(want, 0, 1, 6), "_time", stamp)
			want = vlConstant(want, "host", "red")
			want = vlConstant(want, "n", string([]byte{n}))
			want = vlConstant(want, "blue", "\x00")
			want = vlConstant(want, "r", string([]byte{n}))
			want = vlConstant(want, "b", string([]byte{2 * n}))
		}
		if !bytes.HasPrefix(data, append(binary.BigEndian.AppendUint64(nil, uint64(len(want))), want...)) {
			t.Fatalf("%s: wrong bucket labels or counters: %.180q", group, data)
		}
	}
}
