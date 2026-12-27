package cluster

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

const vlNumericExpr = "sum(n) as s, avg(n) as a, min(n) as l, max(n) as h"

// Values observed in plain v5 frames between a v1.57.0 frontend and
// storage. The inner tag of an extremum survives even when its text is empty.
func TestVictoriaReadStatsNumericWire(t *testing.T) {
	const (
		nan   = "\x7f\xf8\x00\x00\x00\x00\x00\x01"
		zero  = "\x00\x00\x00\x00\x00\x00\x00\x00"
		total = "\x40\x1f\x00\x00\x00\x00\x00\x00" // 7.75
	)
	for _, tc := range []struct {
		input               []string
		sum, avg, low, high string
	}{
		{nil, nan, zero + "\x00", "\x00", "\x00"},
		{[]string{""}, nan, zero + "\x00", "\x01\x00", "\x01\x00"},
		{[]string{"hello"}, nan, zero + "\x00", "\x01\x05hello", "\x01\x05hello"},
		{[]string{"0"}, zero, zero + "\x01", "\x01\x010", "\x01\x010"},
		{[]string{"-2.25", "10"}, total, total + "\x02", "\x01\x05-2.25", "\x01\x0210"},
		{[]string{"-2.25", "10", "hello", "", "0"}, total, total + "\x03", "\x01\x00", "\x01\x05hello"},
	} {
		q := vlStatsRequest(t, vlNumericExpr)
		data, err := q.run(t.Context(), func(_ context.Context, _ logdata.Tenant, _ store.ScanOptions, visit func([]logdata.Row) error) error {
			for _, v := range tc.input {
				r := vlStatsRow(q)
				if v != "" {
					r.Fields["n"] = v
				}
				if err := visit([]logdata.Row{r}); err != nil {
					return err
				}
			}
			return nil
		})
		block := vlConstant([]byte{0, 1, 4}, "s", tc.sum)
		block = vlConstant(block, "a", tc.avg)
		block = vlConstant(block, "l", tc.low)
		block = vlConstant(block, "h", tc.high)
		want := append(binary.BigEndian.AppendUint64(nil, uint64(len(block))), block...)
		if err != nil || !bytes.HasPrefix(data, want) {
			t.Errorf("%q: got %.90x, %v, want %x", tc.input, data, err, want)
		}
	}
}

func TestVictoriaReadStatsNumericAdmission(t *testing.T) {
	for _, bad := range []string{
		"avg(*) as a", "max(n*) as m", "min() as m", "sum(n, b) as a",
		"sum(_time) as s", `min("_stream") as m`, "avg(_stream_id) as a",
		"sum(n) as s, avg(n) as s", `by (host) sum(n) as "host"`,
		"sum(n) as s, quantile(0.5, n) as q", "avg(n) as a, median(n) as m",
		"sum(n) if (host:=red or host:=blue) as s", "avg(n) if () as a",
		"min(n) as m | fields m", "rate_sum(n) as r", "stddev(n) as s",
	} {
		if (&vlRead{op: "query"}).compile(t.Context(), vlTestWindow+" | stats_remote "+bad, 1) {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestVictoriaReadStatsNumericFailures(t *testing.T) {
	for _, bad := range []string{"1ms", "1e2", "01", "-0", "+1", "2.", "Inf", "-Inf", "0x12", " 1 ", "1_234", "1234567890123456", strings.Repeat("a", 1025), "2.50", "0.3"} {
		q := vlStatsRequest(t, "by (host) count(*) as c, "+vlNumericExpr)
		data, err := q.run(t.Context(), func(_ context.Context, _ logdata.Tenant, _ store.ScanOptions, visit func([]logdata.Row) error) error {
			for _, v := range []string{"-1.5", bad} {
				r := vlStatsRow(q)
				r.Fields["n"] = v
				if err := visit([]logdata.Row{r}); err != nil {
					return err
				}
			}
			return nil
		})
		if !errors.Is(err, errVLReadData) || len(data) != 0 {
			t.Errorf("input %.30q: got %d bytes, %v", bad, len(data), err)
		}
	}
	// Cancel after a value has been observed, during reduction rather than scan.
	q := vlStatsRequest(t, "by (host) "+vlNumericExpr)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	q.stats.metrics[1].match = func(logdata.Row) bool { cancel(); return true }
	data, err := q.run(ctx, func(_ context.Context, _ logdata.Tenant, _ store.ScanOptions, visit func([]logdata.Row) error) error {
		r := vlStatsRow(q)
		r.Fields["n"] = "4.5"
		return visit([]logdata.Row{r})
	})
	if !errors.Is(err, context.Canceled) || len(data) != 0 {
		t.Errorf("cancellation: got %d bytes, %v", len(data), err)
	}
}
