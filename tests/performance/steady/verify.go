package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/louis-co/open-vlogs/tests/performance/internal/benchserver"
)

type audit struct {
	Rows       int     `json:"unique_sequences,omitempty"`
	Timestamps int     `json:"unique_timestamps,omitempty"`
	Streams    int     `json:"streams"`
	Buckets    int     `json:"verified_time_buckets"`
	Bucket     string  `json:"bucket_width"`
	FullRows   int     `json:"full_rows_checked"`
	Elapsed    float64 `json:"audit_ms"`
}

// The replay never assumes output order. An exact bit per sequence catches
// duplicates and gaps even where they would cancel in counts and sums.
func checkSequences(r io.Reader, n int) (int, error) {
	seen := make([]uint64, (n+63)/64)
	sc := bufio.NewScanner(r)
	count := 0
	for sc.Scan() {
		line := sc.Bytes()
		var text string
		if v, ok := bytes.CutPrefix(line, []byte(`{"seq":"`)); ok && bytes.HasSuffix(v, []byte(`"}`)) && len(v) > 2 {
			text = string(v[:len(v)-2])
		} else {
			var fields map[string]string
			if err := json.Unmarshal(line, &fields); err != nil {
				return count, err
			}
			if len(fields) != 1 {
				return count, errors.New("unexpected sequence projection")
			}
			text = fields["seq"]
		}
		i, err := strconv.Atoi(text)
		if err != nil || i < 0 || i >= n || strconv.Itoa(i) != text {
			return count, fmt.Errorf("invalid sequence %q", text)
		}
		bit := uint64(1) << (i % 64)
		if seen[i/64]&bit != 0 {
			return count, fmt.Errorf("duplicate sequence %d", i)
		}
		seen[i/64] |= bit
		count++
	}
	if err := sc.Err(); err != nil {
		return count, err
	}
	if count != n {
		return count, fmt.Errorf("recovered %d of %d sequences", count, n)
	}
	return count, nil
}

func checkIntervals(r io.Reader, want []intervalTruth) (int, error) {
	buckets := make(map[int64]intervalTruth, len(want))
	for _, b := range want {
		buckets[b.Bucket.UnixNano()] = b
	}
	n := 0
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		var x map[string]string
		if err := json.Unmarshal(sc.Bytes(), &x); err != nil {
			return n, err
		}
		ts, err := time.Parse(time.RFC3339Nano, x["_time"])
		if err != nil {
			return n, err
		}
		b, ok := buckets[ts.UnixNano()]
		if !ok {
			return n, fmt.Errorf("unexpected or repeated time bucket %s", ts)
		}
		for name, expected := range map[string]int64{"n": b.Count, "lo": b.MinSeq, "hi": b.MaxSeq, "total": b.SumSeq} {
			v, e := strconv.ParseFloat(x[name], 64)
			if e != nil || v != float64(expected) {
				return n, fmt.Errorf("time bucket %s %s = %q, want %d", ts, name, x[name], expected)
			}
		}
		delete(buckets, ts.UnixNano())
		n++
	}
	if err := sc.Err(); err != nil {
		return n, err
	}
	if len(buckets) != 0 {
		return n, fmt.Errorf("missing %d time buckets", len(buckets))
	}
	return n, nil
}

func verify(ctx context.Context, s *benchserver.Server, w *workloadSpec) (audit, error) {
	start := time.Now()
	var a audit
	gt := w.truth()
	query := func(q string) (map[string]string, error) {
		_, raw, err := s.Call(ctx, queryPath, benchserver.Form(q))
		if err != nil {
			return nil, err
		}
		var item map[string]string
		err = json.Unmarshal(bytes.TrimSpace(raw), &item)
		return item, err
	}
	totals, err := query("* | stats count() n, count_uniq(_stream) streams")
	if err != nil {
		return a, err
	}
	if totals["n"] != strconv.FormatInt(gt.TotalRows, 10) || totals["streams"] != strconv.FormatInt(gt.StreamCount, 10) {
		return a, fmt.Errorf("after restart, got %v, want %d rows and %d streams", totals, gt.TotalRows, gt.StreamCount)
	}
	a.Streams = int(gt.StreamCount)
	a.Bucket = gt.IntervalLabel
	q := "* | stats by (_time:" + gt.IntervalLabel + ") count() n, min(seq) lo, max(seq) hi, sum(seq) total"
	_, err = s.Request(ctx, queryPath, benchserver.Form(q), func(r io.Reader) error {
		var e error
		a.Buckets, e = checkIntervals(r, gt.Intervals)
		return e
	})
	if err != nil {
		return a, fmt.Errorf("interval check: %w", err)
	}
	_, err = s.Request(ctx, queryPath, benchserver.Form("* | fields seq"), func(r io.Reader) error {
		var e error
		a.Rows, e = checkSequences(r, w.rows)
		return e
	})
	if err != nil {
		return a, fmt.Errorf("sequence check: %w", err)
	}
	for _, i := range []int{0, w.rows / 4, w.rows / 2, w.rows * 3 / 4, w.rows - 1} {
		event := w.buildRow(i)
		observed, e := query("seq:=" + strconv.Itoa(i))
		if e != nil {
			return a, e
		}
		want := event.expectedFields()
		if observed["_stream_id"] == "" || len(observed) != len(want)+1 {
			return a, fmt.Errorf("event %d missing ID or wrong field count %d, expected %d", i, len(observed), len(want)+1)
		}
		for k, expected := range want {
			got, ok := observed[k]
			if k == "_time" {
				ts, e := time.Parse(time.RFC3339Nano, got)
				if e == nil && ts.Equal(w.timestamp(i)) {
					continue
				}
			}
			if !ok || got != expected {
				return a, fmt.Errorf("event %d %s = %q, expected %q", i, k, got, expected)
			}
		}
		a.FullRows++
	}
	a.Elapsed = ms(time.Since(start))
	return a, nil
}
