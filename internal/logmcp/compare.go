package logmcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// compareCounts never expands the selected interval to fetch a baseline.
// Both reads share one tenant and deadline. A missing read is not a zero.
func (s *Server) compareCounts(ctx context.Context, sel selection) (object, error) {
	filter := sel.values.Get("query")
	if strings.Contains(filter, "|") || strings.Contains(strings.ToLower(filter), "_time") {
		return nil, errors.New("use a filter without pipes or _time in compare_counts")
	}
	span := sel.end.Sub(sel.start)
	mid := sel.start.Add(span / 2)
	if span%2 != 0 || span < 2*time.Millisecond || mid.UnixNano() == 0 {
		return nil, errors.New("select two equal intervals of at least 1ms, without a Unix epoch zero boundary")
	}
	// Target roughly twenty buckets without scanning full days for a
	// short incident. Always send a portable whole-millisecond duration.
	step := strconv.FormatInt(max(1, span.Milliseconds()/40), 10) + "ms"
	count := func(from, to time.Time) (int64, error) {
		q := sel
		q.start, q.end = from, to
		// request adds an exact half-open extra_filters constraint even in
		// a bucket that straddles the midpoint or the end of the selection.
		q.values = url.Values{
			"query": {filter}, "start": {from.Format(time.RFC3339Nano)},
			"end": {to.Format(time.RFC3339Nano)}, "step": {step},
			"allow_partial_response": {"0"},
		}
		raw, err := s.fetch(ctx, "hits", q)
		if err != nil {
			return 0, err
		}
		return hitTotal(raw.(json.RawMessage))
	}
	a, err := count(sel.start, mid)
	if err != nil {
		return nil, fmt.Errorf("earlier interval: %w", err)
	}
	b, err := count(mid, sel.end)
	if err != nil {
		return nil, fmt.Errorf("later interval: %w", err)
	}
	var percent any
	if a != 0 {
		percent = math.Round(float64(b-a)*10000/float64(a)) / 100
	}
	// Decimal strings preserve exact counts in clients using JS numbers.
	return object{
		"midpoint": mid.Format(time.RFC3339Nano),
		"earlier":  strconv.FormatInt(a, 10), "later": strconv.FormatInt(b, 10),
		"change": strconv.FormatInt(b-a, 10), "change_percent": percent,
	}, nil
}

// Ungrouped hits have at most one time series. Check the total against
// each bucket before using it in a comparison.
func hitTotal(data []byte) (int64, error) {
	bad := errors.New("inconsistent ungrouped hit counts")
	var envelope struct {
		Hits []struct {
			Fields     map[string]string `json:"fields"`
			Values     []*int64          `json:"values"`
			Timestamps []string          `json:"timestamps"`
			Total      *int64            `json:"total"`
		} `json:"hits"`
	}
	if json.Unmarshal(data, &envelope) != nil || envelope.Hits == nil || len(envelope.Hits) > 1 {
		return 0, bad
	}
	if len(envelope.Hits) == 0 {
		return 0, nil
	}
	row := envelope.Hits[0]
	if row.Total == nil || len(row.Fields) != 0 || len(row.Values) == 0 || len(row.Values) != len(row.Timestamps) {
		return 0, bad
	}
	var n int64
	var last time.Time
	for i, value := range row.Values {
		stamp, err := time.Parse(time.RFC3339Nano, row.Timestamps[i])
		if err != nil || i > 0 && !stamp.After(last) || value == nil || *value < 0 || *value > math.MaxInt64-n {
			return 0, bad
		}
		last = stamp
		n += *value
	}
	if *row.Total != n {
		return 0, bad
	}
	return n, nil
}
