package search

import (
	"context"
	"errors"
	"math"
	"net/url"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func invalidTimeShift(t, shift int64) bool {
	return shift > 0 && t < math.MinInt64+shift || shift < 0 && t > math.MaxInt64+shift
}

// query_time_range parses the expression without querying the storage
// backend. HTTP bounds fill missing sides and do not intersect an explicit
// LogsQL bound. The API reports an inclusive end for a parsed filter.
func (s *Server) queryTimeRange(ctx context.Context, w *reply, v url.Values, now time.Time, start, end int64) error {
	plan, err := Compile(ctx, nil, Request{Query: v.Get("query"), Now: now, MaxBytes: s.MaxMemory, memory: w.memory, rangeOnly: true})
	if err != nil {
		return err
	}
	if v.Get("start") == "" {
		start = math.MinInt64
	}
	if v.Get("end") == "" {
		end = math.MaxInt64
	}
	f := plan.predicate
	shift := int64(plan.offset)
	if f.HasStart {
		if invalidTimeShift(f.Start, shift) {
			return errors.New("time offset puts start outside Unix nanoseconds")
		}
		start = f.Start - shift
	}
	if f.HasEnd {
		if f.End == math.MinInt64 || invalidTimeShift(f.End-1, shift) {
			return errors.New("time offset puts end outside Unix nanoseconds")
		}
		end = f.End - 1 - shift
	}
	// An explorer can pin all follow-up requests to this exact evaluation
	// instant. Preserve the default client's inclusive end and sentinel
	// values, including the distinction between omission and epoch zero.
	detailed, err := boolParam(v, "include_bounds", false)
	if err != nil {
		return err
	}
	if detailed {
		m := map[string]any{"start": logdata.FormatTime(start), "end": logdata.FormatTime(end),
			"hasTimeFilter": f.HasStart || f.HasEnd, "hasStart": f.HasStart, "hasEnd": f.HasEnd,
			"evaluationTime": logdata.FormatTime(now.UnixNano())}
		if f.HasEnd && end < math.MaxInt64 {
			m["endExclusive"] = logdata.FormatTime(end + 1)
		}
		return w.json(m)
	}
	return w.json(struct {
		Start         string `json:"start"`
		End           string `json:"end"`
		HasTimeFilter bool   `json:"hasTimeFilter"`
	}{logdata.FormatTime(start), logdata.FormatTime(end), f.HasStart || f.HasEnd})
}
