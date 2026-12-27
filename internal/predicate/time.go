package predicate

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// Every instant has a precision. A closed endpoint includes its entire
// represented period, e.g. June in [2026-04Z,2026-06Z].
type period struct{ start, end int64 }

type bounds struct {
	start, end       int64
	hasStart, hasEnd bool
}

func (p *parser) timeFilter() (ql.Filter, error) {
	if p.keyword("day_range") || p.keyword("week_range") {
		return p.repeatingRange()
	}
	var b bounds
	var relativeStart, relativeEnd bool
	switch {
	case p.keyword("offset"):
		relativeEnd = true
		b = bounds{end: p.env.Now.UnixNano(), hasEnd: true}
	case p.ch() == '(' || p.ch() == '[':
		left, lo, hi, right, err := p.timePair()
		if err != nil {
			return ql.Filter{}, err
		}
		l, err := p.timeEndpoint(lo)
		if err != nil {
			return ql.Filter{}, p.errorf("invalid _time start: %w", err)
		}
		h, err := p.timeEndpoint(hi)
		if err != nil {
			return ql.Filter{}, p.errorf("invalid _time end: %w", err)
		}
		b = bounds{l.start, h.start, true, true}
		relative := func(s string) bool {
			_, err := duration(s)
			return err == nil || strings.HasPrefix(s, "now")
		}
		relativeStart, relativeEnd = relative(lo), relative(hi)
		if left == '(' {
			b.start++
		}
		if right == ']' {
			b.end = h.end
		}
	default:
		op := p.comparison()
		if op == "~" {
			return ql.Filter{}, p.errorf("invalid _time comparison")
		}
		p.skip()
		lit, err := p.value(true)
		if err != nil {
			return ql.Filter{}, err
		}
		if d, err := duration(lit.text); err == nil {
			relativeStart, relativeEnd = true, true
			now := p.env.Now.UnixNano()
			if d < 0 {
				d = -d
			}
			ts, err := subtract(now, d)
			if err != nil {
				return ql.Filter{}, err
			}
			switch op {
			case ">":
				b = bounds{end: ts, hasEnd: true}
			case ">=":
				b = bounds{end: ts + 1, hasEnd: true}
			case "<":
				b = bounds{ts + 1, now, true, true}
			default:
				b = bounds{ts, now, true, true}
			}
		} else {
			relativeStart = strings.HasPrefix(lit.text, "now")
			relativeEnd = relativeStart
			t, err := p.absolute(lit.text)
			if err != nil {
				return ql.Filter{}, p.errorf("invalid _time value: %w", err)
			}
			switch op {
			case ">":
				b = bounds{start: t.start + 1, hasStart: true}
			case ">=":
				b = bounds{start: t.start, hasStart: true}
			case "<":
				b = bounds{end: t.start, hasEnd: true}
			case "<=":
				b = bounds{end: t.end, hasEnd: true}
			default:
				b = bounds{t.start, t.end, true, true}
			}
		}
	}
	offset, err := p.offset(0)
	if err != nil {
		return ql.Filter{}, err
	}
	if b.hasStart {
		b.start, err = subtract(b.start, offset)
		if err != nil {
			return ql.Filter{}, err
		}
	}
	if b.hasEnd {
		b.end, err = subtract(b.end, offset)
		if err != nil {
			return ql.Filter{}, err
		}
	}
	if p.env.NeedsDeliveryClock != nil && (relativeStart || relativeEnd) {
		*p.env.NeedsDeliveryClock = true
	}
	elapsed := p.env.Elapsed
	f := ql.Filter{Start: b.start, End: b.end, HasStart: b.hasStart, HasEnd: b.hasEnd, Fields: []string{"_time"}, Match: func(r ql.Row) bool {
		ts, ok := rowTime(r)
		lo, hi := b.start, b.end
		if elapsed != nil {
			if relativeStart {
				lo += int64(*elapsed)
			}
			if relativeEnd {
				hi += int64(*elapsed)
			}
		}
		return ok && (!b.hasStart || ts >= lo) && (!b.hasEnd || ts < hi)
	}}
	if elapsed != nil && (relativeStart || relativeEnd) {
		f.Possible = func(r ql.Row) bool {
			ts, ok := rowTime(r)
			return ok && (!b.hasStart || relativeStart || ts >= b.start) && (!b.hasEnd || relativeEnd || ts < b.end)
		}
	}
	// The storage scanner has already selected this fixed half-open range.
	// Its special value zero cannot encode a real Unix epoch boundary.
	if elapsed == nil && (!b.hasStart || b.start != 0) && (!b.hasEnd || b.end != 0) {
		f.ScanTests = []ql.ColumnTest{}
	}
	return f, nil
}

func rowTime(r ql.Row) (int64, bool) {
	if r.Time != 0 {
		return r.Time, true
	}
	s := r.Fields["_time"]
	if s == "" || s == "-" {
		return 0, false
	}
	ns, err := logdata.ParseTime(s, time.Unix(0, 0))
	return ns, err == nil
}

func (p *parser) timePair() (byte, string, string, byte, error) {
	p.skip()
	if p.ch() != '[' && p.ch() != '(' {
		return 0, "", "", 0, p.errorf("expected two time bounds")
	}
	l, body, r, err := p.group()
	if err != nil {
		return 0, "", "", 0, err
	}
	parts, err := ql.Split(body, ',')
	if err != nil || len(parts) != 2 {
		return 0, "", "", 0, p.errorf("expected two time bounds")
	}
	lo, err := scalar(parts[0])
	if err != nil {
		return 0, "", "", 0, err
	}
	hi, err := scalar(parts[1])
	return l, lo, hi, r, err
}

func subtract(ts int64, d time.Duration) (int64, error) {
	if d > 0 && ts < math.MinInt64+int64(d) || d < 0 && ts > math.MaxInt64+int64(d) {
		return 0, fmt.Errorf("time outside nanosecond range")
	}
	return ts - int64(d), nil
}

func duration(s string) (time.Duration, error) {
	if s == "" || s == "0" || s == "-0" || s[0] == '+' {
		return 0, fmt.Errorf("expected a duration with units")
	}
	d, err := ql.Duration(s)
	if err != nil || d == time.Duration(math.MinInt64) {
		return 0, fmt.Errorf("invalid duration %q", s)
	}
	return d, nil
}

func (p *parser) offset(fallback time.Duration) (time.Duration, error) {
	before := p.pos
	p.skip()
	if !p.keyword("offset") {
		p.pos = before
		return fallback, nil
	}
	p.pos += 6
	p.skip()
	lit, err := p.value(false)
	if err != nil {
		return 0, err
	}
	return duration(lit.text)
}

func (p *parser) zone() time.Duration {
	_, seconds := p.env.Now.Zone()
	return time.Duration(seconds) * time.Second
}

func (p *parser) timeEndpoint(s string) (period, error) {
	if d, err := duration(s); err == nil {
		if d < 0 {
			d = -d
		}
		return p.relative(d)
	}
	if len(s) != 4 && s != "" && s != "-" && !strings.ContainsAny(s, "TZ:") {
		if ts, err := logdata.ParseTime(s, time.Unix(0, 0)); err == nil {
			whole, frac, _ := strings.Cut(s, ".")
			precision := time.Second
			switch n := len(strings.TrimLeft(whole, "+-0")); {
			case n >= 18:
				precision = time.Nanosecond
			case n >= 15:
				precision = time.Microsecond
			case n >= 12:
				precision = time.Millisecond
			}
			for i := 0; i < len(frac) && precision > 1; i++ {
				precision /= 10
			}
			end, err := subtract(ts, -precision)
			return period{ts, end}, err
		}
	}
	return p.absolute(s)
}

func (p *parser) relative(age time.Duration) (period, error) {
	start, err := subtract(p.env.Now.UnixNano(), age)
	if err != nil {
		return period{}, err
	}
	end, err := subtract(start, -time.Nanosecond)
	return period{start, end}, err
}

func (p *parser) absolute(s string) (period, error) {
	if s == "now" {
		return p.relative(0)
	}
	if strings.HasPrefix(s, "now-") {
		d, err := duration(s[4:])
		if err != nil || d < 0 {
			return period{}, fmt.Errorf("invalid time relative to now")
		}
		return p.relative(d)
	}
	off := p.zone()
	if strings.HasSuffix(s, "Z") {
		off = 0
		s = s[:len(s)-1]
	} else if n := len(s); n >= 10 && (s[n-6] == '+' || s[n-6] == '-') && s[n-3] == ':' {
		zone, err := time.Parse("-07:00", s[n-6:])
		if err != nil {
			return period{}, fmt.Errorf("invalid timezone")
		}
		_, sec := zone.Zone()
		off = time.Duration(sec) * time.Second
		s = s[:n-6]
	}
	var layout string
	var unit time.Duration
	switch len(s) {
	case 4:
		layout = "2006"
	case 7:
		layout = "2006-01"
	case 10:
		layout = "2006-01-02"
		unit = 24 * time.Hour
	case 13:
		layout = "2006-01-02T15"
		unit = time.Hour
	case 16:
		layout = "2006-01-02T15:04"
		unit = time.Minute
	case 19:
		layout = "2006-01-02T15:04:05"
		unit = time.Second
	default:
		if len(s) < 21 || len(s) > 29 || s[19] != '.' {
			return period{}, fmt.Errorf("expected an ISO date, timestamp or duration")
		}
		layout = "2006-01-02T15:04:05.999999999"
		switch len(s) - 20 {
		case 3:
			unit = time.Millisecond
		case 6:
			unit = time.Microsecond
		default:
			unit = time.Nanosecond
		}
	}
	start, err := time.Parse(layout, s)
	if err != nil {
		return period{}, err
	}
	end := start.Add(unit)
	if len(s) == 4 {
		end = start.AddDate(1, 0, 0)
	} else if len(s) == 7 {
		end = start.AddDate(0, 1, 0)
	}
	start = start.Add(-off)
	end = end.Add(-off)
	if !time.Unix(0, start.UnixNano()).Equal(start) || !time.Unix(0, end.UnixNano()).Equal(end) {
		return period{}, fmt.Errorf("outside nanosecond range")
	}
	return period{start.UnixNano(), end.UnixNano()}, nil
}

func (p *parser) repeatingRange() (ql.Filter, error) {
	week := p.keyword("week_range")
	parse := dayClock
	if week {
		p.pos += len("week_range")
		parse = weekday
	} else {
		p.pos += len("day_range")
	}
	left, lo, hi, right, err := p.timePair()
	if err != nil {
		return ql.Filter{}, err
	}
	start, err := parse(lo)
	if err != nil {
		return ql.Filter{}, err
	}
	end, err := parse(hi)
	if err != nil {
		return ql.Filter{}, err
	}
	if left == '(' {
		start++
	}
	if right == ']' {
		end++
	}
	offset, err := p.offset(p.zone())
	if err != nil {
		return ql.Filter{}, err
	}
	return ql.Filter{Fields: []string{"_time"}, Match: func(r ql.Row) bool {
		ts, ok := rowTime(r)
		if !ok {
			return false
		}
		t := time.Unix(0, ts).UTC().Add(offset)
		var value int64
		if week {
			value = int64(t.Weekday())
		} else {
			h, m, s := t.Clock()
			value = int64(h*3600+m*60+s)*int64(time.Second) + int64(t.Nanosecond())
		}
		return start <= value && value < end
	}}, nil
}

func weekday(s string) (int64, error) {
	for d := time.Sunday; d <= time.Saturday; d++ {
		if strings.EqualFold(s, d.String()) || strings.EqualFold(s, d.String()[:3]) {
			return int64(d), nil
		}
	}
	return 0, fmt.Errorf("unknown weekday %q", s)
}

func dayClock(s string) (int64, error) {
	if len(s) != 5 || s[2] != ':' {
		return 0, fmt.Errorf("expected hh:mm")
	}
	h, eh := strconv.ParseUint(s[:2], 10, 8)
	m, em := strconv.ParseUint(s[3:], 10, 8)
	if eh != nil || em != nil || h > 24 || m > 59 {
		return 0, fmt.Errorf("invalid hh:mm value %q", s)
	}
	return int64(h*60+m) * int64(time.Minute), nil
}
