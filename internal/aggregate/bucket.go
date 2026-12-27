package aggregate

import (
	"fmt"
	"math"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

type groupKey struct {
	name         string
	step, offset time.Duration
	width, shift float64
	calendar     string
	mask         int
}

var namedPeriods = map[string]time.Duration{
	"nanosecond": time.Nanosecond, "microsecond": time.Microsecond,
	"millisecond": time.Millisecond, "second": time.Second, "minute": time.Minute,
	"hour": time.Hour, "day": 24 * time.Hour, "week": 7 * 24 * time.Hour,
}

func parseKeys(raw string, buckets bool) ([]groupKey, error) {
	parts, err := commaList(raw)
	if err != nil {
		return nil, err
	}
	var keys []groupKey
	seen := make(map[string]bool)
	for _, part := range parts {
		// Window partitions use literal field names. Only stats
		// interprets a colon as the start of a bucket expression.
		pieces := []string{part}
		if buckets {
			pieces, err = ql.Split(part, ':')
			if err != nil || len(pieces) > 2 {
				return nil, fmt.Errorf("invalid grouping expression %q", part)
			}
		}
		name, err := parseIdentifier(pieces[0], "_.-@$:")
		if err != nil {
			return nil, err
		}
		k := groupKey{name: name}
		if len(pieces) == 2 {
			if err := k.parseWidth(pieces[1]); err != nil {
				return nil, fmt.Errorf("bucket for %q: %w", name, err)
			}
		}
		if !seen[name] {
			keys = append(keys, k)
			seen[name] = true
		}
	}
	return keys, nil
}

func (k *groupKey) parseWidth(expr string) error {
	parts, err := ql.Split(expr, ' ')
	if err != nil || len(parts) != 1 && (len(parts) != 3 || !strings.EqualFold(parts[1], "offset")) {
		return fmt.Errorf("expected a size and optional offset")
	}
	if len(parts) == 3 {
		v, ok := ql.Number(parts[2])
		if !ok || math.Abs(v) >= float64(math.MaxInt64) {
			return fmt.Errorf("invalid offset %q", parts[2])
		}
		k.shift = v
		k.offset = time.Duration(v)
	}
	width := parts[0]
	if strings.HasPrefix(width, "/") {
		n, err := strconv.Atoi(width[1:])
		if err != nil || n < 0 || n > 32 || len(parts) != 1 {
			return fmt.Errorf("expected IPv4 mask /0 to /32")
		}
		k.mask = n
		return nil
	}
	period := strings.ToLower(width)
	if period == "month" || period == "year" {
		k.calendar = period
		return nil
	}
	if d, ok := namedPeriods[period]; ok {
		k.calendar = period
		k.step = d
		k.width = float64(d)
		return nil
	}
	n, ok := ql.Number(width)
	if !ok || n <= 0 || math.IsInf(n, 0) {
		return fmt.Errorf("invalid size %q", width)
	}
	k.width = n
	if n < float64(math.MaxInt64) {
		k.step = time.Duration(n)
	}
	if k.name == "_time" && k.step <= 0 {
		return fmt.Errorf("time bucket must fit into a positive duration")
	}
	return nil
}

func (k groupKey) bucketTime(ns int64) int64 {
	switch k.calendar {
	case "month", "year":
		t := time.Unix(0, ns).UTC().Add(k.offset)
		month := t.Month()
		if k.calendar == "year" {
			month = time.January
		}
		start := time.Date(t.Year(), month, 1, 0, 0, 0, 0, time.UTC)
		return start.Add(-k.offset).UnixNano()
	case "week":
		// Calendar weeks start on Monday. An explicit 1w duration is
		// instead aligned to the Unix epoch, which was a Thursday.
		return ql.Bucket(ns, k.step, k.offset%k.step+3*24*time.Hour)
	default:
		return ql.Bucket(ns, k.step, k.offset)
	}
}

func (k groupKey) value(raw string) string {
	if raw == "" {
		return ""
	}
	if k.mask > 0 {
		if addr, err := netip.ParseAddr(raw); err == nil && addr.Is4() {
			return netip.PrefixFrom(addr, k.mask).Masked().Addr().String()
		}
		return raw
	}
	if k.width == 0 && k.calendar == "" {
		return raw
	}
	if len(raw) >= 10 && raw[4] == '-' && raw[7] == '-' {
		if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
			return isoTime(k.bucketTime(t.UnixNano()))
		}
	}
	if k.width == 0 {
		return raw
	}
	// Numeric-looking identifiers with leading zeroes must keep their identity.
	s := strings.TrimPrefix(raw, "-")
	if len(s) == 0 || s[0] < '0' || s[0] > '9' || len(s) > 1 && s[0] == '0' && s[1] >= '0' && s[1] <= '9' || strings.HasSuffix(s, ".") || strings.ContainsAny(s, "eE") {
		return raw
	}
	normalized := raw
	if strings.Contains(raw, "_") {
		if _, ok := ql.Number(raw); !ok {
			return raw
		}
		normalized = strings.ReplaceAll(raw, "_", "")
	}
	if n, err := strconv.ParseFloat(normalized, 64); err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) {
		if k.step > 0 && float64(k.step) == k.width && float64(k.offset) == k.shift {
			if i, err := strconv.ParseInt(normalized, 10, 64); err == nil {
				return strconv.FormatInt(ql.Bucket(i, k.step, k.offset), 10)
			}
		}
		q := (n + k.shift) / k.width
		if math.IsInf(q, 0) {
			return raw
		}
		// Avoid shifting exact decimal boundaries such as 0.3/0.1 down.
		if near := math.Round(q); math.Abs(q-near) <= 2*math.Abs(math.Nextafter(q, math.Inf(1))-q) {
			q = near
		}
		v := math.Floor(q)*k.width - k.shift
		if k.width < 1 {
			return strconv.FormatFloat(v, 'g', 15, 64)
		}
		return number(v)
	}
	if k.step > 0 {
		if d, err := ql.Duration(raw); err == nil {
			return compactDuration(time.Duration(ql.Bucket(int64(d), k.step, k.offset)))
		}
	}
	return raw
}

func compactDuration(d time.Duration) string {
	if d == 0 {
		return "0"
	}
	var b strings.Builder
	remaining := uint64(d)
	if d < 0 {
		b.WriteByte('-')
		remaining = -remaining
	}
	units := [...]struct {
		period time.Duration
		suffix string
	}{
		{7 * 24 * time.Hour, "w"}, {24 * time.Hour, "d"}, {time.Hour, "h"}, {time.Minute, "m"},
		{time.Second, "s"}, {time.Millisecond, "ms"}, {time.Microsecond, "µs"}, {time.Nanosecond, "ns"},
	}
	for _, unit := range units {
		period := uint64(unit.period)
		if remaining < period {
			continue
		}
		if unit.period == time.Second {
			// At least one full second remains. Retain any fractional
			// seconds instead of emitting separate subsecond components.
			b.WriteString(time.Duration(remaining).String())
			break
		}
		b.WriteString(strconv.FormatUint(remaining/period, 10))
		b.WriteString(unit.suffix)
		remaining %= period
	}
	return b.String()
}

func isoTime(ns int64) string { return time.Unix(0, ns).UTC().Format(time.RFC3339Nano) }
