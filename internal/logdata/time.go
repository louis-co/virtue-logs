package logdata

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"
)

// ParseTime preserves all nine fractional digits, including for numeric JSON.
// Parse a decimal as integer components rather than rounding through float64.
func ParseTime(input string, now time.Time) (int64, error) {
	s := strings.TrimSpace(input)
	if s == "" || s == "-" || s == "0" {
		return now.UnixNano(), nil
	}
	if len(s) >= 10 && s[4] == '-' && s[7] == '-' {
		if len(s) > 10 && s[10] == ' ' {
			s = s[:10] + "T" + s[11:]
		}
		if n := len(s); n > 15 && (s[n-5] == '+' || s[n-5] == '-') && s[n-3] != ':' {
			s = s[:n-2] + ":" + s[n-2:]
		}
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return checkedTime(t)
		}
		for _, layout := range []string{"2006-01-02T15:04:05", "2006-01-02T15:04", "2006-01-02"} {
			if t, err := time.ParseInLocation(layout, s, time.Local); err == nil {
				return checkedTime(t)
			}
		}
		return 0, fmt.Errorf("invalid ISO timestamp")
	}
	neg := strings.HasPrefix(s, "-")
	if neg || strings.HasPrefix(s, "+") {
		s = s[1:]
	}
	whole, frac, decimal := strings.Cut(s, ".")
	n, err := strconv.ParseUint(whole, 10, 64)
	if err != nil || (decimal && frac == "") {
		return 0, fmt.Errorf("invalid Unix timestamp")
	}
	var unit uint64 = 1
	switch {
	case n < 100_000_000_000:
		unit = 1_000_000_000
	case n < 100_000_000_000_000:
		unit = 1_000_000
	case n < 100_000_000_000_000_000:
		unit = 1_000
	}
	if n > math.MaxInt64/unit {
		return 0, fmt.Errorf("timestamp outside nanosecond range")
	}
	ns := n * unit
	for i := 0; i < len(frac); i++ {
		if frac[i] < '0' || frac[i] > '9' {
			return 0, fmt.Errorf("invalid timestamp fraction")
		}
		unit /= 10
		ns += unit * uint64(frac[i]-'0')
	}
	if ns > math.MaxInt64 {
		return 0, fmt.Errorf("timestamp outside nanosecond range")
	}
	if ns == 0 {
		return now.UnixNano(), nil
	}
	if neg {
		return -int64(ns), nil
	}
	return int64(ns), nil
}

func checkedTime(t time.Time) (int64, error) {
	ns := t.UnixNano()
	if !time.Unix(0, ns).Equal(t) {
		return 0, fmt.Errorf("timestamp outside nanosecond range")
	}
	return ns, nil
}
