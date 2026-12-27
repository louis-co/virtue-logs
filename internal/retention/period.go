// Package retention parses the retentionPeriod flag shared by the server and ovbackup.
package retention

import (
	"errors"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

const (
	day   = 24 * time.Hour
	month = 31 * day

	// Both store.Open and backup.Options enforce this limit.
	maxPeriod = 36525 * day
)

var errRange = errors.New("retention period must be between 1 and 36525 days")

// Keep query-only syntax (e.g. microseconds and separators) out of this flag.
// Do not lowercase a composite containing M and silently turn months into minutes.
var explicitPeriod = regexp.MustCompile(`^([0-9]+(\.[0-9]*)?([mM][sS]|[sSmhHdDwWyY]))+$`)

// Parse interprets bare numbers and numbers ending in M as fixed 31-day
// months. An explicit zero must never select the implicit seven-day default.
func Parse(raw string) (time.Duration, error) {
	number, suffix := strings.CutSuffix(raw, "M")
	if months, err := strconv.ParseFloat(number, 64); err == nil {
		// Check the float before conversion to avoid wrapping a huge value.
		if math.IsNaN(months) || months < float64(day)/float64(month) || months > float64(maxPeriod)/float64(month) {
			return 0, errRange
		}
		return time.Duration(months * float64(month)), nil
	}
	if suffix {
		return 0, errors.New("expected a number of months such as 2M or 0.5M")
	}
	if strings.HasSuffix(raw, "m") {
		return 0, errors.New("use uppercase M for months, lowercase m means minutes")
	}
	if !explicitPeriod.MatchString(raw) {
		return 0, errors.New("expected a retention period such as 7d or 2M")
	}
	d, err := ql.Duration(strings.ToLower(raw))
	if err != nil || d < day || d > maxPeriod {
		return 0, errRange
	}
	return d, nil
}

// Set returns a flag.Func callback that preserves dst on invalid input.
func Set(dst *time.Duration) func(string) error {
	return func(raw string) error {
		d, err := Parse(raw)
		if err != nil {
			return err
		}
		*dst = d
		return nil
	}
}
