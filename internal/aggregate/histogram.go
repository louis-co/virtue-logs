package aggregate

import (
	"cmp"
	"encoding/json"
	"math"
	"slices"
	"strconv"
)

const (
	perDecade = 18
	underflow = -9 * perDecade
	overflow  = 18*perDecade + 1
)

// Bins are named by their upper boundary and include exact powers of ten.
// The smallest non-underflow bin also includes 10^-9.
func histogramBin(v float64) int {
	if v < 1e-9 {
		return underflow
	}
	if v >= 1e18 {
		return overflow
	}
	return max(underflow+1, int(math.Ceil(math.Log10(v)*perDecade)))
}

func binLabel(bin int) string {
	if bin == underflow {
		return "0...1.000e-09"
	}
	if bin == overflow {
		return "1.000e+18...+Inf"
	}
	edge := func(n int) string {
		return strconv.FormatFloat(math.Pow(10, float64(n)/perDecade), 'e', 3, 64)
	}
	return edge(bin-1) + "..." + edge(bin)
}

func histogram(bins map[int]uint64) (string, error) {
	type point struct {
		VMRange string `json:"vmrange"`
		Hits    uint64 `json:"hits"`
	}
	points := make([]point, 0, len(bins))
	for bin, n := range bins {
		points = append(points, point{binLabel(bin), n})
	}
	slices.SortFunc(points, func(a, b point) int { return cmp.Compare(a.VMRange, b.VMRange) })
	return asJSON(points)
}

func asJSON(v any) (string, error) {
	b, err := json.Marshal(v)
	return string(b), err
}
