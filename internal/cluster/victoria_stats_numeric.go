package cluster

import (
	"context"
	"encoding/binary"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// Averages require the pre-division total and count. Extrema must distinguish
// no observation from an observed empty string. Neither state survives a
// local stats Finish, so reduce directly into the bounded v5 wire states.
type vlStatsPlan struct {
	groups       []string
	step, offset time.Duration
	metrics      []vlStatsMetric
}

type vlStatsMetric struct {
	kind, name string
	fields     []string
	match      func(ql.Row) bool
}

type vlStatsState struct {
	n    uint64
	sum  float64
	best string
}

type vlStatsGroup struct {
	labels []string
	states []vlStatsState
}

func (p *vlStatsPlan) write(ctx context.Context, rows []ql.Row, frame *[]byte, finishBlock func() error) error {
	lookup := make(map[string]*vlStatsGroup)
	var groups []*vlStatsGroup
	remaining := vlReadBytes
	var labels [ql.MaxCountFields]string
	var key []byte
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		key = key[:0]
		for i, name := range p.groups {
			v := row.Fields[name]
			if name == "_time" && p.step != 0 {
				v = logdata.FormatTime(ql.Bucket(row.Time, p.step, p.offset))
			}
			labels[i] = v
			key = vlString(key, v)
		}
		g := lookup[string(key)]
		if g == nil {
			// Retain the local count reducer's conservative group charges,
			// including space for labels and their length-prefixed tuple.
			remaining -= 384 + 64*len(p.groups) + 320*len(p.metrics) + 2*len(key)
			if remaining < 0 {
				return errVLReadLimit
			}
			g = &vlStatsGroup{labels: slices.Clone(labels[:len(p.groups)]), states: make([]vlStatsState, len(p.metrics))}
			lookup[string(key)] = g
			groups = append(groups, g)
		}
		for i, m := range p.metrics {
			if m.match != nil && !m.match(row) {
				continue
			}
			state := &g.states[i]
			old := len(state.best)
			if err := state.add(m, row); err != nil {
				return err
			}
			remaining -= len(state.best) - old
			if remaining < 0 {
				return errVLReadLimit
			}
		}
	}
	if len(rows) == 0 && len(p.groups) == 0 {
		groups = append(groups, &vlStatsGroup{states: make([]vlStatsState, len(p.metrics))})
	}
	for _, g := range groups {
		if err := ctx.Err(); err != nil {
			return err
		}
		dst := binary.AppendUvarint(append(*frame, 0, 1), uint64(len(p.groups)+len(p.metrics)))
		for i, name := range p.groups {
			dst = vlConstant(dst, name, g.labels[i])
		}
		for i, m := range p.metrics {
			dst = vlConstant(dst, m.name, g.states[i].wire(m.kind))
		}
		*frame = dst
		if err := finishBlock(); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (s *vlStatsState) add(m vlStatsMetric, row ql.Row) error {
	switch m.kind {
	case "count", "count_empty", "rate":
		present := len(m.fields) == 0
		for _, name := range m.fields {
			if row.Fields[name] != "" {
				present = true
				break
			}
		}
		if present == (m.kind != "count_empty") {
			s.n++
		}
	case "sum_len":
		for _, name := range m.fields {
			s.n += uint64(len(row.Fields[name]))
		}
	case "sum", "avg", "min", "max":
		raw := row.Fields[m.fields[0]]
		value, numeric, err := vlStatsNumber(raw)
		if err != nil {
			return err
		}
		if m.kind == "min" || m.kind == "max" {
			// Text blocks may preserve e.g. "2.50" while typed blocks
			// render "2.5". Require one stable spelling for comparisons
			// and for the value that the frontend will return.
			if numeric && strconv.FormatFloat(value, 'f', -1, 64) != raw {
				return errVLReadData
			}
			// Missing fields participate in the ordering as empty strings.
			c := ql.Compare(raw, s.best)
			if s.n == 0 || m.kind == "min" && c < 0 || m.kind == "max" && c > 0 {
				s.best = raw
			}
			s.n++
		} else if numeric {
			s.sum += value
			s.n++
		}
	default:
		return errVLReadQuery
	}
	return nil
}

var (
	vlDecimal   = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(?:\.([0-9]+))?$`)
	vlNonNumber = regexp.MustCompile(`^[A-Za-z][A-Za-z_ /-]*$`)
)

// Grouped and ungrouped release paths disagree on e.g. 1ms, 1e2 and
// leading zeroes. Refuse ambiguous forms instead of guessing which path a
// remote block would take. Limit decimal components to exact integers.
func vlStatsNumber(raw string) (float64, bool, error) {
	if raw == "" {
		return 0, false, nil
	}
	if len(raw) > 1024 {
		return 0, false, errVLReadData
	}
	if vlNonNumber.MatchString(raw) && !strings.EqualFold(raw, "inf") && !strings.EqualFold(raw, "infinity") {
		return 0, false, nil
	}
	parts := vlDecimal.FindStringSubmatch(raw)
	if parts == nil || len(parts[1])+len(parts[2]) > 15 {
		return 0, false, errVLReadData
	}
	whole, _ := strconv.ParseUint(parts[1], 10, 64)
	n := float64(whole)
	if frac := parts[2]; frac != "" {
		// The release scales the fractional digits separately. For
		// example, 0.3 contributes 0.30000000000000004.
		digits, _ := strconv.ParseUint(frac, 10, 64)
		n = math.FMA(float64(digits), math.Pow10(-len(frac)), n)
	}
	if strings.HasPrefix(raw, "-") {
		if n == 0 {
			return 0, false, errVLReadData
		}
		n = -n
	}
	return n, true, nil
}

func (s vlStatsState) wire(kind string) string {
	var buf [8 + binary.MaxVarintLen64]byte
	switch kind {
	case "avg":
		binary.BigEndian.PutUint64(buf[:], math.Float64bits(s.sum))
		return string(binary.AppendUvarint(buf[:8], s.n))
	case "sum":
		if s.n == 0 {
			s.sum = math.NaN()
		}
		binary.BigEndian.PutUint64(buf[:], math.Float64bits(s.sum))
		return string(buf[:8])
	case "min", "max":
		if s.n == 0 {
			return "\x00"
		}
		return string(vlString([]byte{1}, s.best))
	default:
		return string(binary.AppendUvarint(buf[:0], s.n))
	}
}
