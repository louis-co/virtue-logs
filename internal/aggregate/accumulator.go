package aggregate

import (
	"fmt"
	"hash/maphash"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// The common count, rate, extrema and numeric reductions require constant
// space per group. Variable-size structures are allocated only as needed.
type accumulator struct {
	numericSum
	parts        []numericSum
	observed     uint64
	mean, m2     float64
	have         bool
	timeSet      bool
	timeNS       int64
	best, result string
	seen         map[string]struct{}
	tuples       ql.TupleIndex[struct{}]
	hashes       map[uint64]struct{} // exact unsigned keys, or hashes only for count_uniq_hash
	ids          *idWindow
	bins         map[int]uint64
	samples      []string
	columns      *columns
	objects      *objects
	values       *uniqueValues
}

var hashSeed = maphash.MakeSeed()

func (a *accumulator) add(r *run, m *metric, row ql.Row) error {
	fields := row.Fields
	switch m.kind {
	case "first", "last":
		// Window offsets are evaluated after the final group order is known.
		return nil
	case "count", "count_empty":
		if m.anyPresent(fields) == (m.kind == "count") {
			a.n++
		}
		return nil
	case "rate":
		a.n++
		return nil
	case "count_uniq", "count_uniq_hash":
		return a.distinct(r, m, fields)
	case "any", "field_max", "field_min", "row_max", "row_min", "row_any":
		return a.selectValue(r, m, fields)
	case "json_values":
		if a.objects == nil {
			a.objects = &objects{order: m.order}
		}
		return a.objects.add(r, m, fields)
	case "values":
		if a.columns == nil {
			a.columns = &columns{}
		}
		return a.columns.add(r, m, fields)
	case "histogram":
		if n, ok := textNumber(fields[m.fields[0].name]); ok && n >= 0 {
			bin := histogramBin(n)
			if a.bins == nil {
				a.bins = make(map[int]uint64)
			}
			if a.bins[bin] == 0 {
				if err := r.reserve(64); err != nil {
					return err
				}
			}
			a.bins[bin]++
		}
		return nil
	}
	if m.columnSet != nil {
		a.n++
	}
	for index, field := range m.fields {
		if !field.prefix {
			if err := a.observe(r, m, index, field.name, fields[field.name]); err != nil {
				return err
			}
			continue
		}
		for name, value := range fields {
			if !strings.HasPrefix(name, field.name) {
				continue
			}
			if err := m.trackColumn(r, name); err != nil {
				return err
			}
			if err := a.observe(r, m, index, name, value); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *metric) anyPresent(fields map[string]string) bool {
	for _, f := range m.fields {
		if !f.prefix {
			if fields[f.name] != "" {
				return true
			}
		} else if f.name == "" {
			return true
		} else {
			for k, v := range fields {
				if v != "" && strings.HasPrefix(k, f.name) {
					return true
				}
			}
		}
	}
	return false
}

func (a *accumulator) distinct(r *run, m *metric, fields map[string]string) error {
	if len(m.fields) == 1 {
		return addDistinct(r, m, a, fields[m.fields[0].name])
	}
	if m.limit > 0 && a.n >= uint64(m.limit) {
		return nil
	}
	if !m.anyPresent(fields) {
		return nil
	}
	key := ql.Tuple{Count: len(m.fields), Value: func(i int) string { return fields[m.fields[i].name] }}
	if m.kind == "count_uniq_hash" {
		return insertDistinct(r, a, &a.hashes, key.Hash(hashSeed), 40)
	}
	size := key.Size()
	if a.tuples.Lookup(key, size) != nil {
		return nil
	}
	if size > r.env.MaxBytes-48 {
		return r.memoryError()
	}
	if err := r.reserve(48 + size); err != nil {
		return err
	}
	a.tuples.Insert(key, size)
	a.n++
	return nil
}

func (a *accumulator) selectValue(r *run, m *metric, fields map[string]string) error {
	var key string
	if m.source == "" {
		if a.have {
			return nil
		}
	} else {
		key = fields[m.source]
		if key == "" {
			return nil
		}
		if a.have {
			c := ql.CompareRank(key, a.best)
			if strings.HasSuffix(m.kind, "_max") && c <= 0 || strings.HasSuffix(m.kind, "_min") && c >= 0 {
				return nil
			}
		}
	}
	var result string
	if len(m.columns) > 0 {
		result = projectedLabel(fields, m.columns)
	} else if strings.HasPrefix(m.kind, "row_") {
		var err error
		result, err = project(fields, m.fields)
		if err != nil {
			return err
		}
	} else {
		result = fields[m.fields[0].name]
	}
	if err := r.reserve(int64(len(key) + len(result) - len(a.best) - len(a.result))); err != nil {
		return err
	}
	a.have, a.best, a.result = true, strings.Clone(key), strings.Clone(result)
	return nil
}

func (a *accumulator) observe(r *run, m *metric, index int, name, s string) error {
	switch m.kind {
	case "sum_len":
		a.n += uint64(len(s))
	case "min", "max":
		a.materializeTime()
		return observeMinMax(r, m, a, name, s)
	case "median", "quantile":
		if err := r.reserve(32 + int64(len(s))); err != nil {
			return err
		}
		a.samples = append(a.samples, strings.Clone(s))
	case "uniq_values":
		if s == "" {
			return nil
		}
		if a.values == nil {
			a.values = &uniqueValues{seen: make(map[string]struct{})}
		}
		return a.values.add(r, s, m.limit)
	case "sum", "rate_sum", "avg", "stddev":
		return a.addNumber(r, m, index, name, s)
	}
	return nil
}

func (a *accumulator) value(r *run, m *metric) (string, error) {
	if err := r.env.Context.Err(); err != nil {
		return "", err
	}
	switch m.kind {
	case "sum_len", "count", "count_empty", "count_uniq", "count_uniq_hash":
		return strconv.FormatUint(a.n, 10), nil
	case "rate":
		return number(float64(a.n) / r.seconds), nil
	case "sum", "rate_sum", "avg", "stddev":
		sum, n := a.total(m.kind)
		if n == 0 {
			return "NaN", nil
		}
		switch m.kind {
		case "avg":
			return number(sum / float64(n)), nil
		case "rate_sum":
			return number(sum / r.seconds), nil
		case "stddev":
			return number(math.Sqrt(a.m2 / float64(a.n))), nil
		}
		return number(sum), nil
	case "min", "max":
		if m.columnSet != nil && a.observed < a.n*uint64(len(m.columns)) {
			return "", nil
		}
		if a.timeSet {
			return isoTime(a.timeNS), nil
		}
		if !a.have && a.observed > 0 {
			return "NaN", nil
		}
		return a.best, nil
	case "median", "quantile":
		if len(a.samples) == 0 {
			return "", nil
		}
		count := uint64(len(a.samples))
		if m.columnSet != nil {
			count = a.n * uint64(len(m.columns))
		}
		// The omitted prefix cells are blank and therefore precede every
		// recorded value. Skip this prefix without allocating empty entries.
		missing := count - uint64(len(a.samples))
		i := min(count-1, uint64(m.phi*float64(count)))
		if i < missing {
			return "", nil
		}
		slices.SortFunc(a.samples, ql.CompareRank)
		return a.samples[i-missing], r.env.Context.Err()
	case "row_any", "row_min", "row_max":
		if !a.have {
			return "{}", nil
		}
		return a.result, nil
	case "any", "field_min", "field_max":
		return a.result, nil
	case "histogram":
		return histogram(a.bins)
	case "json_values":
		return a.objects.result(r)
	case "values":
		return a.columns.result(r, m)
	case "uniq_values":
		return a.values.result(r)
	}
	return "", fmt.Errorf("unsupported aggregate %q", m.kind)
}
