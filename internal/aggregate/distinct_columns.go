package aggregate

import (
	"hash/maphash"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Check duplicates before reserving. An existing key still fits when
// another query holds the last available bytes.
func insertDistinct[K comparable](r *run, a *accumulator, set *map[K]struct{}, key K, cost int64) error {
	if _, ok := (*set)[key]; ok {
		return nil
	}
	if err := r.reserve(cost); err != nil {
		return err
	}
	if *set == nil {
		*set = make(map[K]struct{})
	}
	if s, ok := any(key).(string); ok {
		key = any(strings.Clone(s)).(K)
	}
	(*set)[key] = struct{}{}
	a.n++
	return nil
}

func addDistinct(r *run, m *metric, a *accumulator, s string) error {
	if s == "" || m.limit > 0 && a.n >= uint64(m.limit) {
		return nil
	}
	if m.kind == "count_uniq_hash" {
		return insertDistinct(r, a, &a.hashes, maphash.String(hashSeed, s), 40)
	}
	// Scalar, sparse and dictionary blocks can alternate with packed
	// integers. Only normal decimal spellings share the numeric key set.
	if x, ok := canonicalID(s); ok {
		return a.observeID(r, x, 48+int64(len(s)))
	}
	return insertDistinct(r, a, &a.seen, s, 48+int64(len(s)))
}

func dictOrder(v store.Vector, s store.Selection, buf *[256]byte) []byte {
	if order, _ := v.CodeCounts(s); order != nil {
		return order
	}
	vCodes := v.Codes()
	var seen [4]uint64
	n := 0
	for i := range s.Len() {
		code := vCodes[s.At(i)]
		if bit := uint64(1) << (code & 63); seen[code>>6]&bit == 0 {
			seen[code>>6] |= bit
			buf[n] = code
			n++
		}
	}
	return buf[:n]
}

func (c *columnGroups) eachConst(r *run, slot, n int, fn func(*accumulator, int) error) error {
	if c.single != nil {
		return fn(&c.single.states[slot], n)
	}
	if c.codes != nil {
		for _, code := range c.order[:c.seen] {
			if err := fn(&c.byCode[code].states[slot], int(c.weight[code])); err != nil {
				return err
			}
		}
		return nil
	}
	for i, g := range c.rows {
		if i&255 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		if err := fn(&g.states[slot], 1); err != nil {
			return err
		}
	}
	return nil
}

func (c *columnGroups) reduceDistinct(r *run, slot int, s store.Selection, v store.Vector) error {
	m, limit := &r.metrics[slot], uint64(r.metrics[slot].limit)
	if m.kind == "count_uniq" {
		if values, lo, hi := v.Unsigned64(); values != nil {
			return reduceIDs(c, r, slot, s, values, lo, hi, limit)
		}
		if values := v.Unsigned16(); values != nil {
			lo, hi := v.Unsigned16Bounds()
			return reduceIDs(c, r, slot, s, values, uint64(lo), uint64(hi), limit)
		}
	}
	if val, constant := v.Constant(); constant {
		if val == "" {
			return nil
		}
		return c.eachConst(r, slot, s.Len(), func(a *accumulator, _ int) error {
			return addDistinct(r, m, a, val)
		})
	}
	if c.single != nil {
		a := &c.single.states[slot]
		if limit > 0 && a.n >= limit {
			return nil
		}
		if v.Codes() != nil {
			var buf [256]byte
			dict := v.Dictionary()
			for _, code := range dictOrder(v, s, &buf) {
				if err := addDistinct(r, m, a, dict[code]); err != nil || limit > 0 && a.n >= limit {
					return err
				}
			}
			return nil
		}
	} else if vCodes := v.Codes(); c.codes != nil && vCodes != nil && s.Len() > 16 {
		dict := v.Dictionary()
		var seen [256][4]uint64
		for i := range s.Len() {
			if i&255 == 0 && r.env.Context.Err() != nil {
				return r.env.Context.Err()
			}
			row := s.At(i)
			gc, vc := c.codes[row], vCodes[row]
			if bit := uint64(1) << (vc & 63); seen[gc][vc>>6]&bit == 0 {
				seen[gc][vc>>6] |= bit
				if err := addDistinct(r, m, &c.byCode[gc].states[slot], dict[vc]); err != nil {
					return err
				}
			}
		}
		return nil
	}
	var prev string
	for i := range s.Len() {
		if i&255 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		row := s.At(i)
		val := v.At(row)
		if c.single != nil && (val == "" || val == prev) {
			continue
		}
		prev = val
		a := &c.group(i, row).states[slot]
		if err := addDistinct(r, m, a, val); err != nil || c.single != nil && limit > 0 && a.n >= limit {
			return err
		}
	}
	return nil
}

func betterExtremum(kind, candidate, best string) bool {
	c := ql.CompareRank(candidate, best)
	return kind == "min" && c < 0 || kind == "max" && c > 0
}

func observeMinMax(r *run, m *metric, a *accumulator, name, s string) error {
	a.observed++
	if r.env.FloatColumns[name] && (m.filter == nil || len(m.fields) > 1) && !r.perRow() {
		// A whole computed column contributes NaN only when all its
		// selected cells are NaN. A later group changes this stream to
		// row comparisons, so remember even an isolated NaN until then.
		p, err := r.pendingSample(a, m, 0, name, "")
		if err != nil {
			return err
		}
		if s == "NaN" {
			p.hasNaN = true
			return nil
		}
		p.hasValue = true
	}
	return a.compareExtremum(r, m, s)
}

func (a *accumulator) compareExtremum(r *run, m *metric, s string) error {
	if a.have {
		if s == a.best || m.kind == "min" && a.best == "" || m.kind == "max" && s == "" {
			return nil
		}
		if !betterExtremum(m.kind, s, a.best) {
			return nil
		}
	}
	if err := r.reserve(int64(len(s) - len(a.best))); err != nil {
		return err
	}
	a.have, a.best = true, strings.Clone(s)
	return nil
}

func parseRFC3339(s string) (time.Time, bool) {
	if len(s) > 10 && s[4] == '-' {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// Restrict the dictionary shortcut to homogeneous inputs. CompareRank
// keeps a strict weak ordering even for natural text and padded tokens.
// First-appearance order preserves tie spelling and memory charges.
func sameOrderClass(base *ql.OrderClass, s string) bool {
	cls := ql.ClassifyOrder(s)
	if cls == 0 {
		return true
	}
	if *base == 0 {
		*base = cls
		return true
	}
	return cls == *base
}

func (c *columnGroups) reduceExtrema(r *run, slot int, s store.Selection, v store.Vector) error {
	m, isMin := &r.metrics[slot], r.metrics[slot].kind == "min"
	if val, constant := v.Constant(); constant {
		return c.eachConst(r, slot, s.Len(), func(a *accumulator, weight int) error {
			err := observeMinMax(r, m, a, m.fields[0].name, val)
			a.observed += uint64(weight - 1)
			return err
		})
	}
	if c.single != nil {
		a := &c.single.states[slot]
		if isMin && a.have && a.best == "" {
			a.observed += uint64(s.Len())
			return nil
		}
		if nums := v.Unsigned16(); nums != nil && r.env.MaxBytes-r.used >= 8 {
			bestRow := s.At(0)
			for i := 1; i < s.Len(); i++ {
				if row := s.At(i); isMin && nums[row] < nums[bestRow] || !isMin && nums[row] > nums[bestRow] {
					bestRow = row
				}
			}
			err := observeMinMax(r, m, a, m.fields[0].name, v.At(bestRow))
			a.observed += uint64(s.Len() - 1)
			return err
		}
		if v.Codes() != nil {
			var buf [256]byte
			dict, order := v.Dictionary(), dictOrder(v, s, &buf)
			var base ql.OrderClass
			ok := len(order) == 1 || !a.have || sameOrderClass(&base, a.best)
			for i := 0; ok && len(order) > 1 && i < len(order); i++ {
				ok = sameOrderClass(&base, dict[order[i]])
			}
			if ok {
				for _, code := range order {
					if err := observeMinMax(r, m, a, m.fields[0].name, dict[code]); err != nil {
						return err
					}
				}
				a.observed += uint64(s.Len() - len(order))
				return nil
			}
		}
	}
	for i := range s.Len() {
		if i&255 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		row := s.At(i)
		a := &c.group(i, row).states[slot]
		if err := observeMinMax(r, m, a, m.fields[0].name, v.At(row)); err != nil {
			return err
		}
		if c.single != nil && isMin && a.have && a.best == "" {
			a.observed += uint64(s.Len() - 1 - i)
			return nil
		}
	}
	return nil
}

func (c *columnGroups) reduceTimeExtrema(r *run, slot int, b *store.ColumnBlock, s store.Selection) error {
	m, isMin := &r.metrics[slot], r.metrics[slot].kind == "min"
	times, err := b.Times()
	if err != nil {
		return err
	}
	if c.single != nil && r.env.MaxBytes-r.used >= 32 {
		a := &c.single.states[slot]
		if _, ok := parseRFC3339(a.best); !a.have || a.timeSet || ok {
			best := times[s.At(0)]
			if _, hi, contiguous := s.Range(); contiguous && b.Ordered() {
				if !isMin {
					best = times[hi-1]
				}
			} else {
				for i := 1; i < s.Len(); i++ {
					if ns := times[s.At(i)]; isMin && ns < best || !isMin && ns > best {
						best = ns
					}
				}
			}
			err := observeTime(r, m, a, best)
			a.observed += uint64(s.Len() - 1)
			return err
		}
	}
	for i := range s.Len() {
		if i&255 == 0 && r.env.Context.Err() != nil {
			return r.env.Context.Err()
		}
		row := s.At(i)
		if err := observeTime(r, m, &c.group(i, row).states[slot], times[row]); err != nil {
			return err
		}
	}
	return nil
}

// A column reducer only sees canonical _time values. Keep the winner as
// exact nanoseconds until Finish or a later Apply needs its textual spelling.
func (a *accumulator) materializeTime() {
	if a.timeSet {
		a.best = isoTime(a.timeNS)
		a.timeSet = false
	}
}

func observeTime(r *run, m *metric, a *accumulator, ns int64) error {
	previous := len(a.best)
	if a.timeSet {
		a.observed++
		if m.kind == "min" && ns >= a.timeNS || m.kind == "max" && ns <= a.timeNS {
			return nil
		}
		previous = logdata.FormatTimeLen(a.timeNS)
	} else if a.have {
		// An earlier row stage may have supplied non-canonical text, an
		// alternate zone, or a time outside the UnixNano range.
		best, ok := parseRFC3339(a.best)
		if !ok {
			return observeMinMax(r, m, a, m.fields[0].name, isoTime(ns))
		}
		a.observed++
		if c := time.Unix(0, ns).UTC().Compare(best); m.kind == "min" && c >= 0 || m.kind == "max" && c <= 0 {
			return nil
		}
	} else {
		a.observed++
	}
	// Charge the final string on every winner change, exactly as if we
	// had formatted it here. This also preserves near-limit failures.
	if err := r.reserve(int64(logdata.FormatTimeLen(ns) - previous)); err != nil {
		return err
	}
	a.have, a.timeSet, a.timeNS, a.best = true, true, ns, ""
	return nil
}
