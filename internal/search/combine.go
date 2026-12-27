package search

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Literal rows accept comma or whitespace separation. Keep quoted
// punctuation and RFC3339 colons intact instead of treating them as JSON.
type rowLiterals struct {
	text string
	keys []string
	seen map[string]bool
}

func (p *rowLiterals) take(c byte) bool {
	p.text = strings.TrimLeft(p.text, " \r\n\t")
	if p.text == "" || p.text[0] != c {
		return false
	}
	p.text = p.text[1:]
	return true
}

func (p *rowLiterals) token(key bool) (string, error) {
	s := strings.TrimLeft(p.text, " \r\n\t")
	if s == "" {
		return "", errors.New("incomplete row literal")
	}
	if q := s[0]; q == '\'' || q == '"' || q == 96 {
		for i := 1; i < len(s); i++ {
			if s[i] == '\\' && q != 96 {
				i++
				continue
			}
			if s[i] == q {
				p.text = s[i+1:]
				return ql.Unquote(s[:i+1])
			}
		}
		return "", errors.New("unterminated row literal")
	}
	i := 0
	for i < len(s) && !strings.ContainsRune(" \t\r\n,={}()[]|\\\"'`", rune(s[i])) && (!key || s[i] != ':') {
		i++
	}
	if i == 0 {
		return "", errors.New("expected a plain or quoted literal")
	}
	p.text = s[i:]
	return s[:i], nil
}

func (p *rowLiterals) row(joinKeys []string) (map[string]string, error) {
	if !p.take('{') {
		return nil, errors.New("expected a braced row")
	}
	fields := map[string]string{}
	for !p.take('}') {
		name, err := p.token(true)
		if err != nil || name == "" || (!p.take('=') && !p.take(':')) {
			return nil, errors.New("expected name and assignment in row")
		}
		value, err := p.token(false)
		if err != nil {
			return nil, err
		}
		if p.seen != nil && !p.seen[name] {
			p.seen[name] = true
			p.keys = append(p.keys, name)
		}
		// A repeated join key uses the first matching cell. Ordinary
		// output columns follow the last occurrence in a literal.
		if _, seen := fields[name]; !seen || !slices.Contains(joinKeys, name) {
			fields[name] = value
		}
		p.take(',')
	}
	return fields, nil
}

func (p *Plan) argumentRows(arg string, joinKeys []string) ([]ql.Row, error) {
	if strings.HasPrefix(strings.ToLower(arg), "rows(") && strings.HasSuffix(arg, ")") {
		objects := rowLiterals{text: strings.TrimSpace(arg[5 : len(arg)-1])}
		if joinKeys == nil {
			objects.seen = map[string]bool{}
		}
		var out []ql.Row
		for objects.text != "" {
			if err := p.env.Context.Err(); err != nil {
				return nil, err
			}
			fields, err := objects.row(joinKeys)
			if err != nil {
				return nil, err
			}
			r := ql.Row{Fields: fields}
			if s := fields["_time"]; s != "" {
				r.Time, _ = logdata.ParseTime(s, p.env.Now)
			}
			if err := p.reserveSide(estimate(r)); err != nil {
				return nil, err
			}
			out = append(out, r)
			objects.take(',')
		}
		p.unionColumns = append(p.unionColumns, objects.keys...)
		return out, nil
	}
	if !strings.HasPrefix(arg, "(") || !strings.HasSuffix(arg, ")") {
		return nil, errors.New("expected (subquery) or rows(...)")
	}
	res, err := p.subquery(ungroup(arg))
	if joinKeys == nil {
		p.unionColumns = append(p.unionColumns, res.Columns...)
	}
	return res.Rows, err
}

func (p *Plan) combineStage(name, args string) (ql.Stage, error) {
	parts, err := pipeArgs(args)
	if err != nil {
		return ql.Stage{}, err
	}
	stage := ql.Stage{Name: name}
	// Normalize rows({...}) and rows ({...}) only where an argument
	// is expected. The query inside a parenthesized argument stays raw.
	argument := func(a, joinKeys []string) ([]ql.Row, []string, error) {
		if len(a) == 0 {
			return nil, nil, errors.New("missing join or union input")
		}
		arg := a[0]
		a = a[1:]
		if strings.EqualFold(arg, "rows") && len(a) > 0 {
			arg += a[0]
			a = a[1:]
		}
		rows, err := p.argumentRows(arg, joinKeys)
		return rows, a, err
	}
	switch name {
	case "union":
		extra, rest, err := argument(parts, nil)
		if err != nil {
			return ql.Stage{}, err
		}
		if len(rest) > 0 {
			return ql.Stage{}, errors.New("unexpected union arguments")
		}
		stage.Apply = func(rows []ql.Row) ([]ql.Row, error) { return rows, nil }
		stage.Finish = func() ([]ql.Row, error) {
			// Downstream stages may expand these rows in place. Transfer
			// ownership so the plan cannot retain transformed fields.
			rows := extra
			extra = nil
			return rows, nil
		}
	case "generate_sequence":
		n, err := parseCount(args, scaledCount)
		if err != nil || n < 1 || n > 100_000_000 {
			return ql.Stage{}, errors.New("invalid or too large sequence")
		}
		batch := int(min(p.env.MaxBytes/448, 1024))
		if batch == 0 {
			return ql.Stage{}, ErrMemory
		}
		stage.ChangesOrder = true
		stage.DropsTime = true
		stage.Columns = []string{"_msg"}
		stage.Apply = discard
		stage.Drain = func(emit func([]ql.Row) error) error {
			p.stop = false
			for base := 0; base < n && !p.stop; base += batch {
				if err := p.env.Context.Err(); err != nil {
					return err
				}
				out := make([]ql.Row, min(batch, n-base))
				for i := range out {
					out[i] = ql.Row{Fields: map[string]string{"_msg": strconv.Itoa(base + i)}}
				}
				if err := emit(out); err != nil {
					return err
				}
			}
			return nil
		}
	case "stream_context":
		return p.contextStage(parts)
	case "join":
		if len(parts) > 0 && strings.EqualFold(parts[0], "by") {
			parts = parts[1:]
		}
		if len(parts) < 2 || !strings.HasPrefix(parts[0], "(") {
			return ql.Stage{}, errors.New("join by (keys) (subquery) expected")
		}
		keys, err := names(parts[0])
		if err != nil {
			return ql.Stage{}, err
		}
		extra, rest, err := argument(parts[1:], keys)
		if err != nil {
			return ql.Stage{}, err
		}
		prefix, inner, prefixed := "", false, false
		for i := 0; i < len(rest); i++ {
			switch strings.ToLower(rest[i]) {
			case "inner":
				if inner {
					return ql.Stage{}, errors.New("repeated inner")
				}
				inner = true
			case "prefix":
				if prefixed {
					return ql.Stage{}, errors.New("repeated prefix")
				}
				prefixed = true
				i++
				if i == len(rest) {
					return ql.Stage{}, errors.New("missing join prefix")
				}
				prefix, err = ql.Unquote(rest[i])
				if err != nil {
					return ql.Stage{}, err
				}
			default:
				return ql.Stage{}, fmt.Errorf("unknown join argument %s", rest[i])
			}
		}
		var index ql.TupleIndex[[]ql.Row]
		for i, r := range extra {
			if i%256 == 0 {
				if err := p.env.Context.Err(); err != nil {
					return ql.Stage{}, err
				}
			}
			key := ql.FieldTuple(r.Fields, keys)
			size := key.Size()
			// Every side row contributes to fan-out, even for a repeated key.
			if size > p.env.MaxBytes-64 {
				return ql.Stage{}, ErrMemory
			}
			if err := p.reserveSide(size + 64); err != nil {
				return ql.Stage{}, err
			}
			entry := index.Lookup(key, size)
			if entry == nil {
				entry = index.Insert(key, size)
			}
			entry.Value = append(entry.Value, r)
		}
		// A join can fan out into a large output batch. Retain the largest
		// batch reservation for reuse, never the sum of all batches.
		var peak int64
		stage.Apply = func(rows []ql.Row) ([]ql.Row, error) {
			out := make([]ql.Row, 0, len(rows))
			var size int64
			grow := func(n int64) error {
				if n > p.env.MaxBytes-size {
					return ErrMemory
				}
				size += n
				if size > peak {
					return p.reserve(&peak, size-peak)
				}
				return nil
			}
			for _, r := range rows {
				key := ql.FieldTuple(r.Fields, keys)
				entry := index.Lookup(key, key.Size())
				if entry == nil {
					if !inner {
						out = append(out, r)
					}
					continue
				}
				for _, m := range entry.Value {
					if len(out)%256 == 0 {
						if err := p.env.Context.Err(); err != nil {
							return nil, err
						}
					}
					if err := grow(estimate(r)); err != nil {
						return nil, err
					}
					row := ql.Row{Time: r.Time, Fields: maps.Clone(r.Fields)}
					for k, v := range m.Fields {
						if slices.Contains(keys, k) {
							continue
						}
						key := prefix + k
						if _, ok := row.Fields[key]; !ok {
							if err := grow(int64(fieldOverhead + ql.FieldCost(key) + len(v))); err != nil {
								return nil, err
							}
							row.Fields[key] = v
						}
					}
					out = append(out, row)
				}
			}
			return out, nil
		}
	}
	return stage, nil
}

func discard([]ql.Row) ([]ql.Row, error) { return nil, nil }

// The reference resolves the inclusive upper edge of context through
// RFC3339Nano. A timestamp spelled with exactly 0, 3 or 6 fractional
// digits includes that entire second, millisecond or microsecond.
func contextLast(anchor int64, window time.Duration) int64 {
	if anchor > math.MaxInt64-int64(window) {
		return math.MaxInt64
	}
	end := anchor + int64(window)
	ns := end % int64(time.Second)
	if ns < 0 {
		ns += int64(time.Second)
	}
	var pad int64
	switch {
	case ns == 0:
		pad = int64(time.Second) - 1
	case ns%int64(time.Millisecond) == 0 && ns%int64(10*time.Millisecond) != 0:
		pad = int64(time.Millisecond) - 1
	case ns%int64(time.Microsecond) == 0 && ns%int64(10*time.Microsecond) != 0:
		pad = int64(time.Microsecond) - 1
	}
	if end > math.MaxInt64-pad {
		return math.MaxInt64
	}
	return end + pad
}

func (p *Plan) contextStage(args []string) (ql.Stage, error) {
	if len(p.stages) != 0 {
		return ql.Stage{}, errors.New("stream_context must be the first pipe")
	}
	before, after := 0, 0
	hasCount := false
	window := time.Hour
	for len(args) > 0 {
		if len(args) < 2 {
			return ql.Stage{}, errors.New("expected a context parameter and value")
		}
		k, val := strings.ToLower(args[0]), args[1]
		args = args[2:]
		switch k {
		case "before", "after":
			hasCount = true
			n, err := parseCount(strings.TrimPrefix(val, "+"), scaledCount)
			if err != nil || n < 0 || n > 10000 {
				return ql.Stage{}, errors.New("invalid context row count")
			}
			if k == "before" {
				before = n
			} else {
				after = n
			}
		case "time_window":
			value, err := ql.Unquote(val)
			if err != nil || len(args) != 0 || !hasCount || value == "0" {
				return ql.Stage{}, errors.New("expected a final duration for time_window")
			}
			d, err := ql.Duration(value)
			if err != nil || d < 0 {
				return ql.Stage{}, errors.New("invalid context window")
			}
			window = d
		default:
			return ql.Stage{}, fmt.Errorf("unknown context option %s", k)
		}
	}
	if !hasCount {
		return ql.Stage{}, errors.New("specify before or after")
	}
	byStream := map[string]map[int64]bool{}
	type span struct{ first, last int64 }
	windows := map[string]span{}
	anchors := 0
	var first, last, used int64
	stage := ql.Stage{Name: "stream_context", ChangesOrder: true}
	stage.Apply = func(rows []ql.Row) ([]ql.Row, error) {
		for i, r := range rows {
			sid := r.Fields["_stream_id"]
			if i < len(p.contextStreams) {
				sid = p.contextStreams[i]
			}
			if sid == "" {
				return nil, errors.New("context requires _stream_id")
			}
			if byStream[sid] == nil {
				sid = strings.Clone(sid)
				byStream[sid] = map[int64]bool{}
				windows[sid] = span{r.Time, r.Time}
			}
			s := windows[sid]
			windows[sid] = span{min(s.first, r.Time), max(s.last, r.Time)}
			byStream[sid][r.Time] = true
			anchors++
			if first == 0 || r.Time < first {
				first = r.Time
			}
			if last == 0 || r.Time > last {
				last = r.Time
			}
			if err := p.reserve(&used, 128); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}
	stage.Finish = func() ([]ql.Row, error) {
		if len(byStream) == 0 {
			return nil, nil
		}
		// HTTP start/end select the anchors. Adjacent records can predate
		// or follow that interval, but must satisfy the same tenant, policy,
		// hidden fields and extra filters. A server-side time budget also
		// confines the second scan to the initially approved scan bounds.
		lo, hi := first-int64(p.offset), last-int64(p.offset)
		if int64(window) > 0 && lo < math.MinInt64+int64(window) {
			lo = math.MinInt64
		} else {
			lo -= int64(window)
		}
		hi = contextLast(hi, window)
		if hi < math.MaxInt64 {
			hi++
		}
		if p.Request.MaxTimeRange > 0 {
			lo = max(lo, p.Scan.Start)
			end := p.Scan.End
			if end == 0 {
				end = p.Request.Now.Add(-p.offset).UnixNano()
			}
			hi = min(hi, end)
		}
		// Do not turn an exact zero bound into an unrestricted scan.
		if lo == 0 {
			lo = -1
		}
		if hi == 0 {
			hi = 1
		}
		o := store.ScanOptions{Start: lo, End: hi, AllowPartial: p.Request.AllowPartial, Stats: &p.Stats}
		streams := map[string][]ql.Row{}
		err := p.source.Scan(p.env.Context, p.Request.Tenant, o, func(rows []ql.Row) error {
			for _, r := range rows {
				if !allMatch(p.policies, r) {
					continue
				}
				sid := r.Fields["_stream_id"]
				if byStream[sid] == nil {
					continue
				}
				p.redact(r.Fields)
				if !allMatch(p.filters, r) || !p.shift(&r) {
					continue
				}
				// time_window expands each selected stream's complete
				// anchor span, including the gap between two anchors.
				s := windows[sid]
				if (r.Time < s.first && uint64(s.first)-uint64(r.Time) > uint64(window)) ||
					r.Time > contextLast(s.last, window) {
					continue
				}
				if err := p.reserve(&used, estimate(r)); err != nil {
					return err
				}
				detachValues(r)
				streams[sid] = append(streams[sid], r)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		var out []ql.Row
		for _, sid := range slices.Sorted(maps.Keys(streams)) {
			rows := streams[sid]
			slices.SortStableFunc(rows, func(a, b ql.Row) int { return cmp.Compare(a.Time, b.Time) })
			var hits []int
			for i, row := range rows {
				if byStream[sid][row.Time] && p.predicate.Match(row) {
					hits = append(hits, i)
				}
			}
			prev := 0
			for h, i := range hits {
				lo, hi := max(prev, i-before), min(len(rows), i+1+after)
				if h+1 < len(hits) {
					hi = min(hi, hits[h+1])
				}
				out = append(out, rows[lo:hi]...)
				prev = hi
				// The reference terminates every chunk, including the last,
				// only when the initial selection contained multiple anchors.
				if anchors > 1 {
					lastRow := rows[hi-1]
					t := lastRow.Time + 1
					if lastRow.Time == math.MaxInt64 {
						t = math.MaxInt64
					}
					separator := map[string]string{"_msg": "---", "_stream_id": lastRow.Fields["_stream_id"], "_stream": lastRow.Fields["_stream"], "_time": logdata.FormatTime(t)}
					for k := range separator {
						if logdata.Matches(p.Request.Hidden, k) {
							delete(separator, k)
						}
					}
					marker := ql.Row{Time: t, Fields: separator}
					if err := p.reserve(&used, estimate(marker)); err != nil {
						return nil, err
					}
					out = append(out, marker)
				}
			}
		}
		return out, nil
	}
	return stage, nil
}
