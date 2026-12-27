package cluster

import (
	"cmp"
	"context"
	"encoding/binary"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

type vlRowPlan struct {
	keys        []string
	desc        []bool
	limit       int
	group, hits bool
}

var (
	vlSort    = regexp.MustCompile(`^sort by \(([^()]+)\)( desc)?(?: limit ([1-9][0-9]{0,8}))?$`)
	vlUniq    = regexp.MustCompile(`^uniq by \(([^()]+)\)( with hits)?$`)
	vlTop     = regexp.MustCompile(`^stats by \(([^()]+)\) count\(\*\) as hits$`)
	vlRowText = regexp.MustCompile(`^([A-Za-z][A-Za-z_ /.-]*)(0|[1-9][0-9]{0,14})?$`)
)

// The release rewrites top to a plain grouped count. Its hits are decimal
// row values, unlike the binary intermediate states of stats_remote.
func compileVLRows(stage string, fields []string) *vlRowPlan {
	p := &vlRowPlan{}
	var raw string
	var reverse bool
	if m := vlSort.FindStringSubmatch(stage); m != nil {
		raw, reverse = m[1], m[2] != ""
		p.limit, _ = strconv.Atoi(m[3])
	} else if m := vlUniq.FindStringSubmatch(stage); m != nil {
		raw, p.group, p.hits = m[1], true, m[2] != ""
	} else if m := vlTop.FindStringSubmatch(stage); m != nil {
		raw, p.group, p.hits = m[1], true, true
	} else {
		return nil
	}
	for token := range strings.SplitSeq(raw, ", ") {
		name, desc := strings.CutSuffix(token, " desc")
		if !vlStatsName(name) || desc && p.group || len(p.keys) >= ql.MaxCountFields {
			return nil
		}
		name = strings.Trim(name, `"`)
		if name == "_stream" || name == "_stream_id" || name == "hits" && p.hits ||
			slices.Contains(p.keys, name) || fields != nil && !slices.Contains(fields, name) {
			return nil
		}
		p.keys = append(p.keys, name)
		p.desc = append(p.desc, desc != reverse)
	}
	return p
}

// Missing < numbers < text. Compare a text prefix before its optional
// integer suffix: the release orders a, a2, a10, a-2, aa in that order.
// Only admit numbers which retain their spelling in typed and text blocks.
type vlRowValue struct {
	prefix string
	number float64
}

func parseVLRowValue(raw string) (vlRowValue, error) {
	if raw == "" {
		return vlRowValue{number: math.Inf(-1)}, nil
	}
	if len(raw) > 1024 {
		return vlRowValue{}, errVLReadData
	}
	if m := vlRowText.FindStringSubmatch(raw); m != nil {
		if strings.EqualFold(raw, "inf") || strings.EqualFold(raw, "infinity") || strings.EqualFold(raw, "nan") {
			return vlRowValue{}, errVLReadData
		}
		n := int64(-1)
		if m[2] != "" {
			n, _ = strconv.ParseInt(m[2], 10, 64)
		}
		return vlRowValue{prefix: m[1], number: float64(n)}, nil
	}
	n, numeric, err := vlStatsNumber(raw)
	if err != nil || !numeric || strconv.FormatFloat(n, 'f', -1, 64) != raw {
		return vlRowValue{}, errVLReadData
	}
	return vlRowValue{number: n}, nil
}

// Sort indices over the bounded scan. A group is a run of equal keys, so
// even for all-distinct input we need no per-group maps or copied strings.
func (p *vlRowPlan) write(ctx context.Context, rows []logdata.Row, fields []string, frame *[]byte, finishBlock func() error) error {
	width := len(p.keys)
	// Budget for indices and key descriptors, including slice headroom.
	if len(rows)*(16+width*24) > vlReadBytes {
		return errVLReadLimit
	}
	order := make([]int, len(rows))
	values := make([]vlRowValue, len(rows)*width)
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		order[i] = i
		for j, name := range p.keys {
			if name == "_time" {
				continue
			}
			v, err := parseVLRowValue(row.Fields[name])
			if err != nil {
				return err
			}
			values[i*width+j] = v
		}
	}
	compare := func(a, b int) int {
		for j, name := range p.keys {
			var c int
			if name == "_time" {
				c = cmp.Compare(rows[a].Time, rows[b].Time)
			} else {
				x, y := values[a*width+j], values[b*width+j]
				c = cmp.Compare(x.prefix, y.prefix)
				if c == 0 {
					c = cmp.Compare(x.number, y.number)
				}
			}
			if c != 0 {
				if p.desc[j] {
					return -c
				}
				return c
			}
		}
		return 0
	}
	slices.SortStableFunc(order, compare)
	if p.limit > 0 && p.limit < len(order) {
		order = order[:p.limit]
	}
	for len(order) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, hits := 1, 0
		if p.group {
			fields = p.keys
			for n < len(order) && compare(order[0], order[n]) == 0 {
				n++
			}
			if p.hits {
				hits = n
			}
		}
		*frame = vlRowBlock(*frame, rows[order[0]], fields, hits)
		if err := finishBlock(); err != nil {
			return err
		}
		order = order[n:]
	}
	return ctx.Err()
}

func vlRowBlock(dst []byte, row logdata.Row, fields []string, hits int) []byte {
	if fields == nil {
		fields = slices.Sorted(maps.Keys(row.Fields))
	}
	columns := len(fields)
	if hits > 0 {
		columns++
	}
	dst = binary.AppendUvarint(append(dst, 0, 1), uint64(columns))
	for _, key := range fields {
		dst = vlConstant(dst, key, row.Fields[key])
	}
	if hits > 0 {
		dst = vlConstant(dst, "hits", strconv.Itoa(hits))
	}
	return dst
}
