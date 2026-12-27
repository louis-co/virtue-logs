package search

import (
	"fmt"
	"maps"
	"math"
	"slices"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Keep grouped timestamps typed through a single calculation when an
// explicit projection keeps only its output and the original group. The
// ranking must be bounded and have explicit keys and no partitions. All
// other plans retain the normal Finish, Apply and transformation checks.
func (p *Plan) runTimeRanking(db *store.DB, emit func([]ql.Row) error) (bool, error) {
	if len(p.stages) < 4 || p.Request.Step != 0 {
		return false, nil
	}
	stats, calc, keep := p.stages[0], p.stages[1], p.stages[2]
	if stats.TimeGroups == nil || calc.TimeMath == nil || len(stats.Groups) != 1 || len(calc.Metrics) != 1 ||
		(keep.Name != "keep" && keep.Name != "fields") || len(keep.Needs) != 2 {
		return false, nil
	}
	key, dest := stats.Groups[0], calc.Metrics[0]
	if dest == key || slices.Contains(stats.Metrics, dest) || !slices.Contains(keep.Needs, key) || !slices.Contains(keep.Needs, dest) {
		return false, nil
	}
	compute := calc.TimeMath(stats.Metrics)
	if compute == nil {
		return false, nil
	}
	err := p.visitColumns(db, 0, func(b *store.ColumnBlock, s store.Selection) error {
		if err := stats.TimeGroups.Consume(b, s); err != nil {
			return fmt.Errorf("%s: %w", stats.Name, err)
		}
		return nil
	})
	if err != nil {
		return true, err
	}
	groups, ok, err := stats.TimeGroups.Finish()
	if err != nil {
		return true, fmt.Errorf("%s: %w", stats.Name, err)
	}
	if !ok {
		return true, p.finish(emit)
	}
	if err := compute(groups); err != nil {
		return true, fmt.Errorf("%s: %w", calc.Name, err)
	}
	// Only materialize candidates that can enter the existing ranking
	// heap. Later ties cannot displace an earlier winner. The ordinary
	// stage still owns admission, memory charges, ordering and rank.
	o := p.groupOrder
	size := o.spec.limit + o.spec.offset
	probe := ranked{row: ql.Row{Fields: make(map[string]string, 2)}, seq: math.MaxInt64}
	var one [1]ql.Row
	for i := range groups {
		if err := p.env.Context.Err(); err != nil {
			return true, err
		}
		g := &groups[i]
		probe.row.Fields[key] = g.Label
		probe.row.Fields[dest] = g.Value
		if heap := o.bucket(); heap != nil && len(heap.items) >= size && heap.compare(probe, heap.items[0]) >= 0 {
			continue
		}
		one[0] = ql.Row{Fields: maps.Clone(probe.row.Fields)}
		if g.Label == "" {
			delete(one[0].Fields, key)
		}
		if err := p.push(3, one[:], emit); err != nil {
			return true, err
		}
	}
	return true, p.finishFrom(3, emit)
}
