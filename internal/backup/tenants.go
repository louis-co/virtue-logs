package backup

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Bound the entire selection, even if every day contains different tenants.
// An oversized inventory must neither prevent recovery nor look complete.
const maxTenantDays = 100_000

type tenantInventory struct {
	days     []map[logdata.Tenant]int64
	entries  int
	overflow bool
}

func (i *tenantInventory) nextDay() func(logdata.Tenant, int64) {
	if i.overflow {
		return nil
	}
	counts := make(map[logdata.Tenant]int64)
	i.days = append(i.days, counts)
	return func(id logdata.Tenant, rows int64) {
		if i.overflow {
			return
		}
		if _, ok := counts[id]; !ok {
			if i.entries == maxTenantDays {
				i.overflow = true
				i.days = nil
				return
			}
			i.entries++
		}
		counts[id] += rows
	}
}

func (i *tenantInventory) report(r *Report) {
	if i.overflow {
		r.Warnings = append(r.Warnings, fmt.Sprintf("Tenant counts omitted because the selection exceeds %d distinct tenant/day pairs. Select a narrower partition prefix.", maxTenantDays))
		return
	}
	totals := make(map[logdata.Tenant]int64)
	for n, counts := range i.days {
		r.Partitions[n].Tenants = tenantSummaries(counts)
		for id, rows := range counts {
			totals[id] += rows
		}
	}
	r.Tenants = tenantSummaries(totals)
}

func tenantSummaries(counts map[logdata.Tenant]int64) []TenantSummary {
	ids := slices.SortedFunc(maps.Keys(counts), func(a, b logdata.Tenant) int {
		return cmp.Or(cmp.Compare(a.Account, b.Account), cmp.Compare(a.Project, b.Project))
	})
	// A verified empty selection has an explicit [] instead of an absent field.
	out := make([]TenantSummary, len(ids))
	for n, id := range ids {
		out[n] = TenantSummary{Tenant: id.String(), Rows: counts[id]}
	}
	return out
}
