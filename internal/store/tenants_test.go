package store

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestTenantDiscoveryBudget(t *testing.T) {
	db := openTest(t, t.TempDir(), testOptions())
	at := testTime.UnixNano()
	ids := []logdata.Tenant{tenantA, tenantB, {Account: 6}}
	for _, id := range ids {
		requireOK(t, db.WriteStrict(t.Context(), id, []logdata.Row{testRow(id, at, "first"), testRow(id, at+20, "last")}))
	}
	requireOK(t, db.WriteStrict(t.Context(), tenantA, []logdata.Row{testRow(tenantA, at+10, "middle")}))
	verify := func() {
		t.Helper()
		for _, limit := range []int{1, 2, -1} {
			got, err := db.TenantsLimited(t.Context(), at, at+21, limit)
			if !errors.Is(err, ErrTooManyTenants) || got != nil {
				t.Fatalf("partial result with limit %d: %v %v", limit, got, err)
			}
		}
		for _, limit := range []int{0, 3} {
			got, err := db.TenantsLimited(t.Context(), at, at+21, limit)
			requireOK(t, err)
			if !slices.Equal(got, ids) {
				t.Fatalf("limit %d got %v", limit, got)
			}
			got, err = db.TenantsLimited(t.Context(), at+10, at+11, limit)
			requireOK(t, err)
			if !slices.Equal(got, ids[:1]) {
				t.Fatal("included a tenant without an event in range", got)
			}
			got, err = db.TenantsLimited(t.Context(), at+11, at+20, limit)
			requireOK(t, err)
			if got == nil || len(got) != 0 {
				t.Fatal("expected an empty list")
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if got, err := db.Tenants(ctx, at, at+21); !errors.Is(err, context.Canceled) || got != nil {
			t.Fatal("canceled scan returned results", got, err)
		}
	}
	verify()
	requireOK(t, db.Flush())
	verify()
	// After flushing, the window overlaps all three on-disk block ranges.
	// It must not allocate a candidate set larger than the requested bound,
	// even though only a single project has an actual row in that window.
	if got, err := db.TenantsLimited(t.Context(), at+10, at+11, 2); !errors.Is(err, ErrTooManyTenants) || got != nil {
		t.Fatal("did not cap unresolved block candidates", got, err)
	}
}
