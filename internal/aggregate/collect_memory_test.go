package aggregate

import (
	"errors"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestObjectRepeatedKeysReserveBeforeClone(t *testing.T) {
	// One borrowed value expands to 16 MiB if a rejected row is copied.
	order := make([]sortField, 256)
	for i := range order {
		order[i].name = "key"
	}
	row := map[string]string{"key": strings.Repeat("k", 64<<10), "msg": "small"}
	m := metric{fields: []field{{name: "msg"}}}
	pool := ql.NewMemoryPool(1024)
	r := run{plan: &plan{env: ql.Env{Context: t.Context(), MaxBytes: 32 << 20, Memory: pool.Begin()}}}
	defer r.env.Memory.Release()
	test := func(n int) float64 {
		o := objects{order: order[:n]}
		return testing.AllocsPerRun(5, func() {
			if err := o.add(&r, &m, row); !errors.Is(err, ql.ErrMemory) || o.Len() != 0 || r.used != 0 || pool.Used() != 0 {
				t.Fatalf("failed reservation retained an object: %v", err)
			}
		})
	}
	// Do not depend on the exact number of allocations made by encoding/json.
	// With a fixed key slice, additional borrowed strings cost no allocations.
	few, many := test(1), test(len(order))
	if many > few+16 {
		t.Fatalf("rejection copied repeated keys: %.0f vs %.0f allocations", many, few)
	}
}
