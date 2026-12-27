package search

import (
	"cmp"
	"errors"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestDeferredPageHeap(t *testing.T) {
	rng := rand.New(rand.NewPCG(98, 464))
	for _, n := range []int{0, 1, 6, 7, 8, 16, 161} {
		for _, desc := range []bool{false, true} {
			for _, partition := range []bool{false, true} {
				p := &Plan{implicitPage: !partition, env: ql.Env{Context: t.Context(), MaxBytes: 4 << 20}}
				spec := orderSpec{limit: 5, offset: 2, keys: []orderKey{{name: "_time", desc: desc}}}
				if partition {
					spec.partition = []string{"part"}
					spec.rank = "rank"
				}
				stage := p.sortedStage(spec)
				rows := make([]ql.Row, n)
				partitions := map[string][]ql.Row{}
				for j := range rows {
					part := ""
					if partition {
						part = strconv.Itoa(j % 3)
					}
					text := "log-" + strconv.Itoa(j)
					if j%12 == 0 {
						text = strings.Repeat("x", 4100) + text
					}
					ts := int64(1 + rng.IntN(8))
					row := ql.Row{Time: ts, Fields: map[string]string{"part": part, "_time": strconv.FormatInt(ts, 10), "_msg": text, "id": strconv.Itoa(j)}}
					rows[j] = row
					partitions[part] = append(partitions[part], row)
				}
				for _, batch := range [][]ql.Row{rows[:n/3], rows[n/3:]} {
					if out, err := stage.Apply(batch); err != nil || len(out) > 0 {
						t.Fatal("unexpected partial page", err, out)
					}
				}
				output, err := stage.Finish()
				if err != nil {
					t.Fatal(err)
				}
				idx := 0
				for _, part := range []string{"", "0", "1", "2"} {
					want := partitions[part]
					slices.SortStableFunc(want, func(a, b ql.Row) int {
						if desc {
							return cmp.Compare(b.Time, a.Time)
						}
						return cmp.Compare(a.Time, b.Time)
					})
					for j := spec.offset; j < min(len(want), spec.limit+spec.offset); j++ {
						if idx >= len(output) || output[idx].Fields["id"] != want[j].Fields["id"] || output[idx].Time != want[j].Time {
							t.Fatalf("page mismatch n=%d desc=%t partition=%t pos=%d", n, desc, partition, idx)
						}
						if partition && output[idx].Fields["rank"] != strconv.Itoa(j+1) {
							t.Fatal("wrong rank")
						}
						idx++
					}
				}
				if len(output) != idx {
					t.Fatal("unexpected trailing rows")
				}
			}
		}
	}
}

func TestPageBudgetOnReplacement(t *testing.T) {
	cheap := ql.Row{Time: 2, Fields: map[string]string{"x": "a", "message": "small"}}
	large := ql.Row{Time: 1, Fields: map[string]string{"x": "a", "message": strings.Repeat("large", 200)}}
	for _, limit := range []int64{96 + estimate(cheap) - 1, 96 + estimate(cheap), 96 + estimate(large)} {
		p := &Plan{implicitPage: true, env: ql.Env{Context: t.Context(), MaxBytes: limit}}
		stage := p.sortedStage(orderSpec{limit: 1, keys: []orderKey{{name: "_time"}}})
		_, err := stage.Apply([]ql.Row{cheap})
		if limit < 96+estimate(cheap) {
			if !errors.Is(err, ErrMemory) {
				t.Fatal("unbudgeted initial row", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		_, err = stage.Apply([]ql.Row{large})
		if limit < 96+estimate(large) {
			if !errors.Is(err, ErrMemory) {
				t.Fatal("unbudgeted replacement", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		out, err := stage.Finish()
		if err != nil || len(out) != 1 || out[0].Fields["message"] != large.Fields["message"] {
			t.Fatal("incorrect result", err)
		}
	}
}
