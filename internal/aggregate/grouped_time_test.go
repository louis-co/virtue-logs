package aggregate

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestTimeGroupsTransferToRows(t *testing.T) {
	base := testBaseTime.UnixNano()
	event := func(key string, delta int64) ql.Row {
		return makeRow(base+delta, map[string]string{"node": key})
	}
	cold := openTestStore(t, []ql.Row{event("old", 8), event("old", 7), event("raw", 30), event("promote", 3), event("", 4)}, nil, nil)
	packed := openTestStore(t, nil, nil, buildPackedBatch([]ql.Row{event("raw", 1), event("old", 1000), event("a\x00b", 3), event("packed", 0)}))
	// A raw row can come from a custom producer with a noncanonical _time.
	// Make the stored text win for one group and lose for a different group.
	raw := []ql.Row{event("old", 4), event("raw", -5), event("fresh", 60), event("promote", 40)}
	raw[1].Fields["_time"] = time.Unix(0, base-5).In(time.FixedZone("alt", 3600)).Format(time.RFC3339Nano)
	raw[0].Fields["_time"] = time.Unix(0, base+4).In(time.FixedZone("alt", -3600)).Format(time.RFC3339Nano)
	for i := range 1025 {
		raw = append(raw, event(fmt.Sprintf("n%d", i%11), int64(i)))
	}
	pending := openTestStore(t, nil, raw, nil)
	for _, tc := range []struct {
		name    string
		sources []*store.DB
		typed   bool
	}{
		{"immutable-then-packed", []*store.DB{cold, packed}, true},
		{"packed-then-immutable", []*store.DB{packed, cold}, true},
		{"raw-in-middle", []*store.DB{cold, pending, packed}, false},
		{"raw-first", []*store.DB{pending, cold, packed}, false},
		{"raw-last", []*store.DB{packed, cold, pending}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, metrics := range []string{"min(_time) lo", "max(_time) hi", "max(_time) hi, min(_time) lo", "max(_time) hi, max(_time) other"} {
				newStage := func() ql.Stage {
					stage, err := Compile("by (node) "+metrics, ql.Env{Context: t.Context()})
					if err != nil || stage.TimeGroups == nil {
						t.Fatalf("%s: %v", metrics, err)
					}
					return stage
				}
				typed, original := newStage(), newStage()
				for _, db := range tc.sources {
					err := db.ScanBlocks(t.Context(), testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
						sel, err := b.SelectTime(0, 0)
						if err != nil {
							return err
						}
						rows, err := b.Rows(sel, original.Needs, false)
						if err != nil {
							return err
						}
						if _, err := original.Apply(rows); err != nil {
							return err
						}
						return typed.TimeGroups.Consume(b, sel)
					})
					if err != nil {
						t.Fatal(err)
					}
				}
				groups, ok, err := typed.TimeGroups.Finish()
				if err != nil || ok != tc.typed {
					t.Fatalf("%s: typed=%t, err=%v", metrics, ok, err)
				}
				want, err := original.Finish()
				if err != nil || len(want) == 0 {
					t.Fatal(err)
				}
				if !ok {
					got, err := typed.Finish()
					if err != nil || !reflect.DeepEqual(got, want) {
						t.Fatalf("%s: %v\ngot %v\nwant %v", metrics, err, got, want)
					}
					continue
				}
				if len(groups) != len(want) {
					t.Fatalf("got %d groups, want %d", len(groups), len(want))
				}
				for i, g := range groups {
					r := want[i]
					if g.Label != r.Fields["node"] || g.Size != r.Size() {
						t.Fatalf("unexpected group %d, got %+v want %v (%d B)", i, g, r, r.Size())
					}
					for j, name := range typed.Metrics {
						if logdata.FormatTime(g.Times[j]) != r.Fields[name] {
							t.Fatalf("unexpected %s: %+v want %v", name, g, r)
						}
					}
				}
				if _, _, err := typed.TimeGroups.Finish(); err == nil {
					t.Fatal("group reducer finished twice")
				}
				if _, err := typed.Finish(); err == nil {
					t.Fatal("ordinary reducer allowed a second finish")
				}
			}
		})
	}
}

func TestTimeGroupsEligibility(t *testing.T) {
	for _, query := range []string{
		"stats min(_time) low",
		"stats by (node, zone) min(_time)",
		"stats by (node:5) max(_time)",
		"stats by (_time:1d) max(_time)",
		"stats by (node) min(x)",
		"stats by (node) max(_time) one, min(_time) two, min(_time) three",
		"stats by (node) max(_time) one, count() two",
		"running_stats by (node) max(_time) one",
	} {
		s, err := Compile(query, ql.Env{})
		if err != nil || s.TimeGroups != nil {
			t.Error(query, err)
		}
	}
}

func TestTimeGroupsCancelAtFinish(t *testing.T) {
	db := openTestStore(t, []ql.Row{makeRow(testBaseTime.UnixNano(), map[string]string{"node": "a"})}, nil, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stage, err := Compile("stats by (node) max(_time)", ql.Env{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	err = db.ScanBlocks(ctx, testTenant, store.ScanOptions{}, func(b *store.ColumnBlock) error {
		sel, err := b.SelectTime(0, 0)
		if err != nil {
			return err
		}
		return stage.TimeGroups.Consume(b, sel)
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, _, err := stage.TimeGroups.Finish(); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v after cancellation", err)
	}
}
