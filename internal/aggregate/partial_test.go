package aggregate

import (
	"context"
	"errors"
	"math"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestCountStates(t *testing.T) {
	input := fixture(t)
	for _, query := range []string{
		"count()",
		"stats count() n, count_empty(foo) missing, rate() r",
		"stats count() if (app:=api) web, sum_len(_msg) size",
		"stats by (app) count(foo*) n, count_empty(ms,trace) absent",
		"stats by (_time:1m offset 500ms,app) count() n, rate() r",
		"stats by (_time:month,ms:5) count() n, sum_len(ms,app) bytes",
	} {
		env := ql.Env{Compile: exact, Start: 1, End: int64(17 * time.Second)}
		want := execute(t, stage(t, query, env), input)
		root := stage(t, query, env)
		if root.Counts == nil {
			t.Fatalf("unsupported %q", query)
		}
		// Pass an ordinary input batch, an empty worker, two downstream
		// stages and finally more ordinary input through the same state.
		if _, err := root.Apply(input[:1]); err != nil {
			t.Fatal(err)
		}
		for _, part := range [][]ql.Row{nil, input[1:3], input[3 : len(input)-1]} {
			leaf := stage(t, query, env)
			mid := stage(t, query, env)
			if _, err := leaf.Apply(part); err != nil {
				t.Fatal(err)
			}
			if err := leaf.Counts.DrainCounts(true, mid.Counts.MergeCounts); err != nil {
				t.Fatal(err)
			}
			if err := mid.Counts.DrainCounts(true, root.Counts.MergeCounts); err != nil {
				t.Fatal(err)
			}
		}
		got := execute(t, root, input[len(input)-1:])
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%q: got %v, want %v", query, got, want)
		}
	}
	for _, q := range []string{"stats count(), sum(ms)", "stats max(ms)", "stats count_uniq(app)", "stats avg(ms)", "stats any(ms)", "running_stats count()", "total_stats count()"} {
		if stage(t, q, ql.Env{}).Counts != nil {
			t.Fatalf("unsafe partial %q", q)
		}
	}
}

func TestCountStateLimits(t *testing.T) {
	makeState := func() ql.CountReducer { return stage(t, "stats by (id) count() n", ql.Env{}).Counts }
	for _, part := range []ql.CountGroup{
		{}, {Labels: []string{"x"}}, {Values: []uint64{1}},
		{Time: 1, Labels: []string{"x"}, Values: []uint64{1}},
	} {
		if makeState().MergeCounts([]ql.CountGroup{part}) == nil {
			t.Fatal("accepted malformed partial group")
		}
	}
	timed := stage(t, "stats by (_time:1m) count()", ql.Env{}).Counts
	if timed.MergeCounts([]ql.CountGroup{{Labels: []string{"invalid"}, Values: []uint64{3}}}) == nil {
		t.Fatal("accepted mismatched time")
	}
	x := makeState()
	if err := x.MergeCounts([]ql.CountGroup{{Labels: []string{"x"}, Values: []uint64{math.MaxUint64}}}); err != nil {
		t.Fatal(err)
	}
	if err := x.MergeCounts([]ql.CountGroup{{Labels: []string{"x"}, Values: []uint64{1}}}); err == nil {
		t.Fatal("wrapped count")
	}
	ctx, cancel := context.WithCancel(t.Context())
	canceled := stage(t, "count()", ql.Env{Context: ctx}).Counts
	cancel()
	if err := canceled.MergeCounts([]ql.CountGroup{{Values: []uint64{1}}}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestIntermediateCountsDrain(t *testing.T) {
	st := stage(t, "stats by (id) count() n", ql.Env{MaxBytes: 2 << 20})
	var batches, received int
	check := func(v []ql.CountGroup) error {
		if len(v) == 0 || len(v) > 512 {
			t.Fatal("batch length", len(v))
		}
		for _, g := range v {
			if g.Labels[0] != strconv.Itoa(received) || g.Values[0] != 1 {
				t.Fatalf("out of order or repeated group %+v", g)
			}
			received++
		}
		batches++
		return nil
	}
	for i := range 5000 {
		if _, err := st.Apply([]ql.Row{{Fields: map[string]string{"id": strconv.Itoa(i)}}}); err != nil {
			t.Fatal(err)
		}
		if err := st.Counts.DrainCounts(false, check); err != nil {
			t.Fatal(err)
		}
	}
	if batches < 3 {
		t.Fatal("no intermediate spill")
	}
	if err := st.Counts.DrainCounts(true, check); err != nil || received != 5000 {
		t.Fatal(received, err)
	}
	if err := st.Counts.DrainCounts(true, check); err == nil {
		t.Fatal("allowed second drain")
	}
}
