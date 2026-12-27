package search

import (
	"errors"
	"runtime"
	"strings"
	"testing"
	"unsafe"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestRetainedLogfmtKeys(t *testing.T) {
	const query = "* | unpack_logfmt fields (k) | fields k"
	for _, suffix := range []string{"", " | sort by (k)"} {
		t.Run(query+suffix, func(t *testing.T) {
			pool := ql.NewMemoryPool(2048)
			mem := pool.Begin()
			defer mem.Release()
			messages := make([]string, 10)
			src := csvSource{scan: func(_ store.ScanOptions, visit func([]ql.Row) error) error {
				for i := range messages {
					messages[i] = "k=v padding=" + strings.Repeat("x", 1<<20)
					if err := visit([]ql.Row{{Fields: map[string]string{"_msg": messages[i]}}}); err != nil {
						return err
					}
				}
				return nil
			}}
			p, err := Compile(t.Context(), src, Request{Query: query + suffix, memory: mem})
			if err != nil {
				t.Fatal(err)
			}
			var rows []ql.Row
			if suffix == "" {
				var result ql.Result
				result, err = p.Collect()
				rows = result.Rows
			} else {
				// Collect would detach the sorted output a second time.
				err = p.Run(func(batch []ql.Row) error {
					rows = append(rows, batch...)
					return nil
				})
			}
			if err != nil || len(rows) != len(messages) {
				t.Fatalf("got %d rows, err %v", len(rows), err)
			}
			for i, row := range rows {
				if len(row.Fields) != 1 || row.Fields["k"] != "v" {
					t.Fatalf("unexpected projected row %d", i)
				}
				for k, v := range row.Fields {
					if unsafe.StringData(k) == unsafe.StringData(messages[i]) || unsafe.StringData(v) == unsafe.StringData(messages[i][2:]) {
						t.Fatalf("row %d retained its source message", i)
					}
				}
			}
		})
	}
}

func TestImplicitPageOwnsKeys(t *testing.T) {
	src := "kv" + strings.Repeat("x", 1<<20)
	p := Plan{implicitPage: true, env: ql.Env{Context: t.Context(), MaxBytes: 1024}}
	stage := p.sortedStage(orderSpec{limit: 1, keys: []orderKey{{name: "_time"}}})
	row := ql.Row{Time: 1, Fields: map[string]string{src[:1]: src[1:2], "_time": "1"}}
	if _, err := stage.Apply([]ql.Row{row}); err != nil {
		t.Fatal(err)
	}
	out, err := stage.Finish()
	if err != nil || len(out) != 1 || out[0].Fields["k"] != "v" {
		t.Fatal(out, err)
	}
	for k, v := range out[0].Fields {
		if unsafe.StringData(k) == unsafe.StringData(src) || unsafe.StringData(v) == unsafe.StringData(src[1:]) {
			t.Fatal("implicit page pinned a source message")
		}
	}
}

func TestSortRejectsBeforeExpandingPartition(t *testing.T) {
	keys := make([]string, 128)
	for i := range keys {
		keys[i] = "k"
	}
	rows := []ql.Row{{Fields: map[string]string{"k": strings.Repeat("x", 64<<10)}}}
	for _, tc := range []struct{ local, shared, rejected int64 }{
		{1024, 32 << 20, 0},
		{32 << 20, 1024, 1},
	} {
		pool := ql.NewMemoryPool(tc.shared)
		p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: tc.local, Memory: pool.Begin()}}
		defer p.env.Memory.Release()
		stage := p.sortedStage(orderSpec{limit: 1, partition: keys})
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := stage.Apply(rows)
		runtime.ReadMemStats(&after)
		if !errors.Is(err, ql.ErrMemory) || pool.Used() != 0 || pool.Rejected() != tc.rejected {
			t.Fatalf("local=%d: error %v, used %d, shared rejections %d", tc.local, err, pool.Used(), pool.Rejected())
		}
		// One unbounded tuple alone costs over 8 MiB. Allow ample room
		// for unrelated allocations while measuring the whole process.
		n := after.TotalAlloc - before.TotalAlloc
		t.Logf("local=%d shared=%d: allocated %d bytes before rejection", tc.local, tc.shared, n)
		if n > 1<<20 {
			t.Fatalf("allocated %d bytes before rejecting the partition", n)
		}
	}
}

func TestSortPartitionTupleOrder(t *testing.T) {
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: 4096}}
	stage := p.sortedStage(orderSpec{keys: []orderKey{{name: "_time"}}, limit: 1, partition: []string{"a", "b"}})
	// Identical concatenations must stay separate. The length prefix
	// orders one-byte "z" before two-byte "ab" regardless of hash order.
	_, err := stage.Apply([]ql.Row{
		{Time: 4, Fields: map[string]string{"a": "ab", "b": "c"}},
		{Time: 3, Fields: map[string]string{"a": "z", "b": "\x00"}},
		{Time: 2, Fields: map[string]string{"a": "a", "b": "bc"}},
		{Time: 1, Fields: map[string]string{"a": "ab", "b": "c"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	out, err := stage.Finish()
	if err != nil || len(out) != 3 || out[0].Time != 2 || out[1].Time != 3 || out[2].Time != 1 {
		t.Fatal(out, err)
	}
}

func TestSortDuplicatePartitionAtBudget(t *testing.T) {
	keys := []string{"k", "k"}
	fields := map[string]string{"k": strings.Repeat("x", 128)}
	row := ql.Row{Time: 2, Fields: fields}
	limit := 96 + int64(len(encodeTuple(fields, keys, 0))) + estimate(row)
	pool := ql.NewMemoryPool(limit)
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: limit, Memory: pool.Begin()}}
	defer p.env.Memory.Release()
	stage := p.sortedStage(orderSpec{keys: []orderKey{{name: "_time"}}, limit: 1, partition: keys})
	for _, ts := range []int64{2, 3, 1} {
		if _, err := stage.Apply([]ql.Row{{Time: ts, Fields: map[string]string{"k": fields["k"]}}}); err != nil {
			t.Fatal(err)
		}
	}
	out, err := stage.Finish()
	if err != nil || len(out) != 1 || out[0].Time != 1 || pool.Used() != limit || pool.Rejected() != 0 {
		t.Fatalf("got %v, err %v, used %d, rejected %d", out, err, pool.Used(), pool.Rejected())
	}
}
