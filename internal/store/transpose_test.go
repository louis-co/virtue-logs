package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Differential tests keep the input buffers alive after transposition.
func buildColumns(_ logdata.Tenant, batches []batch, rows []rowOrder) map[string]*colBuilder {
	return transposeRows(batches, rows, nil)
}

// legacyBuildColumns reproduces the existing transposition loop from block.go
// verbatim so differential tests and benchmarks compare before vs after.
func legacyBuildColumns(_ logdata.Tenant, batches []batch, rows []rowOrder) map[string]*colBuilder {
	if len(rows) == 0 {
		return map[string]*colBuilder{"_time": {varied: true}}
	}
	timeColumn := &colBuilder{varied: true}
	cols := map[string]*colBuilder{"_time": timeColumn}
	prev := rows[0].Time
	type binding struct {
		batch *logdata.PackedRows
		col   *colBuilder
	}
	var byName []binding
	for i, r := range rows {
		timeColumn.data = binary.AppendUvarint(timeColumn.data, uint64(r.Time-prev))
		prev = r.Time
		source := &batches[r.source]
		if p := source.packed; p != nil {
			if len(byName) < len(p.Names) {
				byName = make([]binding, max(2*len(byName), len(p.Names)))
			}
			var from, offset uint32
			if r.index > 0 {
				from = p.Rows[r.index-1].End
				if from > 0 {
					offset = p.Fields[from-1].End
				}
			}
			for _, f := range p.Fields[from:p.Rows[r.index].End] {
				slot := &byName[f.Name]
				if slot.batch != p {
					key := p.Names[f.Name]
					c := cols[key]
					if c == nil {
						c = &colBuilder{}
						cols[key] = c
					}
					*slot = binding{p, c}
				}
				slot.col.addBytes(i, p.Data[offset:f.End])
				offset = f.End
			}
			continue
		}
		for k, v := range source.rows[r.index].Fields {
			if k == "_time" || k == "_stream_id" || v == "" {
				continue
			}
			c := cols[k]
			if c == nil {
				c = &colBuilder{}
				cols[k] = c
			}
			c.add(i, v)
		}
	}
	return cols
}

func assertColsEquivalent(t *testing.T, label string, tenant logdata.Tenant, batches []batch, rows []rowOrder) {
	t.Helper()
	want := legacyBuildColumns(tenant, batches, rows)
	got := buildColumns(tenant, batches, rows)

	if len(got) != len(want) {
		t.Fatalf("%s: column count mismatch: got %d, want %d", label, len(got), len(want))
	}
	n := len(rows)
	for name, wc := range want {
		gc, ok := got[name]
		if !ok {
			t.Fatalf("%s: missing column %q", label, name)
		}
		if name == "_time" {
			if !bytes.Equal(gc.data, wc.data) || !gc.varied || gc.count != 0 || gc.last != 0 {
				t.Fatalf("%s: _time mismatch: got (len=%d varied=%v count=%d last=%d), want (len=%d varied=%v count=%d last=%d)",
					label, len(gc.data), gc.varied, gc.count, gc.last, len(wc.data), wc.varied, wc.count, wc.last)
			}
			continue
		}
		wantConst := !wc.varied && wc.last == n && len(wc.constant) <= 512
		gotConst := !gc.varied && gc.last == n && len(gc.constant) <= 512
		if wantConst != gotConst {
			t.Fatalf("%s: column %q const detection mismatch: got %v (varied=%v last=%d len=%d), want %v (varied=%v last=%d len=%d)",
				label, name, gotConst, gc.varied, gc.last, len(gc.constant), wantConst, wc.varied, wc.last, len(wc.constant))
		}
		if gc.count != wc.count || gc.last != wc.last {
			t.Fatalf("%s: column %q count/last mismatch: got (%d,%d), want (%d,%d)",
				label, name, gc.count, gc.last, wc.count, wc.last)
		}
		if wantConst {
			if gc.constant != wc.constant {
				t.Fatalf("%s: column %q constant mismatch: got %q, want %q", label, name, gc.constant, wc.constant)
			}
			if gc.data != nil {
				t.Fatalf("%s: column %q constant should not allocate data (got len=%d)", label, name, len(gc.data))
			}
		} else {
			if !bytes.Equal(gc.data, wc.data) {
				t.Fatalf("%s: column %q data mismatch: got %d bytes, want %d bytes", label, name, len(gc.data), len(wc.data))
			}
			if cap(gc.data) != len(gc.data) {
				t.Fatalf("%s: column %q data slice not tight 3-index capped: len=%d cap=%d", label, name, len(gc.data), cap(gc.data))
			}
		}
	}

	if n == 0 {
		return
	}

	// Verify bit-for-bit identical encoded block and payload against encodeBlock.
	var wantBuf, gotBuf bytes.Buffer
	expected := block{Tenant: tenant, Rows: n, First: rows[0].Time, Last: rows[n-1].Time}
	wantBlock, err := encodeColumns(&wantBuf, expected, want)
	if err != nil {
		t.Fatal(err)
	}
	gotBlock, err := encodeBlock(&gotBuf, tenant, batches, rows)
	if err != nil {
		t.Fatal(err)
	}
	gotPayload := gotBuf.Bytes()
	if !bytes.Equal(gotPayload, wantBuf.Bytes()) || !reflect.DeepEqual(gotBlock, wantBlock) {
		t.Fatalf("%s: encoded data or index changed", label)
	}
	// Also verify decodeBlock round-trip on the encoded bytes.
	if _, hasStream := got["_stream"]; hasStream {
		decoded, err := decodeBlock(t.Context(), bytes.NewReader(gotPayload), gotBlock, ScanOptions{})
		if err != nil {
			t.Fatalf("%s: decodeBlock failed: %v", label, err)
		}
		wantDecoded, err := decodeBlock(t.Context(), bytes.NewReader(wantBuf.Bytes()), wantBlock, ScanOptions{})
		if err != nil {
			t.Fatalf("%s: want decodeBlock failed: %v", label, err)
		}
		if len(decoded) != len(wantDecoded) {
			t.Fatalf("%s: decoded row count mismatch: %d vs %d", label, len(decoded), len(wantDecoded))
		}
		for i := range wantDecoded {
			if decoded[i].Time != wantDecoded[i].Time || !maps.Equal(decoded[i].Fields, wantDecoded[i].Fields) {
				t.Fatalf("%s: decoded row %d mismatch", label, i)
			}
		}
	}
}

func makeDenseDataset(seed uint64, n int, numConst, numVaried int) []logdata.Row {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	base := testTime.UnixNano()
	constKeys := make([]string, numConst)
	constVals := make([]string, numConst)
	for c := range numConst {
		constKeys[c] = fmt.Sprintf("const_%02d", c)
		constVals[c] = fmt.Sprintf("cluster-us-east-1-service-%02d-v1.2.3", c)
	}
	levels := []string{"debug", "info", "warn", "error"}
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	rows := make([]logdata.Row, n)
	ts := base
	for i := range n {
		ts += rng.Int64N(50_000)
		fields := make(map[string]string, numConst+numVaried+4)
		fields["_time"] = logdata.FormatTime(ts)
		fields["_stream"] = `{env="prod",service="api",region="us-east-1"}`
		fields["_stream_id"] = logdata.StreamID(tenantA, fields["_stream"])
		fields["_msg"] = fmt.Sprintf("handled %s /api/v1/items/%d status=%d took=%dms req=%016x",
			methods[i%len(methods)], rng.IntN(100000), 200+(i%5)*100, rng.IntN(500), rng.Uint64())
		for c := range numConst {
			fields[constKeys[c]] = constVals[c]
		}
		for v := range numVaried {
			switch v % 5 {
			case 0:
				fields[fmt.Sprintf("dict_%02d", v)] = levels[rng.IntN(len(levels))]
			case 1:
				fields[fmt.Sprintf("int_%02d", v)] = strconv.Itoa(1000 + rng.IntN(50000))
			case 2:
				fields[fmt.Sprintf("hex_%02d", v)] = fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())
			case 3:
				fields[fmt.Sprintf("tpl_%02d", v)] = fmt.Sprintf("worker-%d processed batch %d in %dms", i%16, i, rng.IntN(200))
			default:
				if rng.IntN(4) == 0 {
					fields[fmt.Sprintf("sparse_%02d", v)] = fmt.Sprintf("val-%d-%d", v, rng.IntN(1000))
				}
			}
		}
		rows[i] = logdata.Row{Time: ts, Fields: fields}
	}
	return rows
}

func makeWideSparseDataset(seed uint64, n int, sparseKeys int, keysPerRow int) []logdata.Row {
	rng := rand.New(rand.NewPCG(seed, seed^0x517cc1b727220a95))
	base := testTime.UnixNano()
	keyNames := make([]string, sparseKeys)
	for k := range sparseKeys {
		keyNames[k] = fmt.Sprintf("attr.nested.field_%04d", k)
	}
	rows := make([]logdata.Row, n)
	ts := base
	for i := range n {
		ts += rng.Int64N(10_000)
		fields := make(map[string]string, keysPerRow+8)
		fields["_time"] = logdata.FormatTime(ts)
		fields["_stream"] = `{env="prod",service="ingest"}`
		fields["_stream_id"] = logdata.StreamID(tenantA, fields["_stream"])
		fields["_msg"] = fmt.Sprintf("event %d code=%d", i, rng.IntN(500))
		fields["service"] = "ingest"
		fields["env"] = "prod"
		fields["host"] = "node-042"
		fields["seq"] = strconv.Itoa(i)
		for range keysPerRow {
			k := keyNames[rng.IntN(sparseKeys)]
			fields[k] = fmt.Sprintf("v-%d-%d", i, rng.IntN(1000))
		}
		rows[i] = logdata.Row{Time: ts, Fields: fields}
	}
	return rows
}

func TestBuildColumnsEdgeCasesAndDifferential(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		got := buildColumns(tenantA, nil, nil)
		if len(got) != 1 || got["_time"] == nil || !got["_time"].varied || len(got["_time"].data) != 0 {
			t.Fatalf("unexpected empty result: %+v", got)
		}
	})

	t.Run("single_row_packed_and_ordinary", func(t *testing.T) {
		rows := makeDenseDataset(1, 1, 5, 5)
		bRows := []batch{{tenant: tenantA, rows: rows}}
		assertColsEquivalent(t, "single_ordinary", tenantA, bRows, orderRows(bRows))

		bPacked := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
		assertColsEquivalent(t, "single_packed", tenantA, bPacked, orderRows(bPacked))
	})

	t.Run("constant_boundary_cases", func(t *testing.T) {
		const n = 256
		base := testTime.UnixNano()
		exact512 := strings.Repeat("a", 512)
		over512 := strings.Repeat("b", 513)
		huge20k := strings.Repeat("c", 20000)
		rows := make([]logdata.Row, n)
		for i := range n {
			ts := base + int64(i)*1000
			f := map[string]string{
				"_time":              logdata.FormatTime(ts),
				"_stream":            `{app="edge"}`,
				"_stream_id":         logdata.StreamID(tenantA, `{app="edge"}`),
				"_msg":               fmt.Sprintf("msg %d", i),
				"const_1":            "x",
				"const_512":          exact512,
				"const_513":          over512,
				"const_20k":          huge20k,
				"empty_val":          "",
				"breaks_on_last":     "same",
				"breaks_on_second":   "same",
				"prefix_only":        "prefix",
				"skip_first_row":     "same_after_0",
				"only_last_row":      "",
				"large_and_small":    "tiny",
				"prefix_then_sparse": "p",
			}
			if i == n-1 {
				f["breaks_on_last"] = "diff"
				f["only_last_row"] = "tail"
			}
			if i == 1 {
				f["breaks_on_second"] = "diff"
			}
			if i >= n/2 {
				delete(f, "prefix_only")
			}
			if i == 0 {
				delete(f, "skip_first_row")
			}
			if i == 10 || i == 200 {
				f["large_and_small"] = strings.Repeat("L", 6000) + strconv.Itoa(i)
			}
			if i >= 10 && i < 200 {
				delete(f, "prefix_then_sparse")
			} else if i >= 200 {
				f["prefix_then_sparse"] = "p" // same value, but gap breaks constancy!
			}
			rows[i] = logdata.Row{Time: ts, Fields: f}
		}

		bOrd := []batch{{tenant: tenantA, rows: rows}}
		assertColsEquivalent(t, "const_edges_ordinary", tenantA, bOrd, orderRows(bOrd))

		bPack := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
		assertColsEquivalent(t, "const_edges_packed", tenantA, bPack, orderRows(bPack))

		// Mixed: first half packed, second half ordinary, plus reverse.
		bMixed1 := []batch{
			{tenant: tenantA, packed: packTestRows(rows[:n/2])},
			{tenant: tenantA, rows: rows[n/2:]},
		}
		assertColsEquivalent(t, "const_edges_mixed_pack_ord", tenantA, bMixed1, orderRows(bMixed1))

		bMixed2 := []batch{
			{tenant: tenantA, rows: rows[:n/2]},
			{tenant: tenantA, packed: packTestRows(rows[n/2:])},
		}
		assertColsEquivalent(t, "const_edges_mixed_ord_pack", tenantA, bMixed2, orderRows(bMixed2))

		// Interleaved packed and ordinary rows with a shared constant column!
		var bInterleaved []batch
		for i := range 16 {
			sub := rows[i*16 : (i+1)*16]
			if i%2 == 0 {
				bInterleaved = append(bInterleaved, batch{tenant: tenantA, packed: packTestRows(sub)})
			} else {
				bInterleaved = append(bInterleaved, batch{tenant: tenantA, rows: sub})
			}
		}
		assertColsEquivalent(t, "const_edges_interleaved_mixed", tenantA, bInterleaved, orderRows(bInterleaved))
	})

	t.Run("all_constant_block", func(t *testing.T) {
		const n = 512
		base := testTime.UnixNano()
		rows := make([]logdata.Row, n)
		for i := range n {
			ts := base + int64(i)
			rows[i] = logdata.Row{
				Time: ts,
				Fields: map[string]string{
					"_time":      logdata.FormatTime(ts),
					"_stream":    `{app="const"}`,
					"_stream_id": logdata.StreamID(tenantA, `{app="const"}`),
					"_msg":       "identical message",
					"env":        "prod",
				},
			}
		}
		bPack := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
		assertColsEquivalent(t, "all_const_packed", tenantA, bPack, orderRows(bPack))

		bOrd := []batch{{tenant: tenantA, rows: rows}}
		assertColsEquivalent(t, "all_const_ordinary", tenantA, bOrd, orderRows(bOrd))
	})

	t.Run("full_4096_dense_packed_and_ordinary", func(t *testing.T) {
		rows := makeDenseDataset(42, maxBlockRows, 10, 15)
		bPack := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
		assertColsEquivalent(t, "dense_4096_packed", tenantA, bPack, orderRows(bPack))

		bOrd := []batch{{tenant: tenantA, rows: rows}}
		assertColsEquivalent(t, "dense_4096_ordinary", tenantA, bOrd, orderRows(bOrd))
	})

	t.Run("interleaved_32_packed_batches_with_gaps", func(t *testing.T) {
		const numBatches = 32
		const perBatch = maxBlockRows / numBatches
		rng := rand.New(rand.NewPCG(99, 101))
		base := testTime.UnixNano()
		// Add unused dummy batches at index 0 and in the middle to test non-zero minSrc and gaps.
		batches := make([]batch, 0, numBatches+5)
		batches = append(batches, batch{tenant: tenantA, rows: makeDenseDataset(1, 1, 1, 1)}) // unused index 0
		for b := range numBatches {
			if b == 10 {
				batches = append(batches, batch{tenant: tenantA, packed: packTestRows(makeDenseDataset(2, 1, 1, 1))}) // unused gap
			}
			sub := make([]logdata.Row, perBatch)
			for i := range perBatch {
				// Interleaved timestamps across all 32 batches.
				ts := base + int64(i*numBatches+b)*1000 + rng.Int64N(500)
				fields := map[string]string{
					"_time":                       logdata.FormatTime(ts),
					"_stream":                     `{service="multi"}`,
					"_stream_id":                  logdata.StreamID(tenantA, `{service="multi"}`),
					"_msg":                        fmt.Sprintf("b=%d i=%d", b, i),
					"shared":                      "constant-across-all-batches",
					"batch_id":                    strconv.Itoa(b),
					fmt.Sprintf("only_b_%02d", b): fmt.Sprintf("v-%d", i),
				}
				sub[i] = logdata.Row{Time: ts, Fields: fields}
			}
			batches = append(batches, batch{tenant: tenantA, packed: packTestRows(sub)})
		}
		// Order only the active batches (skipping dummy index 0 and gap index 11).
		var active []rowOrder
		for s := range batches {
			if s == 0 || s == 11 {
				continue
			}
			p := batches[s].packed
			for i, r := range p.Rows {
				active = append(active, rowOrder{Time: r.Time, source: uint32(s), index: uint32(i)})
			}
		}
		active = orderByTime(active)
		assertColsEquivalent(t, "interleaved_32_packed", tenantA, batches, active)
	})

	t.Run("wide_sparse_4096", func(t *testing.T) {
		rows := makeWideSparseDataset(77, maxBlockRows, 2500, 6)
		bPack := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
		assertColsEquivalent(t, "wide_sparse_packed", tenantA, bPack, orderRows(bPack))

		bOrd := []batch{{tenant: tenantA, rows: rows}}
		assertColsEquivalent(t, "wide_sparse_ordinary", tenantA, bOrd, orderRows(bOrd))
	})

	t.Run("timestamps_extreme_deltas_and_ties", func(t *testing.T) {
		times := []int64{
			math.MinInt64 / 4,
			math.MinInt64 / 4, // delta == 0
			-1_000_000_000,
			0,
			127,
			128,
			16384,
			1 << 35,
			math.MaxInt64 / 4,
		}
		rows := make([]logdata.Row, len(times))
		for i, ts := range times {
			rows[i] = logdata.Row{
				Time: ts,
				Fields: map[string]string{
					"_time":      logdata.FormatTime(ts),
					"_stream":    `{app="ts"}`,
					"_stream_id": logdata.StreamID(tenantA, `{app="ts"}`),
					"_msg":       fmt.Sprintf("ts-%d", i),
				},
			}
		}
		bPack := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
		assertColsEquivalent(t, "extreme_ts_packed", tenantA, bPack, orderRows(bPack))

		bOrd := []batch{{tenant: tenantA, rows: rows}}
		assertColsEquivalent(t, "extreme_ts_ordinary", tenantA, bOrd, orderRows(bOrd))
	})

	t.Run("large_skip_gt_16383", func(t *testing.T) {
		// Synthetic test exceeding maxBlockRows to exercise 3-byte skip uvarints.
		const n = 17000
		base := testTime.UnixNano()
		rows := make([]logdata.Row, n)
		for i := range n {
			ts := base + int64(i)
			f := map[string]string{
				"_stream": `{a="1"}`,
				"_msg":    "m",
			}
			if i == n-1 {
				f["very_late"] = "here"
			}
			rows[i] = logdata.Row{Time: ts, Fields: f}
		}
		bPack := []batch{{tenant: tenantA, packed: packTestRows(rows)}}
		// Compare colBuilders directly (decodeBlock enforces maxBlockRows=4096).
		ro := orderRows(bPack)
		want := legacyBuildColumns(tenantA, bPack, ro)
		got := buildColumns(tenantA, bPack, ro)
		if !bytes.Equal(got["very_late"].data, want["very_late"].data) {
			t.Fatalf("large skip mismatch packed: got %x, want %x", got["very_late"].data, want["very_late"].data)
		}
		bOrd := []batch{{tenant: tenantA, rows: rows}}
		roOrd := orderRows(bOrd)
		wantOrd := legacyBuildColumns(tenantA, bOrd, roOrd)
		gotOrd := buildColumns(tenantA, bOrd, roOrd)
		if !bytes.Equal(gotOrd["very_late"].data, wantOrd["very_late"].data) {
			t.Fatalf("large skip mismatch ordinary: got %x, want %x", gotOrd["very_late"].data, wantOrd["very_late"].data)
		}
	})

	t.Run("single_packed_subset_reordered_unused_names", func(t *testing.T) {
		// Single PackedRows where rows references a reordered subset and some
		// field names in p.Names never appear in the selected rows.
		rows := makeWideSparseDataset(303, 512, 100, 4)
		// Reverse timestamps on rows 100..250 so orderRows reorders them.
		for i := 100; i < 250; i++ {
			rows[i].Time = testTime.UnixNano() + int64(500-i)*1000
		}
		p := packTestRows(rows)
		batches := []batch{{tenant: tenantA, packed: p}}
		sub := make([]rowOrder, 0, 150)
		for i := 100; i < 250; i++ {
			sub = append(sub, rowOrder{Time: p.Rows[i].Time, source: 0, index: uint32(i)})
		}
		sub = orderByTime(sub)
		assertColsEquivalent(t, "single_packed_subset", tenantA, batches, sub)
	})

	t.Run("randomized_differential", func(t *testing.T) {
		for seed := uint64(1); seed <= 25; seed++ {
			rng := rand.New(rand.NewPCG(seed*17, seed*31+7))
			numBatches := 1 + rng.IntN(6)
			batches := make([]batch, numBatches)
			base := testTime.UnixNano()
			constVal := fmt.Sprintf("const-%d", seed)
			for bi := range numBatches {
				nRows := 1 + rng.IntN(80)
				sub := make([]logdata.Row, nRows)
				for i := range nRows {
					ts := base + rng.Int64N(1_000_000)
					f := map[string]string{
						"_time":      logdata.FormatTime(ts),
						"_stream":    `{env="rand"}`,
						"_stream_id": logdata.StreamID(tenantA, `{env="rand"}`),
						"_msg":       fmt.Sprintf("m-%d-%d-%d", bi, i, rng.IntN(50)),
						"shared":     constVal,
					}
					if rng.IntN(3) == 0 {
						f["maybe_empty"] = ""
					}
					if rng.IntN(2) == 0 {
						f["small_int"] = strconv.Itoa(rng.IntN(100))
					}
					if rng.IntN(4) == 0 {
						f[fmt.Sprintf("sp_%d", rng.IntN(40))] = fmt.Sprintf("v%d", rng.IntN(20))
					}
					if rng.IntN(30) == 0 {
						f["big"] = strings.Repeat("Z", 5000+rng.IntN(500))
					}
					sub[i] = logdata.Row{Time: ts, Fields: f}
				}
				if rng.IntN(2) == 0 {
					batches[bi] = batch{tenant: tenantA, packed: packTestRows(sub)}
				} else {
					batches[bi] = batch{tenant: tenantA, rows: sub}
				}
			}
			ro := orderRows(batches)
			assertColsEquivalent(t, fmt.Sprintf("rand_%d", seed), tenantA, batches, ro)
		}
	})

	t.Run("defensive_packed_exclusions_and_empty_row", func(t *testing.T) {
		// Synthetic PackedRows with _time, _stream_id, empty field value, and a 0-field row 0.
		p := &logdata.PackedRows{
			Names: []string{"_msg", "_stream", "_time", "_stream_id", "ok"},
			Data:  []byte("hello{a=\"1\"}999deadval1"),
			Fields: []logdata.PackedField{
				{Name: 0, End: 5},  // _msg = "hello"
				{Name: 1, End: 12}, // _stream = `{a="1"}`
				{Name: 2, End: 15}, // _time = "999" (must be excluded!)
				{Name: 3, End: 19}, // _stream_id = "dead" (must be excluded!)
				{Name: 4, End: 19}, // ok = "" (zero-len, must be excluded!)
				{Name: 4, End: 23}, // ok = "val1"
			},
			Rows: []logdata.PackedRow{
				{Time: 100, End: 0}, // empty row 0
				{Time: 200, End: 6},
			},
		}
		batches := []batch{{tenant: tenantA, packed: p}}
		rows := orderRows(batches)
		got := buildColumns(tenantA, batches, rows)
		if _, hasID := got["_stream_id"]; hasID {
			t.Fatal("_stream_id should be excluded from packed rows")
		}
		if got["_time"].count != 0 || !bytes.Equal(got["_time"].data, []byte{0, 100}) {
			t.Fatalf("_time corrupted by packed _time field: %+v", got["_time"])
		}
		if got["ok"] == nil || got["ok"].count != 1 {
			t.Fatalf("unexpected ok col: %+v", got["ok"])
		}
	})
}

func TestBuildColumnsNoCallerRetention(t *testing.T) {
	rows := makeDenseDataset(55, 256, 8, 8)
	p := packTestRows(rows)
	batches := []batch{{tenant: tenantA, packed: p}}
	ro := orderRows(batches)

	got := buildColumns(tenantA, batches, ro)
	want := legacyBuildColumns(tenantA, batches, ro)

	// Clobber p.Data in place after buildColumns returns.
	for i := range p.Data {
		p.Data[i] = 'X'
	}

	for name, wc := range want {
		gc := got[name]
		if !gc.varied && gc.last == len(ro) && len(gc.constant) <= 512 {
			if gc.constant != wc.constant {
				t.Fatalf("constant %q mutated when caller p.Data changed: got %q, want %q", name, gc.constant, wc.constant)
			}
		} else if !bytes.Equal(gc.data, wc.data) {
			t.Fatalf("data %q mutated when caller p.Data changed", name)
		}
	}

	// Also verify expanded ordinary rows (whose field values are substrings of a
	// multi-KB backing string) produce independent constant copies.
	expanded := packTestRows(rows).Expand(tenantA)
	bExp := []batch{{tenant: tenantA, rows: expanded}}
	roExp := orderRows(bExp)
	gotExp := buildColumns(tenantA, bExp, roExp)
	if gotExp["const_00"] == nil || gotExp["const_00"].varied || gotExp["const_00"].constant != expanded[0].Fields["const_00"] {
		t.Fatalf("unexpected constant for expanded rows: %+v", gotExp["const_00"])
	}

	// Verify pooled scratch does not retain pointers to caller buffers.
	for range 4 {
		s := transposePool.Get().(*transposeScratch)
		for i, name := range s.names[:cap(s.names)] {
			if name != "" {
				t.Fatalf("pooled names[%d] retained caller reference: %q", i, name)
			}
		}
		for i, cl := range s.constCands[:cap(s.constCands)] {
			if cl.bytes != nil || cl.str != "" {
				t.Fatalf("pooled constCands[%d] retained caller reference: %+v", i, cl)
			}
		}
		for i, cb := range s.constBytes[:cap(s.constBytes)] {
			if cb != nil {
				t.Fatalf("pooled constBytes[%d] retained caller reference", i)
			}
		}
		for i, m := range s.batchMaps[:cap(s.batchMaps)] {
			if m != nil {
				t.Fatalf("pooled batchMaps[%d] retained slice reference", i)
			}
		}
		for i, le := range s.large[:cap(s.large)] {
			if le.str != "" || le.bytes != nil {
				t.Fatalf("pooled large[%d] retained caller reference", i)
			}
		}
		if len(s.nameToID) != 0 {
			t.Fatalf("pooled nameToID not cleared: len=%d", len(s.nameToID))
		}
		transposePool.Put(s)
	}
}

func TestBuildColumnsConcurrentRace(t *testing.T) {
	denseRows := makeDenseDataset(11, 1024, 10, 12)
	sparseRows := makeWideSparseDataset(22, 1024, 800, 6)
	cases := []struct {
		name    string
		batches []batch
	}{
		{"packed_dense", []batch{{tenant: tenantA, packed: packTestRows(denseRows)}}},
		{"ord_dense", []batch{{tenant: tenantA, rows: denseRows}}},
		{"packed_sparse", []batch{{tenant: tenantA, packed: packTestRows(sparseRows)}}},
		{"ord_sparse", []batch{{tenant: tenantA, rows: sparseRows}}},
		{"mixed", []batch{
			{tenant: tenantA, packed: packTestRows(denseRows[:512])},
			{tenant: tenantA, rows: denseRows[512:]},
		}},
	}

	var wg sync.WaitGroup
	for _, tc := range cases {
		ro := orderRows(tc.batches)
		want := legacyBuildColumns(tenantA, tc.batches, ro)
		for range 4 {
			wg.Add(1)
			go func(batches []batch, rows []rowOrder, want map[string]*colBuilder) {
				defer wg.Done()
				for range 5 {
					got := buildColumns(tenantA, batches, rows)
					if len(got) != len(want) {
						t.Errorf("%s: len mismatch %d vs %d", tc.name, len(got), len(want))
						return
					}
					for k, wc := range want {
						gc := got[k]
						if !wc.varied && wc.last == len(rows) && len(wc.constant) <= 512 {
							if gc.constant != wc.constant || gc.varied || gc.last != len(rows) {
								t.Errorf("%s: const mismatch for %q", tc.name, k)
								return
							}
						} else if !bytes.Equal(gc.data, wc.data) {
							t.Errorf("%s: data mismatch for %q", tc.name, k)
							return
						}
					}
				}
			}(tc.batches, ro, want)
		}
	}
	wg.Wait()
}

func TestBuildColumnsMemoryFootprint(t *testing.T) {
	measure := func(fn func() map[string]*colBuilder) (allocBytes, liveBytes uint64, allocs uint64) {
		// Warm pool once, then clear heap completely.
		_ = fn()
		runtime.GC()
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		res := fn()
		runtime.ReadMemStats(&after)
		allocBytes = after.TotalAlloc - before.TotalAlloc
		allocs = after.Mallocs - before.Mallocs
		runtime.GC()
		var retained runtime.MemStats
		runtime.ReadMemStats(&retained)
		runtime.KeepAlive(res)
		if retained.HeapAlloc > before.HeapAlloc {
			liveBytes = retained.HeapAlloc - before.HeapAlloc
		}
		return allocBytes, liveBytes, allocs
	}

	dense := makeDenseDataset(123, maxBlockRows, 12, 12)
	bDensePack := []batch{{tenant: tenantA, packed: packTestRows(dense)}}
	roDensePack := orderRows(bDensePack)

	oldA, oldL, oldN := measure(func() map[string]*colBuilder { return legacyBuildColumns(tenantA, bDensePack, roDensePack) })
	newA, newL, newN := measure(func() map[string]*colBuilder { return buildColumns(tenantA, bDensePack, roDensePack) })
	t.Logf("Packed4096Dense: legacy alloc=%dB live=%dB allocs=%d | new alloc=%dB live=%dB allocs=%d", oldA, oldL, oldN, newA, newL, newN)
	if newA >= oldA {
		t.Fatalf("expected new dense packed allocs (%d) < legacy (%d)", newA, oldA)
	}

	sparse := makeWideSparseDataset(456, maxBlockRows, 2500, 6)
	bSparsePack := []batch{{tenant: tenantA, packed: packTestRows(sparse)}}
	roSparsePack := orderRows(bSparsePack)

	oldA, oldL, oldN = measure(func() map[string]*colBuilder { return legacyBuildColumns(tenantA, bSparsePack, roSparsePack) })
	newA, newL, newN = measure(func() map[string]*colBuilder { return buildColumns(tenantA, bSparsePack, roSparsePack) })
	t.Logf("Packed4096WideSparse: legacy alloc=%dB live=%dB allocs=%d | new alloc=%dB live=%dB allocs=%d", oldA, oldL, oldN, newA, newL, newN)
	if newA >= oldA {
		t.Fatalf("expected new wide sparse packed allocs (%d) < legacy (%d)", newA, oldA)
	}

	bDenseOrd := []batch{{tenant: tenantA, rows: dense}}
	roDenseOrd := orderRows(bDenseOrd)
	oldA, oldL, oldN = measure(func() map[string]*colBuilder { return legacyBuildColumns(tenantA, bDenseOrd, roDenseOrd) })
	newA, newL, newN = measure(func() map[string]*colBuilder { return buildColumns(tenantA, bDenseOrd, roDenseOrd) })
	t.Logf("Rows4096Dense: legacy alloc=%dB live=%dB allocs=%d | new alloc=%dB live=%dB allocs=%d", oldA, oldL, oldN, newA, newL, newN)
	if newA >= oldA {
		t.Fatalf("expected new dense rows allocs (%d) < legacy (%d)", newA, oldA)
	}

	bSparseOrd := []batch{{tenant: tenantA, rows: sparse}}
	roSparseOrd := orderRows(bSparseOrd)
	oldA, oldL, oldN = measure(func() map[string]*colBuilder { return legacyBuildColumns(tenantA, bSparseOrd, roSparseOrd) })
	newA, newL, newN = measure(func() map[string]*colBuilder { return buildColumns(tenantA, bSparseOrd, roSparseOrd) })
	t.Logf("Rows4096WideSparse: legacy alloc=%dB live=%dB allocs=%d | new alloc=%dB live=%dB allocs=%d", oldA, oldL, oldN, newA, newL, newN)
	if newA >= oldA {
		t.Fatalf("expected new wide sparse rows allocs (%d) < legacy (%d)", newA, oldA)
	}
}

var benchColsSink map[string]*colBuilder

func BenchmarkBuildColumns(b *testing.B) {
	denseRows := makeDenseDataset(1001, maxBlockRows, 12, 12)
	sparseRows := makeWideSparseDataset(2002, maxBlockRows, 2500, 6)

	// 32 interleaved packed batches
	const nBatches = 32
	const perBatch = maxBlockRows / nBatches
	interleavedBatches := make([]batch, nBatches)
	base := testTime.UnixNano()
	for bi := range nBatches {
		sub := make([]logdata.Row, perBatch)
		for i := range perBatch {
			ts := base + int64(i*nBatches+bi)*1000
			sub[i] = logdata.Row{
				Time: ts,
				Fields: map[string]string{
					"_time":    logdata.FormatTime(ts),
					"_stream":  `{env="prod",service="api"}`,
					"_msg":     fmt.Sprintf("request %d from batch %d ok", i, bi),
					"env":      "prod",
					"region":   "us-east-1",
					"cluster":  "c1",
					"service":  "api",
					"host":     fmt.Sprintf("host-%02d", bi),
					"status":   strconv.Itoa(200 + (i % 4)),
					"latency":  strconv.Itoa(10 + (i*17)%500),
					"trace_id": fmt.Sprintf("%016x%016x", uint64(bi), uint64(i)),
				},
			}
		}
		interleavedBatches[bi] = batch{tenant: tenantA, packed: packTestRows(sub)}
	}

	// Large values dataset (mixed small + >4KiB messages)
	largeRows := make([]logdata.Row, 512)
	bigPayload := strings.Repeat("payload-segment-0123456789abcdef-", 256) // ~8.4 KiB
	for i := range largeRows {
		ts := base + int64(i)*1000
		largeRows[i] = logdata.Row{
			Time: ts,
			Fields: map[string]string{
				"_time":   logdata.FormatTime(ts),
				"_stream": `{env="prod",service="big"}`,
				"_msg":    fmt.Sprintf("id=%d %s", i, bigPayload),
				"env":     "prod",
				"service": "big",
				"code":    strconv.Itoa(i % 10),
			},
		}
	}

	datasets := []struct {
		name    string
		batches []batch
	}{
		{"Packed4096Dense", []batch{{tenant: tenantA, packed: packTestRows(denseRows)}}},
		{"Packed4096Interleaved32", interleavedBatches},
		{"Packed4096WideSparse2500", []batch{{tenant: tenantA, packed: packTestRows(sparseRows)}}},
		{"Rows4096Dense", []batch{{tenant: tenantA, rows: denseRows}}},
		{"Rows4096WideSparse2500", []batch{{tenant: tenantA, rows: sparseRows}}},
		{"Mixed4096Dense", []batch{
			{tenant: tenantA, packed: packTestRows(denseRows[:maxBlockRows/2])},
			{tenant: tenantA, rows: denseRows[maxBlockRows/2:]},
		}},
		{"Packed512Large8K", []batch{{tenant: tenantA, packed: packTestRows(largeRows)}}},
		{"Rows512Large8K", []batch{{tenant: tenantA, rows: largeRows}}},
	}

	for _, ds := range datasets {
		ro := orderRows(ds.batches)
		b.Run(ds.name+"/legacy", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchColsSink = legacyBuildColumns(tenantA, ds.batches, ro)
			}
		})
		b.Run(ds.name+"/new", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				benchColsSink = buildColumns(tenantA, ds.batches, ro)
			}
		})
	}
}

func TestReuseColumnArena(t *testing.T) {
	arena := columnArena{data: bytes.Repeat([]byte{0xd7}, maxColumnArena)}
	dense := makeDenseDataset(501, 810, 7, 12)
	sparse := makeWideSparseDataset(49, 750, 144, 4)
	mapped := mappedEvents(1303)
	for _, batches := range [][]batch{
		{{tenant: tenantA, packed: packTestRows(dense)}},
		{{tenant: tenantA, packed: packTestRows(mapped[:530])}, {tenant: tenantA, packed: packTestRows(mapped[530:])}},
		{{tenant: tenantA, rows: sparse}},
		{{tenant: tenantA, packed: packTestRows(dense)}, {tenant: tenantA, rows: sparse}},
	} {
		rows := orderRows(batches)
		b := block{Tenant: tenantA, First: rows[0].Time, Last: rows[len(rows)-1].Time, Rows: len(rows)}
		var baseline, pooled bytes.Buffer
		before, err := encodeColumns(&baseline, b, buildColumns(tenantA, batches, rows))
		requireOK(t, err)
		next, err := encodeColumns(&pooled, b, transposeRows(batches, rows, &arena))
		requireOK(t, err)
		for i := range arena.data {
			arena.data[i] = byte(i) | 1
		}
		if !bytes.Equal(baseline.Bytes(), pooled.Bytes()) || !reflect.DeepEqual(before, next) {
			t.Fatal("pooled encoder changed bytes or retained a reference to temporary data")
		}
	}
	if got := arena.take(maxColumnArena + 1); len(got) != maxColumnArena+1 || cap(arena.data) > maxColumnArena {
		t.Fatal("oversized arena retained")
	}
}
