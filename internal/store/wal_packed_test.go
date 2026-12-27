package store

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"maps"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/s2"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func sealTestFrame(frame []byte, seq uint64) []byte {
	out := slices.Clone(frame)
	binary.LittleEndian.PutUint64(out[walHeader:], seq)
	binary.LittleEndian.PutUint32(out[8:12], crc32.Checksum(out[walHeader:], crcTable))
	binary.LittleEndian.PutUint32(out[12:16], crc32.Checksum(out[:12], crcTable))
	return out
}

func makeSyntheticUniformBatch(n int) batch {
	baseTS := testTime.UnixNano()
	rows := make([]logdata.Row, n)
	streams := []string{
		`{app="api",env="prod",region="us-east-1"}`,
		`{app="worker",env="prod",region="us-east-1"}`,
		`{app="billing",env="prod",region="eu-west-1"}`,
	}
	levels := []string{"info", "warn", "error", "debug"}
	methods := []string{"GET", "POST", "PUT", "DELETE"}
	for i := range n {
		ts := baseTS + int64(i)*1_250_000
		st := streams[i%len(streams)]
		f := map[string]string{
			"_msg":       fmt.Sprintf("handled request %d path=/v1/orders/%d status=%d dur=%dms", i, i%97, 200+(i%5)*100, 3+i%45),
			"_stream":    st,
			"_time":      logdata.FormatTime(ts),
			"_stream_id": logdata.StreamID(tenantA, st),
			"service":    "order-gateway",
			"level":      levels[i%len(levels)],
			"method":     methods[i%len(methods)],
			"host":       fmt.Sprintf("prod-node-%02d.internal", i%16),
			"trace_id":   fmt.Sprintf("%016x%016x", uint64(i)*0x9e3779b97f4a7c15+1, uint64(i)^0xdeadbeefcafebabe),
			"span_id":    fmt.Sprintf("%016x", uint64(i)*0xbf58476d1ce4e5b9+7),
			"status":     fmt.Sprintf("%d", 200+(i%5)*100),
			"bytes_sent": fmt.Sprintf("%d", 512+(i*137)%8192),
		}
		rows[i] = logdata.Row{Time: ts, Fields: f}
	}
	b, err := packedBatch(tenantA, packTestRows(rows))
	if err != nil {
		panic(err)
	}
	return b
}

func makeSyntheticHighCardBatch(n int) batch {
	rng := rand.New(rand.NewPCG(42, 99))
	baseTS := testTime.UnixNano()
	rows := make([]logdata.Row, n)
	const hexChars = "0123456789abcdef"
	randHex := func(k int) string {
		b := make([]byte, k)
		for i := range b {
			b[i] = hexChars[rng.IntN(16)]
		}
		return string(b)
	}
	for i := range n {
		ts := baseTS + int64(rng.IntN(86_400_000))*1000
		st := fmt.Sprintf(`{pod="svc-%s",ns="prod-%d"}`, randHex(8), rng.IntN(64))
		f := map[string]string{
			"_msg":        fmt.Sprintf("tx=%s user=%s req=%s err=%s payload=%s", randHex(16), randHex(12), randHex(24), randHex(8), randHex(32)),
			"_stream":     st,
			"_time":       logdata.FormatTime(ts),
			"_stream_id":  logdata.StreamID(tenantA, st),
			"trace_id":    randHex(32),
			"span_id":     randHex(16),
			"session_id":  randHex(24),
			"request_uri": "/api/v2/items/" + randHex(20) + "?q=" + randHex(10),
			"client_ip":   fmt.Sprintf("%d.%d.%d.%d", rng.IntN(256), rng.IntN(256), rng.IntN(256), rng.IntN(256)),
			"user_agent":  "sdk-go/" + randHex(12),
		}
		rows[i] = logdata.Row{Time: ts, Fields: f}
	}
	b, err := packedBatch(tenantA, packTestRows(rows))
	if err != nil {
		panic(err)
	}
	return b
}

func makeSyntheticWideBatch(n, width int) batch {
	baseTS := testTime.UnixNano()
	rows := make([]logdata.Row, n)
	keys := make([]string, width)
	for k := range width {
		keys[k] = fmt.Sprintf("k8s.container.attribute.field_%03d", k)
	}
	for i := range n {
		ts := baseTS + int64(i)*500_000
		st := fmt.Sprintf(`{app="telemetry",shard="%d"}`, i%8)
		f := make(map[string]string, width+4)
		f["_msg"] = fmt.Sprintf("wide telemetry event %d", i)
		f["_stream"] = st
		f["_time"] = logdata.FormatTime(ts)
		f["_stream_id"] = logdata.StreamID(tenantB, st)
		for k, key := range keys {
			switch k % 4 {
			case 0:
				f[key] = fmt.Sprintf("const-val-%03d", k)
			case 1:
				f[key] = fmt.Sprintf("enum-%d", (i+k)%12)
			case 2:
				f[key] = fmt.Sprintf("%d", i*17+k)
			case 3:
				f[key] = fmt.Sprintf("id-%08x", uint32(i)*2654435761+uint32(k))
			}
		}
		rows[i] = logdata.Row{Time: ts, Fields: f}
	}
	b, err := packedBatch(tenantB, packTestRows(rows))
	if err != nil {
		panic(err)
	}
	return b
}

func makeSyntheticSparseBatch(n, dictSize, fieldsPerRow int) batch {
	rng := rand.New(rand.NewPCG(7, 13))
	baseTS := testTime.UnixNano()
	rows := make([]logdata.Row, n)
	keys := make([]string, dictSize)
	for k := range dictSize {
		keys[k] = fmt.Sprintf("attr.group_%02d.metric_%04d", k/32, k)
	}
	for i := range n {
		ts := baseTS + int64(i)*200_000
		st := fmt.Sprintf(`{svc="sparse-%d"}`, i%16)
		f := make(map[string]string, fieldsPerRow+4)
		f["_msg"] = fmt.Sprintf("sparse event %d", i)
		f["_stream"] = st
		f["_time"] = logdata.FormatTime(ts)
		f["_stream_id"] = logdata.StreamID(tenantA, st)
		for range fieldsPerRow {
			k := keys[rng.IntN(dictSize)]
			f[k] = fmt.Sprintf("v-%d-%d", i%31, rng.IntN(1000))
		}
		rows[i] = logdata.Row{Time: ts, Fields: f}
	}
	b, err := packedBatch(tenantA, packTestRows(rows))
	if err != nil {
		panic(err)
	}
	return b
}

func assertPackedBatchEqual(t *testing.T, want, got batch) {
	t.Helper()
	if got.packed == nil || len(got.rows) != 0 {
		t.Fatalf("expected preserved packed batch, got packed=%v rows=%d", got.packed != nil, len(got.rows))
	}
	if got.tenant != want.tenant || got.first != want.first || got.last != want.last || got.size != want.size {
		t.Fatalf("batch metadata mismatch: got={tenant:%v first:%d last:%d size:%d} want={tenant:%v first:%d last:%d size:%d}",
			got.tenant, got.first, got.last, got.size, want.tenant, want.first, want.last, want.size)
	}
	validated, err := packedBatch(got.tenant, got.packed)
	requireOK(t, err)
	if validated.size != want.size || validated.first != want.first || validated.last != want.last {
		t.Fatalf("packedBatch validation mismatch: %+v vs %+v", validated, want)
	}
	if !slices.Equal(got.packed.Names, want.packed.Names) {
		t.Fatalf("names mismatch: got %d want %d", len(got.packed.Names), len(want.packed.Names))
	}
	if !slices.Equal(got.packed.Rows, want.packed.Rows) {
		t.Fatalf("rows mismatch")
	}
	if !slices.Equal(got.packed.Fields, want.packed.Fields) {
		t.Fatalf("fields mismatch")
	}
	if !bytes.Equal(got.packed.Data, want.packed.Data) {
		t.Fatalf("data mismatch")
	}
	wantRows := want.expanded()
	gotRows := got.expanded()
	if !slices.EqualFunc(gotRows, wantRows, func(a, b logdata.Row) bool {
		return a.Time == b.Time && maps.Equal(a.Fields, b.Fields)
	}) {
		t.Fatalf("expanded rows mismatch")
	}
}

func TestWALPackedByteOrder(t *testing.T) {
	// A fixed OWL3 payload catches matching encoder and decoder mistakes.
	// Tenant IDs are little-endian in the WAL and big-endian in _stream_id.
	payload, err := hex.DecodeString("f0debc9a785634120027000000efcdab894030201001020203" +
		"045f6d7367075f73747265616d78563412efcdab18ff0200010001787b7d")
	requireOK(t, err)
	b, seq, err := unmarshalPacked(payload, "20260502")
	requireOK(t, err)
	if seq != 0x123456789abcdef0 || b.tenant != (logdata.Tenant{Account: 0x89abcdef, Project: 0x10203040}) {
		t.Fatalf("sequence %x, tenant %v", seq, b.tenant)
	}
	rows := b.expanded()
	if len(rows) != 1 || rows[0].Time != 0x18abcdef12345678 ||
		rows[0].Fields["_stream_id"] != "89abcdef1020304044136fa355b3678a1146ad16f7e8649e" {
		t.Fatalf("unexpected row: %+v", rows)
	}
	var w walBuffer
	frame, err := w.marshalPacked(b)
	requireOK(t, err)
	if !bytes.Equal(sealTestFrame(frame, seq)[walHeader:], payload) {
		t.Fatalf("unexpected re-encoded frame: %x", frame)
	}
}

func TestWALPackedRoundTrip(t *testing.T) {
	day := "20261225"
	cases := []struct {
		name string
		day  string
		b    batch
	}{
		{"uniform_1", day, makeSyntheticUniformBatch(1)},
		{"uniform_500", day, makeSyntheticUniformBatch(500)},
		{"high_card_500", day, makeSyntheticHighCardBatch(500)},
		{"wide_200x80", day, makeSyntheticWideBatch(200, 80)},
		{"sparse_400x600", day, makeSyntheticSparseBatch(400, 600, 10)},
	}

	// Interleaved multi-schema (cached reuse + repeat-1 + repeat-N).
	{
		rows := make([]logdata.Row, 64)
		for i := range rows {
			// Out-of-order timestamps spanning the whole UTC day.
			dayStart := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC).UnixNano()
			ts := dayStart + int64((i*7919)%86400)*1_000_000_000
			if i == 0 {
				ts = dayStart
			} else if i == 1 {
				ts = dayStart + int64(dayLength) - 1
			}
			r := testRow(tenantA, ts, fmt.Sprintf("interleaved %d", i))
			switch (i / 2) % 4 {
			case 0:
				r.Fields["a"] = "1"
			case 1:
				r.Fields["b"] = "2"
			case 2:
				r.Fields["a"] = "1"
				r.Fields["c"] = "3"
			case 3:
				r.Fields["d"] = "4"
			}
			rows[i] = r
		}
		b, err := packedBatch(tenantA, packTestRows(rows))
		requireOK(t, err)
		cases = append(cases, struct {
			name string
			day  string
			b    batch
		}{"interleaved_schemas_day_edges", day, b})
	}

	// Over 254 distinct layouts (> cache capacity), unused names, max 128B key, non-UTF8, large value.
	{
		rows := make([]logdata.Row, 300)
		for i := range rows {
			ts := testTime.UnixNano() + int64(i)*1000
			r := testRow(tenantA, ts, fmt.Sprintf("schema %d", i))
			r.Fields[fmt.Sprintf("dyn_%d", i%270)] = "v"
			if i == 0 {
				r.Fields[strings.Repeat("k", 128)] = strings.Repeat("a", 4096)
				r.Fields["bin\xff\x00key"] = string([]byte{0xff, 0x00, 0xfe, 0x01, 0x80})
			}
			rows[i] = r
		}
		p := packTestRows(rows)
		p.Names = append(p.Names, "unused_name_1", "unused_name_2")
		b, err := packedBatch(tenantA, p)
		requireOK(t, err)
		cases = append(cases, struct {
			name string
			day  string
			b    batch
		}{"over_254_layouts_and_unused_names", day, b})
	}

	// Pre-epoch negative timestamps.
	{
		rows := []logdata.Row{
			testRow(tenantB, -86_400_000_000_000, "start of 1969-12-31"),
			testRow(tenantB, -1, "end of 1969-12-31"),
		}
		b, err := packedBatch(tenantB, packTestRows(rows))
		requireOK(t, err)
		cases = append(cases, struct {
			name string
			day  string
			b    batch
		}{"pre_epoch_19691231", "19691231", b})
	}

	// Int64 nanosecond boundary years (exercises slow-path day check).
	{
		rows := []logdata.Row{
			testRow(tenantA, math.MinInt64, "min int64"),
			testRow(tenantA, math.MinInt64+1_000_000, "min int64 + 1ms"),
		}
		b, err := packedBatch(tenantA, packTestRows(rows))
		requireOK(t, err)
		cases = append(cases, struct {
			name string
			day  string
			b    batch
		}{"min_int64_16770921", "16770921", b})
	}
	{
		rows := []logdata.Row{
			testRow(tenantA, math.MaxInt64-1_000_000, "max int64 - 1ms"),
			testRow(tenantA, math.MaxInt64, "max int64"),
		}
		b, err := packedBatch(tenantA, packTestRows(rows))
		requireOK(t, err)
		cases = append(cases, struct {
			name string
			day  string
			b    batch
		}{"max_int64_22620411", "22620411", b})
	}

	// Max rows (4096) uniform batch.
	cases = append(cases, struct {
		name string
		day  string
		b    batch
	}{"max_4096_rows", day, makeSyntheticUniformBatch(4096)})

	buf := walBuffers.Get().(*walBuffer)
	defer buf.release()
	for idx, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			frame, err := buf.marshalPacked(tc.b)
			requireOK(t, err)
			if frame == nil {
				t.Fatal("unexpected opt-out")
			}
			if string(frame[:4]) != "OWL3" {
				t.Fatalf("magic=%q", frame[:4])
			}
			payloadLen := binary.LittleEndian.Uint32(frame[4:8])
			if int(payloadLen) != len(frame)-walHeader {
				t.Fatalf("header len=%d actual=%d", payloadLen, len(frame)-walHeader)
			}
			for i := 8; i < walHeader+8; i++ {
				if frame[i] != 0 {
					t.Fatalf("expected zero placeholder at byte %d, got %d", i, frame[i])
				}
			}

			seq := uint64(idx + 1)
			sealed := sealTestFrame(frame, seq)
			if crc32.Checksum(sealed[:12], crcTable) != binary.LittleEndian.Uint32(sealed[12:16]) {
				t.Fatal("header CRC mismatch")
			}
			if crc32.Checksum(sealed[walHeader:], crcTable) != binary.LittleEndian.Uint32(sealed[8:12]) {
				t.Fatal("payload CRC mismatch")
			}

			payloadCopy := slices.Clone(sealed[walHeader:])
			got, gotSeq, err := unmarshalPacked(payloadCopy, tc.day)
			requireOK(t, err)
			if gotSeq != seq {
				t.Fatalf("seq=%d want=%d", gotSeq, seq)
			}
			// Mutate input payload after unmarshal to verify full ownership of decoded slices.
			clear(payloadCopy)
			assertPackedBatchEqual(t, tc.b, got)

			// Verify parity with OWL2 marshalRows/unmarshalBatch (using same walBuffer to verify reuse).
			owl2Frame, err := buf.marshalRows(tc.b)
			requireOK(t, err)
			owl2Sealed := sealTestFrame(owl2Frame, seq)
			owl2Batch, owl2Seq, err := unmarshalBatch(owl2Sealed[walHeader:], tc.day, false)
			requireOK(t, err)
			if owl2Seq != gotSeq || owl2Batch.size != got.size || owl2Batch.first != got.first || owl2Batch.last != got.last {
				t.Fatalf("OWL2 parity mismatch: owl2=%+v owl3=%+v", owl2Batch, got)
			}
			gotExp := got.expanded()
			if !slices.EqualFunc(gotExp, owl2Batch.rows, func(a, b logdata.Row) bool {
				return a.Time == b.Time && maps.Equal(a.Fields, b.Fields)
			}) {
				t.Fatal("expanded rows differ from OWL2 unmarshalBatch")
			}
		})
	}
}

func TestWALPackedOptOutAndInvalidMarshal(t *testing.T) {
	var buf walBuffer

	nonPacked := batch{tenant: tenantA, rows: []logdata.Row{testRow(tenantA, testTime.UnixNano(), "hi")}}
	if frame, err := buf.marshalPacked(nonPacked); frame != nil || err != nil {
		t.Fatalf("non-packed: got (%v, %v), want (nil, nil)", frame, err)
	}

	empty := batch{tenant: tenantA, packed: &logdata.PackedRows{}}
	if frame, err := buf.marshalPacked(empty); frame != nil || err != nil {
		t.Fatalf("empty: got (%v, %v), want (nil, nil)", frame, err)
	}

	valid := makeSyntheticUniformBatch(2)
	mixed := valid
	mixed.rows = []logdata.Row{testRow(tenantA, testTime.UnixNano(), "extra")}
	if frame, err := buf.marshalPacked(mixed); frame != nil || err != nil {
		t.Fatalf("mixed: got (%v, %v), want (nil, nil)", frame, err)
	}

	tooManyRows := batch{tenant: tenantA, packed: &logdata.PackedRows{
		Names: []string{"_msg", "_stream"},
		Rows:  make([]logdata.PackedRow, walPackedMaxRows+1),
	}}
	if frame, err := buf.marshalPacked(tooManyRows); frame != nil || err != nil {
		t.Fatalf("tooManyRows: got (%v, %v), want (nil, nil)", frame, err)
	}

	tooMuchData := batch{tenant: tenantA, packed: &logdata.PackedRows{
		Names:  []string{"_msg", "_stream"},
		Rows:   []logdata.PackedRow{{Time: testTime.UnixNano(), End: 2}},
		Fields: []logdata.PackedField{{Name: 0, End: 1}, {Name: 1, End: walPackedMaxData + 1}},
		Data:   make([]byte, walPackedMaxData+1),
	}}
	if frame, err := buf.marshalPacked(tooMuchData); frame != nil || err != nil {
		t.Fatalf("tooMuchData: got (%v, %v), want (nil, nil)", frame, err)
	}

	// Structurally corrupt packed batch returns error instead of panicking.
	corrupt := makeSyntheticUniformBatch(1)
	badP := *corrupt.packed
	badP.Fields = slices.Clone(badP.Fields)
	corrupt.packed = &badP
	for _, id := range []uint32{99999, 1 << 31, math.MaxUint32} {
		badP.Fields[0].Name = id
		if _, err := buf.marshalPacked(corrupt); err == nil {
			t.Fatalf("accepted out-of-range field name index %d", id)
		}
	}
}

func buildRawOWL3Payload(seq uint64, flags byte, ctrl, data []byte) []byte {
	out := make([]byte, 8+walPackedBodyHeader+len(ctrl)+len(data))
	binary.LittleEndian.PutUint64(out[0:8], seq)
	out[8] = flags
	binary.LittleEndian.PutUint32(out[9:13], uint32(len(ctrl)))
	copy(out[13:], ctrl)
	copy(out[13+len(ctrl):], data)
	return out
}

func TestWALPackedMalformed(t *testing.T) {
	day := "20261225"
	validBatch := makeSyntheticUniformBatch(5)
	var buf walBuffer
	validFrame, err := buf.marshalPacked(validBatch)
	requireOK(t, err)
	validPayload := sealTestFrame(validFrame, 42)[walHeader:]

	makeMinimalCtrl := func(ts int64, names []string, rowOps []byte, valLens []byte, numRows, numFields, dataLen uint64) []byte {
		var c []byte
		c = binary.LittleEndian.AppendUint32(c, 1)
		c = binary.LittleEndian.AppendUint32(c, 2)
		c = binary.AppendUvarint(c, numRows)
		c = binary.AppendUvarint(c, uint64(len(names)))
		c = binary.AppendUvarint(c, numFields)
		c = binary.AppendUvarint(c, dataLen)
		for _, n := range names {
			c = append(c, byte(len(n)))
			c = append(c, n...)
		}
		c = binary.LittleEndian.AppendUint64(c, uint64(ts))
		c = append(c, rowOps...)
		c = append(c, valLens...)
		return c
	}

	dayStart := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC).UnixNano()
	ts := testTime.UnixNano()
	goodCtrl := makeMinimalCtrl(ts, []string{"_msg", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 1}, 1, 2, 3)
	goodPayload := buildRawOWL3Payload(1, 0, goodCtrl, []byte("a{}"))
	if _, _, err := unmarshalPacked(goodPayload, day); err != nil {
		t.Fatalf("sanity minimal payload failed: %v", err)
	}

	malformed := []struct {
		name    string
		day     string
		payload []byte
	}{
		{"empty", day, nil},
		{"short_header", day, validPayload[:10]},
		{"exceeds_walMaxPacked", day, make([]byte, walMaxPacked+1)},
		{"zero_seq", day, func() []byte {
			p := slices.Clone(validPayload)
			binary.LittleEndian.PutUint64(p[:8], 0)
			return p
		}()},
		{"bad_day_format", "notaday!", validPayload},
		{"non_leap_day", "20260229", validPayload},
		{"wrong_day", "20261224", validPayload},
		{"ts_just_before_day", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(dayStart-1, []string{"_msg", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"ts_at_next_day", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(dayStart+int64(dayLength), []string{"_msg", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"reserved_flags", day, func() []byte {
			p := slices.Clone(validPayload)
			p[8] |= 0x10
			return p
		}()},
		{"unknown_ctrl_codec", day, func() []byte {
			p := slices.Clone(validPayload)
			p[8] = (p[8] &^ 0x03) | 0x02
			return p
		}()},
		{"unknown_data_codec", day, func() []byte {
			p := slices.Clone(validPayload)
			p[8] = (p[8] &^ 0x0C) | 0x08
			return p
		}()},
		{"ctrl_len_overflow", day, func() []byte {
			p := slices.Clone(validPayload)
			binary.LittleEndian.PutUint32(p[9:13], math.MaxUint32)
			return p
		}()},
		{"truncated_body", day, validPayload[:len(validPayload)-1]},
		{"corrupt_s2_ctrl_bomb", day, func() []byte {
			var bomb []byte
			bomb = binary.AppendUvarint(bomb, 100<<20)
			bomb = append(bomb, 0x00, 'x')
			return buildRawOWL3Payload(1, walCodecS2, bomb, []byte("a{}"))
		}()},
		{"corrupt_s2_data_mismatch", day, func() []byte {
			enc := s2.Encode(nil, []byte("wrong length data!!"))
			return buildRawOWL3Payload(1, walCodecS2<<2, goodCtrl, enc)
		}()},
		{"zero_rows", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream"}, nil, nil, 0, 0, 0), nil)},
		{"too_many_rows", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream"}, nil, nil, 4097, 8194, 8194), nil)},
		{"duplicate_names", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_msg"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"forbidden_time_name", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream", "_time"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"forbidden_stream_id_name", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream", "_stream_id"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"missing_msg", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"foo", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"missing_stream_in_row", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream", "foo"}, []byte{walPackedOpLiteral, 2, 0, 2}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"duplicate_field_in_row", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 0}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"name_id_out_of_range", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 9}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"repeat_on_row_0", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream"}, []byte{walPackedOpRepeat, 0}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"repeat_run_overflow", day, func() []byte {
			// 2 rows, row 0 literal, row 1 repeat with run=5 (> remaining 1 row).
			var c []byte
			c = binary.LittleEndian.AppendUint32(c, 1)
			c = binary.LittleEndian.AppendUint32(c, 2)
			c = binary.AppendUvarint(c, 2)
			c = binary.AppendUvarint(c, 2)
			c = binary.AppendUvarint(c, 4)
			c = binary.AppendUvarint(c, 6)
			c = append(c, 4, '_', 'm', 's', 'g', 7, '_', 's', 't', 'r', 'e', 'a', 'm')
			c = binary.LittleEndian.AppendUint64(c, uint64(ts))
			c = append(c, 0) // delta 0 for row 1
			c = append(c, walPackedOpLiteral, 2, 0, 1, walPackedOpRepeat, 4)
			c = append(c, 0, 1, 0, 1)
			return buildRawOWL3Payload(1, 0, c, []byte("a{}a{}"))
		}()},
		{"reuse_missing_layout", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream"}, []byte{0}, []byte{0, 1}, 1, 2, 3), []byte("a{}"))},
		{"trailing_ctrl_bytes", day, buildRawOWL3Payload(1, 0, append(slices.Clone(goodCtrl), 0x00), []byte("a{}"))},
		{"unused_data_bytes", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 0}, 1, 2, 3), []byte("a{}"))},
		{"data_len_mismatch", day, buildRawOWL3Payload(1, 0, goodCtrl, []byte("a{}extra"))},
		{"val_len_overflow", day, buildRawOWL3Payload(1, 0, makeMinimalCtrl(ts, []string{"_msg", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 1}, []byte{0, 50}, 1, 2, 3), []byte("a{}"))},
		{"wide_names_id_out_of_range", day, func() []byte {
			names := make([]string, 260)
			names[0], names[1] = "_msg", "_stream"
			for i := 2; i < len(names); i++ {
				names[i] = fmt.Sprintf("f%d", i)
			}
			var ops []byte
			ops = append(ops, walPackedOpLiteral, 2, 0)
			ops = binary.AppendUvarint(ops, 300) // out of range (>= 260)
			c := makeMinimalCtrl(ts, names, ops, []byte{0, 1}, 1, 2, 3)
			return buildRawOWL3Payload(1, 0, c, []byte("a{}"))
		}()},
		{"name_len_129", day, func() []byte {
			var c []byte
			c = binary.LittleEndian.AppendUint32(c, 1)
			c = binary.LittleEndian.AppendUint32(c, 2)
			c = binary.AppendUvarint(c, 1)
			c = binary.AppendUvarint(c, 2)
			c = binary.AppendUvarint(c, 2)
			c = binary.AppendUvarint(c, 3)
			c = append(c, 129)
			c = append(c, bytes.Repeat([]byte{'x'}, 129)...)
			c = append(c, 7)
			c = append(c, "_stream"...)
			c = binary.LittleEndian.AppendUint64(c, uint64(ts))
			c = append(c, walPackedOpLiteral, 2, 0, 1, 0, 1)
			return buildRawOWL3Payload(1, 0, c, []byte("a{}"))
		}()},
		{"oversized_row_over_2MiB", day, func() []byte {
			bigLen := uint64(walPackedMaxRowSize)
			var valLens []byte
			valLens = binary.AppendUvarint(valLens, bigLen-1)
			valLens = append(valLens, 1)
			c := makeMinimalCtrl(ts, []string{"_msg", "_stream"}, []byte{walPackedOpLiteral, 2, 0, 1}, valLens, 1, 2, bigLen+2)
			return buildRawOWL3Payload(1, 0, c, bytes.Repeat([]byte{'a'}, int(bigLen+2)))
		}()},
		{"oversized_batch_over_6MiB", day, func() []byte {
			// 4 rows each ~1.6 MiB -> each row < 2 MiB, total > 6 MiB.
			rowDataLen := uint64(1_600_000)
			var c []byte
			c = binary.LittleEndian.AppendUint32(c, 1)
			c = binary.LittleEndian.AppendUint32(c, 2)
			c = binary.AppendUvarint(c, 4)
			c = binary.AppendUvarint(c, 2)
			c = binary.AppendUvarint(c, 8)
			c = binary.AppendUvarint(c, 4*(rowDataLen+2))
			c = append(c, 4, '_', 'm', 's', 'g', 7, '_', 's', 't', 'r', 'e', 'a', 'm')
			c = binary.LittleEndian.AppendUint64(c, uint64(ts))
			c = append(c, 0, 0, 0)
			c = append(c, walPackedOpLiteral, 2, 0, 1, walPackedOpRepeat, 2)
			for range 4 {
				c = binary.AppendUvarint(c, rowDataLen-1)
				c = append(c, 1)
			}
			// dataLen itself > walPackedMaxData (6 MiB) is rejected early before data alloc.
			return buildRawOWL3Payload(1, 0, c, nil)
		}()},
	}

	for _, tc := range malformed {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := unmarshalPacked(tc.payload, tc.day); err == nil {
				t.Fatalf("expected error for malformed case %s", tc.name)
			}
		})
	}
}

func FuzzUnmarshalPacked(f *testing.F) {
	day := "20261225"
	var buf walBuffer
	for _, b := range []batch{
		makeSyntheticUniformBatch(1),
		makeSyntheticUniformBatch(16),
		makeSyntheticWideBatch(8, 20),
		makeSyntheticSparseBatch(12, 300, 6),
	} {
		if frame, err := buf.marshalPacked(b); err == nil && frame != nil {
			sealed := sealTestFrame(frame, 1)
			f.Add(sealed[walHeader:])
		}
	}
	f.Add([]byte("invalid"))
	f.Add(make([]byte, 32))
	f.Fuzz(func(t *testing.T, data []byte) {
		b, seq, err := unmarshalPacked(data, day)
		if err != nil {
			return
		}
		if seq == 0 || b.packed == nil {
			t.Fatalf("invalid accepted batch: seq=%d packed=%v", seq, b.packed != nil)
		}
		validated, err := packedBatch(b.tenant, b.packed)
		if err != nil {
			t.Fatalf("unmarshalPacked accepted batch rejected by packedBatch: %v", err)
		}
		if validated.size != b.size || validated.first != b.first || validated.last != b.last {
			t.Fatalf("metadata mismatch: %+v vs %+v", validated, b)
		}
	})
}

func BenchmarkWALPackedVsOWL2(b *testing.B) {
	day := "20261225"
	datasets := []struct {
		name string
		b    batch
	}{
		{"uniform_1000", makeSyntheticUniformBatch(1000)},
		{"high_card_1000", makeSyntheticHighCardBatch(1000)},
		{"wide_500x60", makeSyntheticWideBatch(500, 60)},
		{"sparse_1000x500", makeSyntheticSparseBatch(1000, 500, 12)},
	}

	for _, ds := range datasets {
		b.Run(ds.name, func(b *testing.B) {
			var owl2Buf, owl3Buf walBuffer
			owl2Frame, err := owl2Buf.marshalRows(ds.b)
			if err != nil {
				b.Fatal(err)
			}
			owl3Frame, err := owl3Buf.marshalPacked(ds.b)
			if err != nil || owl3Frame == nil {
				b.Fatal(err, owl3Frame == nil)
			}
			owl2Payload := sealTestFrame(owl2Frame, 1)[walHeader:]
			owl3Payload := sealTestFrame(owl3Frame, 1)[walHeader:]

			b.Run("marshal_OWL2", func(b *testing.B) {
				var wb walBuffer
				b.ReportAllocs()
				b.SetBytes(int64(ds.b.size))
				b.ResetTimer()
				for range b.N {
					f, err := wb.marshalRows(ds.b)
					if err != nil {
						b.Fatal(err)
					}
					b.ReportMetric(float64(len(f)), "frameB")
				}
			})
			b.Run("marshal_OWL3", func(b *testing.B) {
				var wb walBuffer
				b.ReportAllocs()
				b.SetBytes(int64(ds.b.size))
				b.ResetTimer()
				for range b.N {
					f, err := wb.marshalPacked(ds.b)
					if err != nil || f == nil {
						b.Fatal(err)
					}
					b.ReportMetric(float64(len(f)), "frameB")
				}
			})
			b.Run("unmarshal_OWL2", func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(ds.b.size))
				b.ResetTimer()
				for range b.N {
					if _, _, err := unmarshalBatch(owl2Payload, day, false); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("unmarshal_OWL3", func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(ds.b.size))
				b.ResetTimer()
				for range b.N {
					if _, _, err := unmarshalPacked(owl3Payload, day); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}
