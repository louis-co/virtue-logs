package store

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func messageEvents(n int, labels bool) []logdata.Row {
	out := make([]logdata.Row, n)
	for i := range n {
		app := []string{"cart", "login", "index"}[i%3]
		user := strconv.Itoa(98200 + i)
		status := []string{"200", "503"}[i%2]
		msg := "handled account " + user + " in μs, status=" + status
		if i%7 == 1 {
			msg = "deadline for " + user + " \x00 log body\n"
		}
		if labels {
			msg = app + " / request " + user + " status=" + status
		}
		if i%307 == 0 {
			msg = "literal exception " + strconv.Itoa(i) + " \xff"
		}
		r := testRow(tenantA, testTime.UnixNano()+int64(i), msg)
		r.Fields["account"] = user
		r.Fields["status"] = status
		r.Fields["app"] = app
		r.Fields["_stream"] = fmt.Sprintf("{app=%q}", app)
		r.Fields["_stream_id"] = logdata.StreamID(tenantA, r.Fields["_stream"])
		out[i] = r
	}
	return out
}

func TestStructuredMessageReadPaths(t *testing.T) {
	for _, labels := range []bool{false, true} {
		dir := t.TempDir()
		opts := stagedOptions("sync")
		rows := messageEvents(3601, labels)
		db := openTest(t, dir, opts)
		requireOK(t, db.Write(t.Context(), tenantA, rows))
		awaitStaging(t, db)
		for _, sealed := range []bool{false, true} {
			p := db.days["20261225"]
			var part *part
			if sealed {
				part = p.parts[0]
			} else {
				part = p.staged[0]
			}
			b := part.blocks[0]
			c := indexColumn(t, b, "_msg")
			if c.codec != indexMessage || !b.validMessageRefs() || len(b.labels) != 1 || c.Packed*10 >= c.expanded {
				t.Fatalf("expected compact structured messages and derived stream, got %+v labels=%v", c, b.labels)
			}
			for _, cols := range [][]string{nil, {"_msg"}, {"_msg", "app"}, {"_msg", "_stream"}, {"_msg", "_stream_id"}, {"status", "account"}, {"_stream_id"}, {}} {
				got := readTest(t, db, tenantA, ScanOptions{Columns: cols})
				if len(got) != len(rows) {
					t.Fatal(len(got))
				}
				for i, r := range got {
					checkProjection(t, r, rows[i], cols)
				}
				err := db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(view *ColumnBlock) error {
					all, e := view.SelectTime(0, 0)
					if e != nil {
						return e
					}
					s := all.Filter(func(i int) bool { return i%113 == 0 })
					got, e := view.Rows(s, cols, true)
					if e != nil {
						return e
					}
					for i, r := range got {
						checkProjection(t, r, rows[s.At(s.Len()-1-i)], cols)
					}
					return nil
				})
				requireOK(t, err)
			}
			for _, search := range []string{"deadline", "cart", "literal", "503", "98205", "account", "μs"} {
				match := func(x string) bool { return strings.Contains(x, search) }
				pred := ColumnTest{Field: "_msg", Accept: match, DigitInvariant: !strings.ContainsAny(search, "0123456789"), Literal: search}
				err := db.ScanBlocks(t.Context(), tenantA, ScanOptions{}, func(view *ColumnBlock) error {
					all, e := view.SelectTime(0, 0)
					if e != nil {
						return e
					}
					s, e := view.Match(all, []ColumnTest{pred})
					if e != nil {
						return e
					}
					got, e := view.Rows(s, []string{"_msg"}, false)
					if e != nil {
						return e
					}
					j := 0
					for i, r := range rows {
						if !match(r.Fields["_msg"]) {
							continue
						}
						if j == len(got) || s.At(j) != i || got[j].Fields["_msg"] != r.Fields["_msg"] {
							t.Fatalf("wrong match or shape leaked, row %d search %q", i, search)
						}
						j++
					}
					if j != len(got) {
						t.Fatalf("extra rows for %q", search)
					}
					return nil
				})
				requireOK(t, err)
			}
			if sealed {
				raw, err := os.ReadFile(part.path)
				requireOK(t, err)
				count, err := VerifyPart(t.Context(), bytes.NewReader(raw), int64(len(raw)), "20261225")
				requireOK(t, err)
				if count != int64(len(rows)) {
					t.Fatal(count)
				}
				copy(raw[len(raw)-4:], "OVL3")
				if _, err = readPartIndex(bytes.NewReader(raw), int64(len(raw)), "old"); err == nil {
					t.Fatal("accepted new tag in old format")
				}
			} else {
				requireOK(t, db.Close())
				db = openTest(t, dir, opts)
			}
		}
	}
}

func checkProjection(t *testing.T, got, want logdata.Row, cols []string) {
	t.Helper()
	if cols != nil {
		m := maps.Clone(want.Fields)
		for k := range m {
			if !slices.Contains(cols, k) {
				delete(m, k)
			}
		}
		want.Fields = m
	}
	if got.Time != want.Time || !maps.Equal(got.Fields, want.Fields) {
		t.Fatalf("projection %v mismatch: %v want %v", cols, got, want)
	}
}

func encodedMessages(t testing.TB, n int) ([]byte, uint64, int, func(int, byte) string) {
	t.Helper()
	rows := messageEvents(n, true)
	batches := []batch{{tenant: tenantA, rows: rows}}
	cols := buildColumns(tenantA, batches, orderRows(batches))
	names := slices.Sorted(maps.Keys(cols))
	c := cols["_msg"]
	raw, refs := c.messageValues(n, names, cols)
	if len(raw) == 0 {
		t.Fatal("no patterns")
	}
	return raw, refs, len(c.data), func(i int, j byte) string { return rows[i].Fields[names[j]] }
}

func TestStructuredMessageIntegrity(t *testing.T) {
	const n = 1027
	raw, refs, size, value := encodedMessages(t, n)
	d, err := parseMessages(raw, n, size, refs)
	requireOK(t, err)
	_, err = d.expand(value)
	requireOK(t, err)
	if _, err = d.expand(func(i int, j byte) string { return strings.Repeat("a", len(value(i, j))) }); err == nil {
		t.Fatal("changed argument accepted")
	}
	if _, err = d.expand(func(int, byte) string { return "" }); err == nil {
		t.Fatal("absent argument accepted")
	}
	if _, err = d.expand(func(int, byte) string { return strings.Repeat("x", maxMessageBytes+1) }); err == nil {
		t.Fatal("oversized argument accepted")
	}
	for _, lim := range []int{size - 1, size + 1} {
		bad, e := parseMessages(raw, n, lim, refs)
		if e == nil {
			_, e = bad.expand(value)
		}
		if e == nil {
			t.Fatal("wrong expanded size accepted")
		}
	}
	if _, err = parseMessages(raw, n, size, refs^1); err == nil {
		t.Fatal("changed dependencies accepted")
	}
	for i := range len(raw) {
		if _, err = parseMessages(raw[:i], n, size, refs); err == nil {
			t.Fatalf("accepted truncation at %d", i)
		}
	}
	for _, col := range []string{"_time", "_msg", "_stream", "_stream_id"} {
		b := block{Columns: []column{{Name: col}}, messageRefs: 1}
		if b.validMessageRefs() {
			t.Fatal("unsafe input", col)
		}
	}
	b := block{Columns: []column{{Name: "ok"}}, messageRefs: 2}
	if b.validMessageRefs() {
		t.Fatal("reference outside block")
	}
}

func TestMessageFallback(t *testing.T) {
	const n = 800
	rows := messageEvents(n, true)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := range rows {
		rows[i].Fields["_msg"] = fmt.Sprintf("varying text %016x:%016x", rng.Uint64(), rng.Uint64())
	}
	batches := []batch{{tenant: tenantA, rows: rows}}
	cols := buildColumns(tenantA, batches, orderRows(batches))
	if data, refs := cols["_msg"].messageValues(n, slices.Sorted(maps.Keys(cols)), cols); data != nil || refs != 0 {
		t.Fatal("used cross-column path for unrelated high-cardinality strings")
	}
}

func FuzzStructuredMessages(f *testing.F) {
	const n = 512
	raw, refs, size, value := encodedMessages(f, n)
	f.Add(raw, refs, uint32(size))
	f.Add(raw[:12], uint64(0), uint32(5156))
	f.Fuzz(func(t *testing.T, payload []byte, fields uint64, expanded uint32) {
		if expanded > 1<<16 || len(payload) > 1<<16 {
			return
		}
		d, err := parseMessages(payload, n, int(expanded), fields)
		if err != nil {
			return
		}
		// Only a real block with these source fields can supply values.
		if fields != refs {
			return
		}
		v, err := d.expand(value)
		if err != nil {
			return
		}
		raw := make([]byte, 0, expanded)
		for i := range n {
			x := v.values.At(i)
			raw = binary.AppendUvarint(append(raw, 0), uint64(len(x)))
			raw = append(raw, x...)
		}
		if len(raw) != int(expanded) {
			t.Fatal("wrong byte count")
		}
	})
}

func TestMessageFoldIncidentalFields(t *testing.T) {
	// The first row happens to contain literal words in three unrelated
	// fields. No projection should have to read them after pattern learning.
	const n = 513
	names := []string{"_msg", "event", "first", "last", "middle"}
	cols := map[string]*colBuilder{}
	for _, k := range names {
		cols[k] = &colBuilder{}
	}
	for i := range n {
		id := strconv.Itoa(600000 + i)
		cols["_msg"].add(i, "hello task "+id+" finished")
		cols["event"].add(i, id)
		for j, s := range []string{"hello", "finished", "task"} {
			if i != 0 {
				s = fmt.Sprintf("unrelated-%d", i)
			}
			cols[names[2+j]].add(i, s)
		}
	}
	raw, refs := cols["_msg"].messageValues(n, names, cols)
	if refs != 2 {
		t.Fatalf("wanted only event, refs=%b", refs)
	}
	table, err := parseMessages(raw, n, len(cols["_msg"].data), refs)
	requireOK(t, err)
	v, err := table.expand(func(i int, j byte) string { return strconv.Itoa(600000 + i) })
	requireOK(t, err)
	for i := range n {
		if v.values.At(i) != fmt.Sprintf("hello task %d finished", 600000+i) {
			t.Fatal("bad folded literal", i)
		}
	}
}

func FuzzLearnMessage(f *testing.F) {
	f.Add("a", "b", "c", "d", "other")
	f.Add("5", "6", "/path", "\x00", "77")
	f.Add("x", "", "123", "foo", "abc")
	f.Fuzz(func(t *testing.T, head, first, sep, last, tail string) {
		msg := head + first + sep + last + tail
		if len(msg) == 0 || len(msg) > maxMessageBytes {
			return
		}
		var cursors [maxMessageColumns]messageCursor
		var fields uint64
		for i, x := range []string{head, first, sep, last, tail} {
			if len(x) == 0 {
				continue
			}
			cursors[i] = messageCursor{value: []byte(x), next: 1}
			fields |= 1 << i
		}
		p := learnMessage([]byte(msg), &cursors, fields, 0)
		if !p.matches([]byte(msg), &cursors, 0) {
			t.Fatal("lost bytes on initial match")
		}
		for i := 1; i < len(p.args); i += 2 {
			p.args[i].first = nil
		}
		p.foldConstants()
		if !p.matches([]byte(msg), &cursors, 0) {
			t.Fatal("lost bytes after folding")
		}
	})
}
