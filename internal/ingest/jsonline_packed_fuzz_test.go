package ingest

import (
	"bytes"
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Compare packed acceptance with the independent encoding/json decoder.
// A false return from Append must leave every prior span complete. Both
// decoders see the same ordered events and logical arrival time.
func FuzzPackedJSONLines(f *testing.F) {
	for i, seed := range accountingCases {
		f.Add([]byte(seed), uint8(i))
	}
	for _, seed := range []string{
		`{"a.b":1,"a":{"b":2}}`,
		`{"a":{},"a":{"b":null}}`,
		`{"user":{"id":"12"},"user":{"id":"21"}}`,
		`{"node":"🦦","n":1.20e-20,"ts":-1.01,"body":"hi"}`,
		`{"body":"s","_msg":"v","ts":0,"_time":"bad"}`,
		`{"service":"web","_msg":"𐀀","node":"Å","json":{"b":false}}`,
		`{"service":["en","de"],"body":"quoted \"string\"\nline","node":["<&>","\u2028"]}`,
		`{"_msg":["a", "b", 1.00e+07, true, false, null],"node":"\uD800"}`,
		`{"a":[null],"a":{},"body":[1,]}`,
		`{"node":[[1,2]],"service":[{"x":true}]}`,
		"{\"a\":{\"b\":1}}\n{\"a.b\":true}\n{\"a.b\":1,\"a\":{\"b\":2}}",
		"{\"a\":{\"b\":null}}\n{\"q\":{\"b\":true}}\n{\"q\":{\"b\":-0}}",
	} {
		f.Add([]byte(seed), uint8(3))
	}
	f.Fuzz(func(t *testing.T, src []byte, mode uint8) {
		if len(src) > 8192 || bytes.Count(src, []byte{'\n'}) > 18 {
			t.Skip()
		}
		var opts Options
		if mode&1 != 0 {
			opts.MsgFields = []string{"body"}
			opts.TimeFields = []string{"ts"}
		}
		if mode&2 != 0 {
			opts.StreamFields = []string{"api", "service", "site", "a.b", "body", "node", "node", "ts", "name=s"}
		}
		if mode&4 != 0 {
			opts.MsgFields = []string{"user.id"}
			opts.TimeFields = []string{"event.ts"}
		}
		if mode&8 != 0 {
			opts.StreamFields = []string{"a.b", "body", "_time", "node", "a", "x", "n", "user", "service"}
		}
		tenant := logdata.Tenant{Account: uint32(mode), Project: 55}
		s := &Server{Now: func() time.Time { return time.Unix(1798200000, int64(mode)) }}
		if mode&16 != 0 {
			s.MaxFields = 3
		}
		if mode&32 != 0 {
			s.DefaultMsg = "default 🦦"
		}
		want := s.NewBatch(t.Context(), "jsonline", tenant, opts)
		s.WritePacked = func(_ context.Context, _ logdata.Tenant, _ *logdata.PackedRows) error { return nil }
		b := s.NewBatch(t.Context(), "jsonline", tenant, opts)
		p := b.jsonPacker(int64(len(src)))
		if p == nil {
			t.Fatal("expected supported options")
		}
		// A reused position must be checked against both its parent and leaf.
		prefix := []byte(`{"a":{"b":1},"node":"blue","_msg":"first"}`)
		for _, line := range append([][]byte{prefix}, bytes.Split(src, []byte{'\n'})...) {
			size, handled, err := p.Append(line)
			if !handled {
				if size != 0 || err != nil || p.Len() != len(want.pending) {
					t.Fatalf("unhandled line changed the batch: %q", line)
				}
				continue
			}
			// A non-empty preserve map with no true entries selects encoding/json
			// for all inputs while preserving the ordinary flattening rules.
			fields, expected := logdata.FlattenJSON(line, map[string]bool{"": false})
			if expected == nil {
				expected = want.Add(Record{Fields: fields})
			}
			if fmt.Sprint(err) != fmt.Sprint(expected) || p.Len() != len(want.pending) {
				t.Fatalf("mode %d for %q: handled error %v, expected %v", mode, line, err, expected)
			}
			if expected == nil && size != want.pending[len(want.pending)-1].Size() {
				t.Fatalf("wrong row size %d for %q", size, line)
			}
		}
		if p.Len() == 0 {
			return
		}
		rows := verifyPackedBatch(t, tenant, p.Take())
		for i, row := range rows {
			w := want.pending[i]
			if row.Time != w.Time || !maps.Equal(row.Fields, w.Fields) {
				t.Fatalf("mode %d input %q row %d: got %v, expected %v", mode, src, i, row, w)
			}
		}
	})
}
