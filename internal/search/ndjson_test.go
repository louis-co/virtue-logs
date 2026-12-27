package search

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func FuzzNDJSONString(f *testing.F) {
	for _, s := range []string{"", "plain", "𐐀", "&<data>", "\u2028\u2029", "\"\\/\n\r\t", "\x00\x01\x1f\x7f\xfe\xff"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		want, _ := json.Marshal(s)
		got := appendJSONString([]byte("prefix"), s)
		if string(got) != "prefix"+string(want) {
			t.Fatalf("JSON string mismatch %q != %q", got, want)
		}
	})
}

// Use the previous field-at-a-time output as an independent byte oracle.
func standardRows(rows []ql.Row, columns []string) string {
	var b strings.Builder
	for _, r := range rows {
		first := true
		for _, k := range columnOrder(columns, r.Fields) {
			if r.Fields[k] == "" {
				continue
			}
			if first {
				b.WriteByte('{')
			} else {
				b.WriteByte(',')
			}
			key, _ := json.Marshal(k)
			value, _ := json.Marshal(r.Fields[k])
			b.Write(key)
			b.WriteByte(':')
			b.Write(value)
			first = false
		}
		if !first {
			b.WriteString("}\n")
		}
	}
	return b.String()
}

func TestNDJSONEncodingAndScratch(t *testing.T) {
	wide := map[string]string{}
	for i := range 1024 {
		wide["long-"+strconv.Itoa(i)] = strings.Repeat("value", 20)
	}
	rows := []ql.Row{
		{Fields: map[string]string{"b": "1", "a": "A"}},
		{Fields: map[string]string{"a": "r", "b": "d"}},
		{Fields: map[string]string{"c": "new", "a": ""}},
		{Fields: map[string]string{"": "value", "<hidden>": "&'", "c": "\n", "d\t": "⏰\u2029", "e": "\xff"}},
		{Fields: map[string]string{"empty": ""}},
		{},
		{Fields: wide},
		{Fields: map[string]string{"e": "tiny", "a": "last"}},
	}
	var result bytes.Buffer
	w := &ndjsonWriter{out: &result}
	for _, columns := range [][]string{nil, {"c", "a", "c", "b", "not present"}, nil} {
		result.Reset()
		if err := w.writeRows(t.Context(), rows, columns); err != nil {
			t.Fatal(err)
		}
		if want := standardRows(rows, columns); result.String() != want {
			t.Fatalf("encoding differs: %.300q vs %.300q", result.String(), want)
		}
		if len(w.buf) != 0 || cap(w.buf) > 64<<10 || len(w.keys) != 0 || cap(w.keys) > 256 || w.mixed {
			t.Fatal("retained oversized buffer or prior schema")
		}
		for _, key := range w.keys[:cap(w.keys)] {
			if key != "" {
				t.Fatal("retained key", key)
			}
		}
	}
}

type ndjsonSink func([]byte) (int, error)

func (s ndjsonSink) Write(p []byte) (int, error) { return s(p) }

func TestNDJSONWriteFailureAndCancellation(t *testing.T) {
	rows := make([]ql.Row, 128)
	for i := range rows {
		rows[i].Fields = map[string]string{"n": strconv.Itoa(i), "x": strings.Repeat("d", 2048)}
	}
	for _, failure := range []error{nil, io.ErrClosedPipe} {
		calls := 0
		w := ndjsonWriter{out: ndjsonSink(func(p []byte) (int, error) { calls++; return len(p) - 1, failure })}
		err := w.writeRows(t.Context(), rows, nil)
		if failure == nil {
			failure = io.ErrShortWrite
		}
		if calls != 1 || !errors.Is(err, failure) {
			t.Fatal("ignored write failure", calls, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls int
	w := ndjsonWriter{out: ndjsonSink(func(p []byte) (int, error) { calls++; cancel(); return len(p), nil })}
	if err := w.writeRows(ctx, rows, nil); !errors.Is(err, context.Canceled) || calls > 2 {
		t.Fatal("missed cancellation", calls, err)
	}
}
