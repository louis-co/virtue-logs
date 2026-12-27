package transform

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func FuzzTransform(f *testing.F) {
	for _, pipe := range oracleCases {
		stages, err := ql.Split(pipe, '|')
		if err != nil {
			f.Fatal(err)
		}
		for _, stage := range stages {
			f.Add(stage, "hello abc 123")
		}
	}
	for _, stage := range []string{
		"math --1", "eval 1 - (a * 2)", "math now() as x, rand() as y",
		"copy * as backup.*", "fields ('x')", "extract '<x><y>'", "unpack_json fields(*) preserve_keys (data)",
		"replace_regexp ('()?', '$0')", "unroll if (k:v) by (a,b)", "time_add 1d", "hash(a) as h",
	} {
		f.Add(stage, "[{},1,null]")
	}
	f.Fuzz(func(t *testing.T, stage, text string) {
		if len(stage) > 4096 || len(text) > 4096 {
			return
		}
		env := testEnv()
		env.MaxBytes = 128 << 10
		st, err := Compile(stage, env)
		if err != nil {
			return
		}
		if st.Apply == nil || !Recognizes(stage) {
			t.Fatalf("invalid compiled stage %q", stage)
		}
		out, err := st.Apply([]ql.Row{{Fields: fields{"_msg": text, "a": text, "b": "1", "k": "v"}}, {}})
		if err != nil {
			return
		}
		size := 0
		for _, row := range out {
			if len(row.Fields) > maxFields {
				t.Fatal("field limit exceeded")
			}
			size += row.Size()
		}
		if int64(size) > env.MaxBytes {
			t.Fatal("output limit exceeded")
		}
	})
}

func FuzzDecode(f *testing.F) {
	for _, s := range []string{"", "{", `{"x":[true,{"α":0},null],"data":{"a":1}}`, `["quote\"","foo","",null,1e-7,{"a":true}]`, "x=y r=\"a b\"", "<165>1 2016-01-01T00:00:00Z host app 1 - - message", "1.23456789e8", "-0.0", "A&lt;foo", "abc\u0000<>\\\""} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if len(s) > 32768 {
			return
		}
		_, _ = parseJSON(s, map[string]bool{"data": true}, 1<<20)
		_, _ = parseLogfmt(s)
		_, _ = arrayValues(s)
		_, _ = unixNanos(s)
		if _, err := collapseNumbers(s, 1<<20); err != nil {
			t.Fatal(err)
		}
		b := quoteJSON(s)
		var v string
		if err := json.Unmarshal([]byte(b), &v); err != nil {
			t.Fatal(err)
		}
		if strings.ToValidUTF8(s, "?") == s && v != s {
			t.Fatal("JSON string round-trip changed content")
		}
	})
}
