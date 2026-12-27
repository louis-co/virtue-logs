package transform

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestArraysAndMeasures(t *testing.T) {
	f := fields{"_msg": "one, two,, four,", "words": "é_😄 1 é_ 文字.4", "x": "abc", "a": "[\"alpha\",\"β\",1,true,false,null,{\"x\": 1},[5, \"y\"]]", "bad": "[1, 2] trailing"}
	for query, want := range map[string]string{
		"split ','":                               "[\"one\",\" two\",\"\",\" four\",\"\"]",
		"split '' from x as _msg":                 "[\"a\",\"b\",\"c\"]",
		"split ',' from unknown as _msg":          "[\"\"]",
		"split '' from unknown as _msg":           "[]",
		"unpack_words from words as _msg":         "[\"é_\",\"1\",\"é_\",\"文字\",\"4\"]",
		"unpack_words words _msg drop_duplicates": "[\"é_\",\"1\",\"文字\",\"4\"]",
		"unpack_words from missing as _msg":       "[]",
		"json_array_concat '|' from a as _msg":    "alpha|β|1|true|false|null|{\"x\":1}|[5,\"y\"]",
		"json_array_concat from a as _msg":        "alphaβ1truefalsenull{\"x\":1}[5,\"y\"]",
		"json_array_concat from missing as _msg":  "",
		"json_array_len(a)":                       "8",
		"json_array_len bad":                      "0",
		"json_array_len(missing)":                 "0",
		"len(words)":                              "22",
		"len missing":                             "0",
		"hash(x)":                                 "7930733036767641",
		"hash missing":                            "1929880503118233",
	} {
		if got := transformOne(t, query, f)["_msg"]; got != want {
			t.Errorf("%s = %q want %q", query, got, want)
		}
	}
	if got := transformOne(t, "split ',' from _msg as x", f); got["x"] != "[\"one\",\" two\",\"\",\" four\",\"\"]" || got["_msg"] != f["_msg"] {
		t.Fatal(got)
	}
	if got := transformOne(t, "unpack_words from words drop_duplicates", f); got["words"] != "[\"é_\",\"1\",\"文字\",\"4\"]" {
		t.Fatal(got)
	}
}

func TestUnroll(t *testing.T) {
	f := fields{"a": "[1,2]", "b": "[\"one\", \"two\", \"three\"]", "k": "v"}
	for _, query := range []string{"unroll a,b", "unroll (a,b)", "unroll by (a,b)", "unroll by a,b", "unroll if (k:v) (a,b)", "unroll a,b,a"} {
		got := apply(t, query, f)
		if len(got) != 3 {
			t.Errorf("%s returned %d rows", query, len(got))
			continue
		}
		if !maps.Equal(got[0].Fields, fields{"a": "1", "b": "one", "k": "v"}) || got[1].Fields["a"] != "2" || !maps.Equal(got[2].Fields, fields{"b": "three", "k": "v"}) {
			t.Error(got)
		}
		got[1].Fields["k"] = "mutated"
		if got[0].Fields["k"] != "v" || got[2].Fields["k"] != "v" {
			t.Fatal("shared maps in unroll")
		}
	}
	if got := apply(t, "unroll if (k:no) (a,b)", f); len(got) != 1 || !maps.Equal(got[0].Fields, f) {
		t.Fatal(got)
	}
	for _, v := range []string{"[]", "[", "[1] garbage", "{}", "test", ""} {
		if got := apply(t, "unroll a", fields{"a": v, "k": "v"}); len(got) != 1 || !maps.Equal(got[0].Fields, fields{"k": "v"}) {
			t.Error(got)
		}
	}
	rows := apply(t, "unroll j", fields{"j": "[{\"name\": \"Ada\"},{\"name\": \"Joe\"},null]"})
	if len(rows) != 3 || rows[2].Fields["j"] != "null" {
		t.Fatal(rows)
	}
	names, err := mustCompile(t, "unpack_json from j").Apply(rows)
	if err != nil || names[0].Fields["name"] != "Ada" || names[1].Fields["name"] != "Joe" {
		t.Fatal(names, err)
	}
}

func TestArrayLimits(t *testing.T) {
	for _, q := range []string{"unroll", "unroll abc*", "unroll ()", "split", "len(a,b)", "hash()", "json_array_len()", "unpack_words if (*)"} {
		if _, err := Compile(q, testEnv()); err == nil {
			t.Errorf("accepted %s", q)
		}
	}
	for _, query := range []string{"unroll a", "split ',' from a", "json_array_concat 'abcdefghij' from a"} {
		st, err := Compile(query, ql.Env{MaxBytes: 60})
		if err != nil {
			t.Fatal(err)
		}
		_, err = st.Apply([]ql.Row{{Fields: fields{"a": "[1,2,3,4,5,6,7,8]", "b": strings.Repeat("z", 18)}}})
		if !errors.Is(err, errBudget) {
			t.Errorf("%s: %v", query, err)
		}
	}
}
