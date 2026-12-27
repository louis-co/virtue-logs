package transform

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func testEnv() ql.Env {
	return ql.Env{
		Now: time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC),
		Compile: func(s string) (ql.Filter, error) {
			if s == "*" {
				return ql.Filter{Match: func(ql.Row) bool { return true }}, nil
			}
			k, v, ok := strings.Cut(s, ":")
			if !ok {
				return ql.Filter{}, fmt.Errorf("invalid filter %q", s)
			}
			v, err := ql.Unquote(strings.TrimPrefix(v, "="))
			if err != nil {
				return ql.Filter{}, err
			}
			return ql.Filter{Match: func(r ql.Row) bool { return r.Fields[k] == v }}, nil
		},
	}
}
func mustCompile(t *testing.T, s string) ql.Stage {
	t.Helper()
	if !Recognizes(s) {
		t.Fatalf("not recognized %q", s)
	}
	st, err := Compile(s, testEnv())
	if err != nil {
		t.Fatalf("compile %s: %v", s, err)
	}
	if st.Apply == nil {
		t.Fatal("nil stage")
	}
	return st
}

func apply(t *testing.T, s string, input ...fields) []ql.Row {
	t.Helper()
	st := mustCompile(t, s)
	rows := make([]ql.Row, len(input))
	for i, f := range input {
		rows[i].Fields = maps.Clone(f)
		if stamp, err := time.Parse(time.RFC3339Nano, f["_time"]); err == nil {
			rows[i].Time = stamp.UnixNano()
		}
	}
	out, err := st.Apply(rows)
	if err != nil {
		t.Fatalf("%s: %v", s, err)
	}
	return out
}
func transformOne(t *testing.T, s string, input fields) fields {
	t.Helper()
	rows := apply(t, s, input)
	if len(rows) != 1 {
		t.Fatalf("%s: got %d rows", s, len(rows))
	}
	return rows[0].Fields
}

func TestProject(t *testing.T) {
	f := fields{"n": "1", "f": "red", "obj.a": "a", "obj.b": "b", "_time": "2026-04-03T12:00:00Z"}
	for _, query := range []string{"fields n,f,n", "KEEP n, f,n"} {
		stage := mustCompile(t, query)
		if !stage.DropsTime || !reflect.DeepEqual(stage.Columns, []string{"n", "f"}) || !reflect.DeepEqual(stage.Columns, stage.Needs) {
			t.Errorf("bad metadata: %+v", stage)
		}
		if got := transformOne(t, query, f); !maps.Equal(got, fields{"n": "1", "f": "red"}) {
			t.Errorf("%s: %v", query, got)
		}
	}
	if stage := mustCompile(t, "fields obj.*, _t*"); stage.DropsTime || stage.Needs != nil || stage.Columns != nil {
		t.Errorf("wildcard: %+v", stage)
	}
	for _, alias := range []string{"del", "delete", "drop", "rm"} {
		got := transformOne(t, alias+" 'obj.'*,_time", f)
		if !maps.Equal(got, fields{"n": "1", "f": "red"}) {
			t.Errorf("%s: %v", alias, got)
		}
	}
	for _, tc := range []struct {
		query string
		want  fields
	}{
		{"fields obj.*,o*,n", fields{"n": "1", "obj.a": "a", "obj.b": "b"}},
		{"fields nope", fields{}},
		{"mv obj.* as *, f as 'label text', n f", fields{"a": "a", "b": "b", "label text": "red", "f": "1", "_time": f["_time"]}},
		{"rename obj.* as obj, n as missing, missing n", fields{"obj": "b", "f": "red", "n": "1", "_time": f["_time"]}},
		{"cp obj.* as copy.*, copy.b as n", fields{"obj.a": "a", "obj.b": "b", "copy.a": "a", "copy.b": "b", "n": "b", "f": "red", "_time": f["_time"]}},
		{"copy f n, n as 'other field', missing f", fields{"obj.a": "a", "obj.b": "b", "other field": "red", "n": "red", "_time": f["_time"]}},
	} {
		if got := transformOne(t, tc.query, f); !maps.Equal(tc.want, got) {
			t.Errorf("%s: %v want %v", tc.query, got, tc.want)
		}
	}
	rows := apply(t, "drop_empty_fields", fields{}, fields{"f": ""}, fields{"f": "red", "g": ""})
	if len(rows) != 1 || !maps.Equal(rows[0].Fields, fields{"f": "red"}) {
		t.Error(rows)
	}
}

func TestLabelsAndTime(t *testing.T) {
	f := fields{"_time": "2026-01-01T00:00:00.000000123Z", "hostname": "prod", "region": "ch", "_stream": "{}", "_stream_id": "old"}
	rows := apply(t, "set_stream_fields if (hostname:prod) region,host*,missing", f, fields{"hostname": "other", "_stream_id": "stable"})
	if len(rows) != 2 || rows[0].Fields["_stream"] != "{hostname=\"prod\",region=\"ch\"}" || rows[0].Fields["_stream_id"] != "" || rows[1].Fields["_stream_id"] != "stable" {
		t.Fatal(rows)
	}
	shifted := apply(t, "time_add -1d5m", f)[0]
	if got := shifted.Fields["_time"]; got != "2025-12-30T23:55:00.000000123Z" || logdata.FormatTime(shifted.Time) != got {
		t.Fatal(shifted)
	}
	alt := transformOne(t, "time_add 1h at event", fields{"event": "2026-07-28T00:00:00+02:00"})
	if alt["event"] != "2026-07-27T23:00:00Z" {
		t.Fatal(alt)
	}
	if got := transformOne(t, "time_add 1h at n", fields{"n": "1234"}); got["n"] != "1234" {
		t.Fatal(got)
	}
	if got := transformOne(t, "coalesce(missing,host*,region) default fallback as best", f)["best"]; got != "prod" {
		t.Error(got)
	}
	if got := transformOne(t, "coalesce(missing) default 'none here'", f)["_msg"]; got != "none here" {
		t.Error(got)
	}
}

func TestUnpackJSON(t *testing.T) {
	f := fields{"_msg": `{"a":"","b":null,"c":"xx","obj":{"name":"Joe","id":48241374875638667},"tags":[1, "test", true],"ready":false}`, "a": "old", "b": "old", "c": "old", "other": "old"}
	for _, tc := range []struct {
		query string
		want  fields
	}{
		{"unpack_json", fields{"a": "", "b": "old", "c": "xx", "obj.name": "Joe", "obj.id": "48241374875638667", "tags": `[1,"test",true]`, "ready": "false"}},
		{"unpack_json fields(a,b,c,other)", fields{"a": "", "b": "", "c": "xx", "other": "", "obj.name": ""}},
		{"unpack_json fields(a,b,c,other) keep_original_fields", fields{"a": "old", "b": "old", "c": "old", "other": "old"}},
		{"unpack_json fields (a,b,c,other) skip_empty_results", fields{"a": "old", "b": "old", "c": "xx", "other": "old"}},
		{"unpack_json fields (obj) preserve_keys (obj) result_prefix 'in.'", fields{"in.obj": `{"name":"Joe","id":48241374875638667}`, "in.obj.id": ""}},
		{"unpack_json if (c:old) fields (obj.*) result_prefix p.", fields{"p.obj.id": "48241374875638667", "p.obj.name": "Joe", "p.tags": ""}},
		{"unpack_json if (c:new)", fields{"a": "old", "c": "old", "ready": ""}},
	} {
		got := transformOne(t, tc.query, f)
		for k, v := range tc.want {
			if got[k] != v {
				t.Errorf("%s[%q] = %q want %q", tc.query, k, got[k], v)
			}
		}
	}
	for _, bad := range []string{"oops", "{", "`null`", "[]", "{\"x\":1} trailing"} {
		f := fields{"_msg": bad, "x": "old"}
		if got := transformOne(t, "unpack_json", f); got["x"] != "old" {
			t.Error(got)
		}
		if got := transformOne(t, "unpack_json fields (x)", f); got["x"] != "" {
			t.Error(got)
		}
	}
}

func TestUnpackText(t *testing.T) {
	f := fields{"line": `note a=42 v="hello world" text='first\nsecond' missing= shared=one shared=two`, "missing": "old"}
	got := transformOne(t, "unpack_logfmt from line", f)
	if got["a"] != "42" || got["v"] != "hello world" || got["text"] != "first\nsecond" || got["shared"] != "two" || got["missing"] != "" {
		t.Fatal(got)
	}
	got = transformOne(t, "unpack_logfmt line fields (a,v) result_prefix data.", f)
	if got["data.a"] != "42" || got["data.v"] != "hello world" || got["data.shared"] != "" {
		t.Fatal(got)
	}
	got = transformOne(t, "unpack_syslog from raw offset 5h30m result_prefix 'sys.'", fields{"raw": "<34>Dec 31 23:59:58 edge audit[42]: accepted"})
	for k, v := range (fields{"sys.level": "critical", "sys.hostname": "edge", "sys.proc_id": "42", "sys.message": "accepted", "sys.timestamp": "2025-12-31T18:29:58Z"}) {
		if got[k] != v {
			t.Errorf("%s = %q want %q", k, got[k], v)
		}
	}
	got = transformOne(t, "unpack_syslog", fields{"_msg": `<165>1 2026-12-20T13:05:09Z box app 413 event [event@1 name="a b"] CEF:0|vendor|product|1.0|61|Connection|5|src=192.0.2.3`})
	if got["event@1.name"] != "a b" || got["cef.device_vendor"] != "vendor" || got["cef.extension.src"] != "192.0.2.3" {
		t.Fatal(got)
	}
}

func TestExtract(t *testing.T) {
	f := fields{"_msg": `prefix ip=192.0.2.1 UA="example \"quoted\" client" id=32`, "ip": "old"}
	for _, tc := range []struct {
		query string
		want  fields
	}{
		{"extract 'ip=<ip> UA=<ua> id=<id>'", fields{"ip": "192.0.2.1", "ua": `example "quoted" client`, "id": "32"}},
		{"extract 'ip=<ip> UA=<ua> absent=<id>'", fields{"ip": "192.0.2.1", "ua": `example "quoted" client`, "id": ""}},
		{"extract 'ip=<ip> absent=<id>'", fields{"ip": "", "id": ""}},
		{"extract 'UA=<plain:ua> id=<id>'", fields{"ua": `"example \"quoted\" client"`, "id": "32"}},
		{"extract 'ip=<ip> ' keep_original_fields", fields{"ip": "old"}},
		{"extract 'absent=<ip>' skip_empty_results", fields{"ip": "old"}},
		{"extract_regexp 'ip=(?P<ip>([0-9]+[.]){3}[0-9]+)'", fields{"ip": "192.0.2.1"}},
		{"extract_regexp if (ip:new) 'id=(?P<ip>[0-9]+)'", fields{"ip": "old"}},
		{"extract_regexp 'nope(?P<ip>.+)'", fields{"ip": ""}},
	} {
		got := transformOne(t, tc.query, f)
		for k, v := range tc.want {
			if got[k] != v {
				t.Errorf("%s[%q] = %q want %q", tc.query, k, got[k], v)
			}
		}
	}
	got := transformOne(t, "extract '<a> &lt; <_> - <> - <*> = <b>' from line", fields{"line": "left < middle - skip - skip = right"})
	if got["a"] != "left" || got["b"] != "right" || len(got) != 3 {
		t.Fatal(got)
	}
}

func TestInvalid(t *testing.T) {
	for _, s := range []string{"", "unrelated x", "fields", "fields a,", "fields a b", "fields (a,b)", "drop_empty_fields x", "copy x as", "rename x a,", "time_add 5z", "coalesce x,y", "unpack_json fields(*) from x", "unpack_logfmt keep_original_fields skip_empty_results", "unpack_json if (badfilter)", "extract '<abc'", "extract '<_>'", "extract '<a><b>'", "extract_regexp 'hello'", "extract_regexp '(?P<x>['", "unpack_syslog offset 4d"} {
		if _, err := Compile(s, testEnv()); err == nil {
			t.Errorf("accepted %q", s)
		}
	}
	if Recognizes("fields:foo") {
		t.Error("field-scoped predicate recognized as pipe")
	}
	if _, err := Compile("extract if (*) '<a>'", ql.Env{}); err == nil {
		t.Error("missing compiler")
	}
}

func TestCancellationAndBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	st, err := Compile("fields x", ql.Env{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := st.Apply([]ql.Row{{}}); !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
	st, err = Compile("cp * as more.*", ql.Env{MaxBytes: 50})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Apply([]ql.Row{{Fields: fields{"x": strings.Repeat("x", 30)}}}); !errors.Is(err, errBudget) {
		t.Error(err)
	}
}

func TestProjectionOrderIsInputToFormatting(t *testing.T) {
	env := testEnv()
	env.Columns = []string{"x", "n", "_msg"}
	for query, want := range map[string]string{
		"pack_json as out":               "{\"x\":\"100\",\"n\":\"1.25\",\"_msg\":\"ok\"}",
		"pack_logfmt fields(n,x) as out": "x=100 n=1.25",
		"coalesce(*) as out":             "100",
	} {
		stage, err := Compile(query, env)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := stage.Apply([]ql.Row{{Fields: fields{"_msg": "ok", "n": "1.25", "x": "100"}}})
		if err != nil {
			t.Fatal(err)
		}
		if got := rows[0].Fields["out"]; got != want {
			t.Errorf("%s: %q want %q", query, got, want)
		}
	}
}

func TestBoundedExpansion(t *testing.T) {
	for _, tc := range []struct{ stage, text string }{
		{"format '<hexencode:_msg>'", strings.Repeat("x", 80)},
		{"format '<base64encode:_msg>'", strings.Repeat("x", 110)},
		{"format '<q:_msg>'", strings.Repeat("x", 129)},
		{"format '" + strings.Repeat("x", 129) + "'", "x"},
		{"replace_regexp ('x','" + strings.Repeat("$missing", 256) + "')", strings.Repeat("x", 32769)},
		{"replace_regexp ('x','')", strings.Repeat("x", maxElements+1)},
		{"unpack_json", strings.Repeat("{\"a\":", 65) + "0" + strings.Repeat("}", 65)},
	} {
		st, err := Compile(tc.stage, ql.Env{MaxBytes: 128})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = st.Apply([]ql.Row{{Fields: fields{"_msg": tc.text}}}); !errors.Is(err, errBudget) {
			t.Errorf("expected size failure, got %v", err)
		}
	}
}

func TestDecimalInputs(t *testing.T) {
	got := transformOne(t, "eval v - 0.1 as diff, round(p,0.1) as rounded", fields{"v": "0.3", "p": "0.35"})
	if got["diff"] != "0.20000000000000004" || got["rounded"] != "0.4" {
		t.Error(got)
	}
}
