package predicate

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func mustCompile(t testing.TB, query string, env ql.Env) ql.Filter {
	t.Helper()
	f, err := Compile(query, env)
	if err != nil {
		t.Fatalf("compile %q: %v", query, err)
	}
	return f
}

func TestProjectionAndHints(t *testing.T) {
	q := `_time:2026Z _time:[2026-05Z,2026-07Z) level:=warn 経費 src:eq_field(dst) (service:foo or service:bar) -ignored:yes`
	f := mustCompile(t, q, ql.Env{})
	if got, want := f.Fields, []string{"_msg", "_time", "dst", "ignored", "level", "service", "src"}; !slices.Equal(got, want) {
		t.Fatal(got, want)
	}
	if got, want := f.Hints, []store.Hint{{Field: "level", Value: "warn"}, {Field: "_msg", Value: "経費", Word: true}}; !reflect.DeepEqual(got, want) {
		t.Fatal(got, want)
	}
	if f.Start != time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC).UnixNano() || f.End != time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC).UnixNano() {
		t.Fatalf("bad intersection [%d,%d)", f.Start, f.End)
	}
	for _, s := range []string{`foo OR bar`, `!foo`, `!_time:1h`, `_time:2026Z or _time:2024Z`, `i(ERROR)`, `~"error"`, `*error*`, `err*`, `=err*`, `foo:""`, `foo:"" *`, `{app="api"}`, `*:error`, `a*:error`} {
		f := mustCompile(t, s, ql.Env{})
		if len(f.Hints) != 0 || f.Start != 0 || f.End != 0 {
			t.Errorf("unsafe hints for %q: %+v", s, f)
		}
	}
	if mustCompile(t, "*", ql.Env{}).Fields == nil {
		t.Fatal("* should require no columns")
	}
	if mustCompile(t, "error or pod.*:ready", ql.Env{}).Fields != nil {
		t.Fatal("wildcard requires every column")
	}
}

func TestScopesAndEscapes(t *testing.T) {
	row := ql.Row{Fields: map[string]string{
		"_msg": "λ # or\nfoo(!) | bar", "service:name": "order:worker", "json.α": "foo", "json.β": "bar",
		"trace-id": "12ab", "nested:part:inner": "54", "and": "a'b", "or": "a\"b", "not": "yes", "path": "/var/log/api.log", "slash": `foo\bar`,
	}}
	for _, query := range []string{
		"\"λ # or\\nfoo(!) | bar\" # inline\n ;",
		`"service:name":="order:worker"`,
		`json.*:(foo and bar)`, `json.*:foo json.*:bar`,
		`("nested:part:"*:>=53 or path:missing) trace-id:=12ab`,
		`"and":'a\'b' "or":"a\"b" "not":yes`,
		"slash:`foo\\bar`", `path:~"^/var/.+\\.log$"`,
		`NOT (!foo or (x:yes and !bar))`, `(foo OR absent) AND -unknown:*`,
		`missing:in(*) missing:contains_any(*) missing:contains_all(*)`, `missing:eq_field(missing2)`,
		`*:eq_field(trace-id)`, `trace-id:in(12ab, "a|b")`,
	} {
		f := mustCompile(t, query, ql.Env{})
		if !f.Match(row) {
			t.Errorf("expected match for %q", query)
		}
	}
}

func TestStreamIdentityAndConcurrency(t *testing.T) {
	labels := logdata.Stream(map[string]string{"app": "invoice", "env": "prod", "x,y": "a\"b"}, []string{"app", "env", "x,y"})
	id := logdata.StreamID(logdata.Tenant{Account: 23, Project: 7}, labels)
	row := ql.Row{Fields: map[string]string{"app": "user-supplied", "_stream": labels, "_stream_id": id}}
	for _, query := range []string{
		`{app="invoice",env=~"pro.*","x,y"="a\"b"} app:=user-supplied`,
		`_stream:{app in(invoice,checkout),env not_in(test,dev)}`,
		`{app!~"voice"}`, `!{app="user-supplied"}`, `{missing=""}`,
		"_stream_id:" + id, "_stream_id:\"" + strings.ToUpper(id) + "\"",
		"_stream_id:in(" + strings.Repeat("0", 48) + "," + id + ")",
	} {
		f := mustCompile(t, query, ql.Env{})
		if !f.Match(row) {
			t.Errorf("expected match for %q", query)
		}
		assertPruning(t, f, row)
	}
	f := mustCompile(t, `{app=invoice,env=~"prod|dev"}`, ql.Env{})
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 300 {
				app := "other"
				if (i+g)%3 == 0 {
					app = "invoice"
				}
				s := fmt.Sprintf(`{app="%s",env="prod",pod="node-%d"}`, app, i)
				if match := f.Match(ql.Row{Fields: map[string]string{"_stream": s}}); match != (app == "invoice") {
					t.Errorf("bad cache result for %q", s)
					return
				}
			}
		})
	}
	wg.Wait()
	if f.Match(ql.Row{Fields: map[string]string{"_stream": "not a label set"}}) {
		t.Fatal("invalid identity matched")
	}
}

func TestSubquery(t *testing.T) {
	inputs := []struct{ fn, stage, field, subject string }{
		{"in", "fields user_id", "user_id", "alice"},
		{"contains_any", "uniq by (user_id) limit 20", "user_id", "hello alice and bob"},
		{"contains_all", "uniq(user_id)", "user_id", "hello alice and bob"},
		{"contains_all", "keep user_id", "user_id", "bob then alice"},
		{"in", `fields "user id"`, "user id", "bob"},
	}
	for _, in := range inputs {
		body := `_time:1d (path:admin OR path:"x | y") | ` + in.stage
		query := "actor:" + in.fn + "(" + body + ")"
		var calls int
		env := ql.Env{Query: func(q string) (ql.Result, error) {
			calls++
			if q != body {
				t.Fatalf("outer query modified subquery %q", q)
			}
			return ql.Result{Columns: []string{in.field}, Rows: []ql.Row{
				{Fields: map[string]string{in.field: "alice"}},
				{Fields: map[string]string{in.field: "alice"}},
				{Fields: map[string]string{in.field: "bob"}},
			}}, nil
		}}
		f := mustCompile(t, query, env)
		for _, v := range []string{in.subject, in.subject, "charlie"} {
			got := f.Match(ql.Row{Fields: map[string]string{"actor": v}})
			if got != (v == in.subject) {
				t.Errorf("%q with %q got %v", query, v, got)
			}
		}
		if calls != 1 {
			t.Errorf("subquery ran %d times", calls)
		}
	}
	id := strings.Repeat("a", 48)
	env := ql.Env{Query: func(string) (ql.Result, error) {
		return ql.Result{Rows: []ql.Row{{Fields: map[string]string{"_stream_id": id}}}}, nil
	}}
	f := mustCompile(t, "_stream_id:in({app=api} | fields _stream_id)", env)
	if !f.Match(ql.Row{Fields: map[string]string{"_stream_id": id}}) {
		t.Fatal("stream ID not selected")
	}
}

func TestSubquerySafety(t *testing.T) {
	calls := 0
	env := ql.Env{Query: func(string) (ql.Result, error) {
		calls++
		return ql.Result{Columns: []string{"x"}, Rows: []ql.Row{{Fields: map[string]string{"x": "*"}}}}, nil
	}}
	for _, q := range []string{
		`in(* | fields *)`, `contains_any(* | fields x,y)`, `contains_all(* | uniq by (x,y))`,
		`in(* | uniq by (x) with hits)`, `in(* | stats count())`, `in(* | fields x | limit 1)`,
		`json_array_contains_any(* | fields x)`, `seq(* | fields x)`,
	} {
		if _, err := Compile(q, env); err == nil {
			t.Errorf("accepted %q", q)
		}
	}
	if calls != 0 {
		t.Fatalf("executed %d invalid subqueries", calls)
	}
	f := mustCompile(t, `in(* | fields x)`, env)
	if f.Match(ql.Row{Fields: map[string]string{"_msg": "data"}}) || !f.Match(ql.Row{Fields: map[string]string{"_msg": "*"}}) {
		t.Fatal("subquery value treated as syntax")
	}
	env.MaxBytes = 1
	if _, err := Compile(`in(* | fields x)`, env); err == nil {
		t.Fatal("subquery exceeded memory budget")
	}
	env.Query = func(string) (ql.Result, error) { return ql.Result{Columns: []string{"x", "y"}}, nil }
	if _, err := Compile(`in(* | fields x)`, env); err == nil {
		t.Fatal("invalid result shape")
	}
	env.Query = func(string) (ql.Result, error) { return ql.Result{}, context.Canceled }
	if _, err := Compile(`in(* | fields x)`, env); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for _, name := range []string{"in", "contains_any", "contains_all"} {
		empty := ql.Env{Query: func(string) (ql.Result, error) { return ql.Result{}, nil }}
		f := mustCompile(t, name+"(* | fields x)", empty)
		if f.Match(ql.Row{}) != (name == "contains_all") {
			t.Fatalf("%s empty subquery semantics", name)
		}
	}
}

func TestInvalidAndBounded(t *testing.T) {
	for _, q := range []string{
		"", "  # empty", "\xff", "(", ")", "()", "foo and", "foo or", "not", "a:", `a:"bad`, "a:b,c", "a:==5",
		"foo|stats count()", "foo(a)", "unknown[a,b]", "i()", "i(*foo*)", "i(value,more)", "exact()", "a:~\"[\"",
		"a:~\"(a)\\\\1\"", "in(a,,b)", "in(,a)", "in(* | fields x)", "eq_string(a)", "contains_string()", "seq(*)",
		"range(1)", "range[zero,one]", "range[1,2,3]", "len_range(-1,2)", "len_range(1.2,3)", "string_range[a,b]",
		"ipv4_range(10.0.0.1/33)", "ipv4_range(::)", "ipv6_range(invalid)", "lt_field()", "eq_field(a,b)",
		"_time:0", "_time:*", "_time:~1h", "_time:2026-02-30Z", "_time:2026-06-01T25Z", "_time:1234567890",
		"_time:[now-1d]", "_time:[yesterday,now]", "_time:day_range[8:00,12:00]", "_time:day_range[10:70,18:00]",
		"_time:week_range[Sat,Funday]", "_time:offset", "_time:5m offset forever", "_time:2033-01-30T12:30:00.0000000000Z",
		"_stream:*", "_stream:foo", "_stream_id:abc", "_stream_id:in(123)", "_stream_id:" + strings.Repeat("g", 48),
		"{app}", "{app=}", "{app~x}", "{app=api or}", "{app=api app=web}", "{app=~\"[\"}", "{app in x}", "{app=api*}",
		strings.Repeat("(", maxNesting+1) + "x" + strings.Repeat(")", maxNesting+1), strings.Repeat("a ", maxTerms+1),
		strings.Repeat("x", maxQueryBytes+1), "~\"" + strings.Repeat("x", maxRegexpBytes+1) + "\"",
		"in(" + strings.Repeat("x,", maxListItems+1) + ")", "contains_any(" + strings.Repeat("foo-bar,", 1025) + ")",
	} {
		if _, err := Compile(q, ql.Env{}); err == nil {
			t.Errorf("accepted %.120q", q)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	f := mustCompile(t, "!missing:yes", ql.Env{Context: ctx})
	cancel()
	if f.Match(ql.Row{}) {
		t.Fatal("matched after cancellation")
	}
	if _, err := Compile("*", ql.Env{Context: ctx}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func FuzzCompile(f *testing.F) {
	for _, q := range []string{"*", "error or (_time:1h !app:foo)", `"foo:bar:"*:nginx`, `_stream:{app=~"a|b"}`,
		"_time:[now-1d,now)", "_time:week_range[Mon,Fri] offset 3h", "x:in(* | fields x)", "x:range(10,100]",
		`pattern_match("user=<N> <W>")`, `json_array_contains_any("1")`, "contains_common_case(État)", "~\"[a-z]+\"",
		"seq(a, b)", "!((", "foo:", "foo:~", "_stream_id:in(*)", "x:ipv6_range(\"::/0\")",
	} {
		f.Add(q, "one two 42")
	}
	f.Fuzz(func(t *testing.T, query, v string) {
		if len(query)+len(v) > 8192 {
			return
		}
		env := ql.Env{Now: time.Unix(1780315200, 0).UTC(), MaxBytes: 1 << 20, Query: func(string) (ql.Result, error) {
			return ql.Result{Columns: []string{"x"}, Rows: []ql.Row{{Fields: map[string]string{"x": v}}}}, nil
		}}
		filter, err := Compile(query, env)
		if err != nil {
			return
		}
		row := ql.Row{Time: env.Now.UnixNano(), Fields: map[string]string{"_msg": v, "x": v, "_stream": "{app=" + strconv.Quote(v) + "}", "_time": logdata.FormatTime(env.Now.UnixNano())}}
		if filter.Match(row) {
			assertPruning(t, filter, row)
		}
	})
}

func TestNecessaryPhraseHintsAndLiteralCandidates(t *testing.T) {
	for _, tc := range []struct {
		q, literal string
		words      []string
	}{
		{`"bad request"`, "bad request", []string{"bad", "request"}},
		{`app:api-v2`, "api-v2", []string{"api", "v2"}},
		{`"楼宇 λ.запись"`, "楼宇 λ.запись", []string{"楼宇", "λ", "запись"}},
		{`*error*`, "error", nil},
		{`err*`, "err", nil},
		{`i(ERROR)`, "", nil},
		{`~"hello.+world"`, "hello", nil},
		{`"a a a b c d e f"`, "a a a b c d e f", []string{"a", "b", "c", "d"}},
	} {
		f := mustCompile(t, tc.q, ql.Env{})
		if len(f.ScanTests) != 1 || f.ScanTests[0].Literal != tc.literal {
			t.Fatalf("%s: %#v", tc.q, f.ScanTests)
		}
		var words []string
		for _, h := range f.Hints {
			if !h.Word {
				t.Fatal(h)
			}
			words = append(words, h.Value)
		}
		if !slices.Equal(words, tc.words) {
			t.Fatal(tc.q, words)
		}
	}
}

func TestTextVectorMatchesRowEvaluation(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tenant := logdata.Tenant{Account: 19}
	ts := time.Now().Add(-time.Minute).UnixNano()
	utterances := []string{"deadline exceeded", "deadline exceededAfter", "predeadline exceeded", "deadline", " exceeded", "λ requête", "error", "樓宇 λ.запись", "api-v2", "SLOW", "\x00🚀x"}
	rows := make([]logdata.Row, 5300)
	for i := range rows {
		at := ts + int64(i)
		f := map[string]string{"_time": logdata.FormatTime(at), "_stream": "{}", "_stream_id": logdata.StreamID(tenant, "{}"), "_msg": fmt.Sprintf("operation %x %s", uint64(i)*0x632be59bd9b4e019, utterances[i%len(utterances)]), "level": []string{"info", "error"}[i%2]}
		if i%3 != 0 {
			f["extra"] = f["_msg"]
		}
		rows[i] = logdata.Row{Time: at, Fields: f}
	}
	if err = db.Write(t.Context(), tenant, rows); err != nil {
		t.Fatal(err)
	}
	if err = db.Flush(); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`"deadline exceeded"`, `level:=info "deadline exceeded"`, `"deadline exceeded" level:=info`, `extra:*eadline*`, `"λ requête"`, `i(slow)`, `~"operation [a-f]"`, `"🚀x"`, `"api-v2"`, `"樓宇 λ.запись"`, `"absent term"`, `"deadline"*`, `extra:=""`} {
		f := mustCompile(t, q, ql.Env{})
		if len(f.ScanTests) == 0 {
			t.Fatalf("%s lost column tests", q)
		}
		lo, hi := ts+51, ts+5177
		var got, want []int64
		for _, r := range rows {
			if r.Time >= lo && r.Time < hi && f.Match(r) {
				assertPruning(t, f, r)
				want = append(want, r.Time)
			}
		}
		err = db.ScanBlocks(t.Context(), tenant, store.ScanOptions{Start: lo, End: hi, Hints: f.Hints}, func(b *store.ColumnBlock) error {
			s, err := b.SelectTime(lo, hi)
			if err != nil {
				return err
			}
			s, err = b.Match(s, f.ScanTests)
			if err != nil {
				return err
			}
			ns, err := b.Times()
			if err != nil {
				return err
			}
			for j := range s.Len() {
				got = append(got, ns[s.At(j)])
			}
			return nil
		})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("%s: match counts %d vs %d: %v", q, len(got), len(want), err)
		}
	}
}

func TestIntegerLiteralProof(t *testing.T) {
	for q, want := range map[string]bool{
		"id:=42": true, "id:42": true, "id:exact(42)": true, "id:=01": true, "id:18446744073709551615": true,
		"id:42*": false, "id:=42*": false, "id:*42*": false, "id:i(42)": false, "id:~\"^42\"": false, "id:>42": false,
	} {
		f := mustCompile(t, q, ql.Env{})
		got := len(f.ScanTests) == 1 && f.ScanTests[0].IntegerExact
		if got != want {
			t.Fatalf("query %q integer proof %v want %v", q, got, want)
		}
		if got {
			p := f.ScanTests[0]
			for _, x := range []string{"0", "1", "42", "420", "142", "18446744073709551615"} {
				if p.Accept(x) != (x == p.Literal) {
					t.Fatalf("invalid proof for %q on %q", q, x)
				}
			}
		}
	}
}

func TestDictionaryLiteralProof(t *testing.T) {
	for q, want := range map[string]bool{
		"app:=api": true, "app:exact(api)": true, "app:api": false, "app:=api*": false, "app:i(api)": false, "app:~api": false,
		`{app="api"}`: true, `{app!="api"}`: false, `{app=~"api"}`: false, `{app!~"api"}`: false, `{app=""}`: false,
	} {
		f := mustCompile(t, q, ql.Env{})
		var got bool
		if len(f.ScanTests) == 1 {
			p := f.ScanTests[0]
			if len(p.Labels) == 1 {
				p = p.Labels[0]
			}
			got = p.StringExact
			if got {
				for _, x := range []string{"", "a", "APi", "api", "api-1", "1 api"} {
					if p.Accept(x) != (x == p.Literal) {
						t.Fatalf("%s: invalid exact comparison for %q", q, x)
					}
				}
			}
		}
		if got != want {
			t.Errorf("%s: got %t want %t", q, got, want)
		}
	}
}
