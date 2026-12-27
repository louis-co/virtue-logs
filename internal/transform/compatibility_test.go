package transform

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestProjectedTransformColumns(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  []string
	}{
		{"rename x as z, n as x", []string{"a", "z", "x"}},
		{"copy x as n, x as z", []string{"x", "n", "a", "z"}},
		{"rename n as x", []string{"x", "a"}},
		{"copy * as new.*", []string{"x", "n", "a", "new.x", "new.n", "new.a"}},
		{"mv * as old.*, old.* as new.*", []string{"new.x", "new.n", "new.a"}},
		{"mv * as new.*, new.* as *", []string{"x", "n", "a"}},
		{"del n", []string{"x", "a"}},
		{"fields x*,a", []string{"x", "a"}},
		{"extract '<verb> <action>' from x", []string{"x", "n", "a", "verb", "action"}},
		{"format '<n>' as copy", []string{"x", "n", "a", "copy"}},
		{"drop_empty_fields", []string{}},
	} {
		env := testEnv()
		env.Columns = []string{"x", "n", "a"}
		got, err := Compile(tc.query, env)
		if err != nil || got.Columns == nil || !slices.Equal(got.Columns, tc.want) {
			t.Errorf("%s columns %v, want %v, err %v", tc.query, got.Columns, tc.want, err)
		}
		if !slices.Equal(env.Columns, []string{"x", "n", "a"}) {
			t.Errorf("%s mutated input projection", tc.query)
		}
	}
}

func TestPackedSparseColumns(t *testing.T) {
	env := testEnv()
	env.Columns = []string{"x", "n", "a"}
	for query, want := range map[string]string{
		"pack_logfmt as out":               `x= n="a\u0007b" a="O\u0027Reilly \u003cwarn>"`,
		"pack_logfmt fields(a,x,x) as out": `x= x= a="O\u0027Reilly \u003cwarn>"`,
		"pack_json fields(x,n) as out":     `{"n":"a\u0007b"}`,
	} {
		stage, err := Compile(query, env)
		if err != nil {
			t.Fatal(err)
		}
		in := fields{"a": "O'Reilly <warn>", "n": "a\ab"}
		rows, err := stage.Apply([]ql.Row{{Fields: maps.Clone(in)}})
		if err != nil || len(rows) != 1 {
			t.Fatal(rows, err)
		}
		got := rows[0].Fields
		if got["out"] != want {
			t.Errorf("%s got %q, want %q", query, got["out"], want)
		}
		delete(got, "out")
		if !maps.Equal(got, in) {
			t.Fatalf("packing changed row: %v", got)
		}
	}
}

func TestProjectionExpansionBounds(t *testing.T) {
	env := testEnv()
	env.Columns = []string{"foo", "bar"}
	for _, query := range []string{
		"copy * as " + strings.Repeat("p", 4094) + "*",
		"copy * as a.*, * as b.*, * as c.*, * as d.*, * as e.*, * as f.*, * as g.*, * as h.*, * as i.*, * as j.*, * as k.*, * as l.*",
	} {
		if _, err := Compile(query, env); !errors.Is(err, errBudget) {
			t.Errorf("expansion error: %v", err)
		}
	}
	env.MaxBytes = 64
	for _, tc := range []struct{ query, value string }{
		{"pack_logfmt as out", strings.Repeat("\a", 16)},
		{"format '<urlencode:foo>' as out", strings.Repeat("~", 24)},
	} {
		stage, err := Compile(tc.query, env)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stage.Apply([]ql.Row{{Fields: fields{"foo": tc.value}}}); !errors.Is(err, errBudget) {
			t.Errorf("%s: %v", tc.query, err)
		}
	}
}
