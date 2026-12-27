package transform

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestBindPacking(t *testing.T) {
	// Compile the same expression independently for two visibility policies.
	// Binding affects neither output metadata nor a later row in another plan.
	bind := func(hidden []string) ql.Stage {
		stages := []ql.Stage{
			mustCompile(t, "pack_logfmt fields(user,secret,id,trace) as line"),
			mustCompile(t, "fields line,id"),
		}
		BindPacking(stages, hidden)
		if stages[0].Needs != nil || stages[0].Columns != nil || !slices.Equal(stages[1].Needs, []string{"line", "id"}) {
			t.Fatal("binding changed scan or output columns")
		}
		return stages[0]
	}
	hidden := bind([]string{"sec*"})
	other := bind(nil)
	for _, tc := range []struct {
		stage      ql.Stage
		user, want string
	}{
		{hidden, "", "id=g user= trace="},
		{other, "", "id=g user= secret= trace="},
		{hidden, "A", "id=g user=A trace="},
	} {
		f := fields{"id": "g"}
		if tc.user != "" {
			f["user"] = tc.user
		}
		in := maps.Clone(f)
		rows, err := tc.stage.Apply([]ql.Row{{Fields: f}})
		if err != nil || len(rows) != 1 || rows[0].Fields["line"] != tc.want {
			t.Fatalf("got %v %v, want %q", rows, err, tc.want)
		}
		delete(f, "line")
		if !maps.Equal(f, in) {
			t.Fatal("packing materialized empty source fields")
		}
	}
}

func TestPackingBudget(t *testing.T) {
	env := testEnv()
	env.MaxBytes = 128
	for _, query := range []string{
		"pack_logfmt fields(" + strings.Repeat("missing,", 32) + "id) as doc",
		"pack_json fields(" + strings.Repeat("i*,", 32) + "id) as doc",
		"pack_logfmt fields(" + strings.Repeat("i*,", 32) + "id) as doc",
	} {
		stage, err := Compile(query, env)
		if err != nil {
			t.Fatal(err)
		}
		BindPacking([]ql.Stage{stage, mustCompile(t, "fields doc")}, nil)
		f := fields{"id": "x"}
		if _, err := stage.Apply([]ql.Row{{Fields: f}}); !errors.Is(err, errBudget) {
			t.Errorf("got %v, want expansion error", err)
		}
		if _, ok := f["doc"]; ok {
			t.Fatal("published partial packed field")
		}
	}
}
