package transform

import (
	"maps"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestFloatColumnLifetime(t *testing.T) {
	env := ql.Env{Columns: []string{"ms", "id"}}
	for _, tc := range []struct {
		pipe string
		want []string
	}{
		{"math ms x, ms+1 y", []string{"x", "y"}},
		{"copy x as z, ms as x", []string{"z", "y"}},
		{"rename y as x", []string{"z", "x"}},
		{"copy * as saved.*", []string{"z", "x", "saved.z", "saved.x"}},
		{"fields saved.*,ms", []string{"saved.z", "saved.x"}},
		{"delete saved.z", []string{"saved.x"}},
		{"rename ms as saved.z", []string{"saved.x"}},
		{"eval saved.z saved.z", []string{"saved.x", "saved.z"}},
		{`format "<saved.x>" as saved.x`, []string{"saved.z"}},
		{"len(saved.z) as saved.z", nil},
		{"math 1 x", []string{"x"}},
		{"unpack_json from payload", nil},
	} {
		before := maps.Clone(env.FloatColumns)
		stage, err := Compile(tc.pipe, env)
		if err != nil {
			t.Fatalf("%s: %v", tc.pipe, err)
		}
		if !maps.Equal(before, env.FloatColumns) {
			t.Fatalf("%s changed an earlier predicate's column types", tc.pipe)
		}
		want := make(map[string]bool)
		for _, name := range tc.want {
			want[name] = true
		}
		if !maps.Equal(stage.FloatColumns, want) {
			t.Fatalf("%s: got %v, want %v", tc.pipe, stage.FloatColumns, want)
		}
		env.FloatColumns = stage.FloatColumns
		if stage.Columns != nil {
			env.Columns = stage.Columns
		}
	}
}
