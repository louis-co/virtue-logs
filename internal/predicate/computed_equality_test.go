package predicate

import (
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestComputedEquality(t *testing.T) {
	env := ql.Env{FloatColumns: map[string]bool{"val": true}}
	for _, tc := range []struct {
		filter, computed, plain string
		want                    bool
	}{
		{"val:=1.0", "1", "", true},
		{"val:!=1.00", "1", "", false},
		{"val:exact(-2.50)", "-2.5", "", true},
		{"val:in(-2.50,0.0)", "-2.5", "", true},
		{"val:in(1.0)", "1", "", true},
		{"val:=0.0", "-0", "", true},
		{"val:=-0", "0", "", true},
		{"val:in(-0.0)", "0", "", false},
		{"val:in(-0.0,1)", "-0", "", true},
		{"val:=0.3", "0.30000000000000004", "", true},
		{"val:=0.30", "0.30000000000000004", "", false},
		{"val:=1.0000000000000002", "1", "", false},
		{"val:=1_000.0", "1000", "", true},
		{"val:=9007199254740992", "9007199254740992", "", false},
		{"val:=9007199254740992.0", "9007199254740992", "", true},
		{"val:in(01,1e0,1ns,+1,1.,0x1)", "1", "", false},
		{"val:=NaN", "NaN", "", false},
		{"val:in(1,+Inf)", "+Inf", "", false},
		{"v*:=1.0", "2", "1", false},
		{"v*:=1.0", "2", "1.0", true},
		{"v*:in(1.0,3.0)", "1", "2", true},
		{"val:1.0", "1", "", false},
		{"val:=1.0*", "1", "", false},
		{"val:=1*", "10", "", true},
		{"ver:=1.0", "1", "1", false},
		{"ver:in(1.0,2.0)", "1", "1", false},
		{"ver:=1.0", "1", "1.0", true},
	} {
		f := mustCompile(t, tc.filter, env)
		row := ql.Row{Fields: map[string]string{"val": tc.computed, "ver": tc.plain}}
		if got := f.Match(row); got != tc.want {
			t.Errorf("%s on %v matched %v, want %v", tc.filter, row.Fields, got, tc.want)
		}
	}
	f := mustCompile(t, "val:=1.0", env)
	if f.ScanTests != nil || len(f.Hints) != 0 {
		t.Fatal("computed predicate must not prune storage")
	}
}
