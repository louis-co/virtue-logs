package query_test

import (
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestComputedEqualityOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	ref, got := server{"VictoriaLogs", base, client}, local(t)
	ref.seed(t)
	got.seed(t)
	check := func(p probe) {
		t.Run(p.endpoint+"/"+p.name, func(t *testing.T) {
			want := p.observe(t, ref)
			if actual := p.observe(t, got); actual != want {
				t.Errorf("%s\nVictoriaLogs: %s\nOpen VLogs: %s", p.query, want, actual)
			}
		})
	}
	const counts = "* | stats by (app) count() n, count() if (level:=error) errors | "
	const ratio = counts + "math errors/n ratio | "
	for _, endpoint := range []string{"stats_query", "stats_query_range"} {
		fields, params := " | fields app,ratio", options("time", end)
		if endpoint == "stats_query_range" {
			fields, params = " | fields _time,app,ratio", options("step", "10s")
		}
		for _, tc := range []struct{ name, filter string }{
			{"one", "=1.0"}, {"zero", "=0.0"}, {"unequal", "!=1.0"}, {"membership", "in(0.0,1.0)"},
		} {
			check(probe{endpoint: endpoint, name: tc.name, params: params, query: ratio + "filter ratio:" + tc.filter + fields})
		}
		check(probe{endpoint: endpoint, name: "integer-control", params: params, query: "* | stats by (app) count() n | filter n:=1.0"})
	}
	for _, tc := range []struct{ name, query string }{
		{"raw-control", "* | filter ms:=1.0 | fields id"},
		{"format-control", `* | format "1" as x | filter x:in(1.0,2.0) | fields id`},
		{"negative", "* | eval -ms x | filter x:=-1.00 | fields id,x"},
		{"negative-membership", "* | math -ms x | filter x:in(-1.0,-2.00) | fields id,x"},
		{"fraction", "* | math ms/2 x | where x:exact(0.50) | fields id,x"},
		{"quoted", `* | math ms "x y" | filter "x y":="1.0" | fields id`},
		{"wildcard", "* | math ms val | filter v*:=1.0 | fields id"},
		{"non-decimals", "* | math ms x | filter x:in(01,+1,1e0,1ns,NaN) | fields id"},
		{"phrase-control", "* | math ms x | filter x:1.0 | fields id"},
		{"rename-copy", "* | math ms x | copy x as y | rename y as z | fields id,z | filter z:=1.0"},
		{"multiple", "* | math ms x, x+1 y | filter x:=1.0 y:=2.0 | fields id"},
		{"original-name", "* | math ms+0 ms | filter ms:=1.0 | fields id"},
		{"overwrite-string", `* | math ms x | format "<x>" as x | filter x:=1.0 | fields id`},
		{"overwrite-copy", "* | math ms x | copy ms as x | filter x:=1.0 | fields id"},
		{"reuse-name", "* | math ms x | delete x | rename ms as x | filter x:=1.0 | fields id"},
		{"earlier-filter", `* | math ms x | filter x:=1.0 | format "text" as x | fields id,x`},
		{"sort", "* | math ms x | sort by (id) | filter x:=1.0 | fields id"},
		{"regroup", ratio + "stats by (app) max(ratio) ratio | filter ratio:=1.0"},
		{"before-stats", "* | math ms x | stats count() if (x:=1.0) n"},
		{"signed-zero", "* | math -1*0 x | filter x:=0.0 | fields id"},
		{"signed-zero-membership", "* | math -1*0 x | filter x:in(0.0) | fields id"},
	} {
		check(probe{endpoint: "query", name: tc.name, query: tc.query})
	}
}
