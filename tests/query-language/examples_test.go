package language_test

import (
	"strings"
	"testing"
)

// Pin useful examples even when no reference binary is installed. Every
// expected row uses sorted JSON keys, matching the canonical encoder.
func exampleChecks(t *testing.T, sources ...backend) {
	for _, tc := range []struct{ name, query, want string }{
		{"count", "* | stats by (app) count() n | sort by (n desc,app)", `
{"app":"cart","n":"9"}
{"app":"queue","n":"2"}
{"app":"worker","n":"1"}`},
		{"partition", "* | sort by (ms desc,id) partition by (app) limit 2 rank as pos | sort by (app,pos) | fields app,id,pos", `
{"app":"cart","id":"h","pos":"1"}
{"app":"cart","id":"e","pos":"2"}
{"app":"queue","id":"d","pos":"1"}
{"app":"queue","id":"i","pos":"2"}
{"app":"worker","id":"k","pos":"1"}`},
		{"top", "* | top 2 by (app) hits as logs rank as pos", `
{"app":"cart","logs":"9","pos":"1"}
{"app":"queue","logs":"2","pos":"2"}`},
		{"groups", "* | uniq by (app,zone) with hits | sort by (app,zone)", `
{"app":"cart","hits":"8","zone":"eu"}
{"app":"cart","hits":"1","zone":"us"}
{"app":"queue","hits":"2","zone":"eu"}
{"app":"worker","hits":"1","zone":"us"}`},
		{"join", "* | stats by (app) count() logs | join by (app) (level:=error | stats by (app) count() errors) | sort by (app)", `
{"app":"cart","errors":"2","logs":"9"}
{"app":"queue","logs":"2"}
{"app":"worker","errors":"1","logs":"1"}`},
		{"enrich", "* | join by (app) rows({app:cart,team:checkout},{app:queue,team:ops}) inner prefix owner. | fields app,owner.team | uniq by (app,owner.team) with hits | sort by (app)", `
{"app":"cart","hits":"9","owner.team":"checkout"}
{"app":"queue","hits":"2","owner.team":"ops"}`},
		{"scoped-membership", "options(global_filter=(app:=cart)) trace:in(level:=error | fields trace) | sort by (id) | fields id", `
{"id":"b"}
{"id":"c"}
{"id":"e"}
{"id":"f"}
{"id":"h"}`},
		{"context", "id:=c | stream_context before 1 after 1 | fields id,_msg", `
{"_msg":"begin attempt","id":"b"}
{"_msg":"error timeout — Ünicode","id":"c"}
{"_msg":"recover","id":"e"}`},
		{"union", "level:=error | fields id | union (id:=c | fields id) | sort by(id)", `
{"id":"c"}
{"id":"c"}
{"id":"h"}
{"id":"k"}`},
		{"sequence", "* | generate_sequence 5 | sort by (_msg desc) | offset 1 | limit 2", `
{"_msg":"3"}
{"_msg":"2"}`},
		{"shift", "options(global_filter=(app:=cart),time_offset=10s) level:=error | fields id,_time | sort by (id)", `
{"_time":"2026-06-01T12:00:10.000000001Z","id":"c"}
{"_time":"2026-06-01T12:00:30Z","id":"h"}`},
		{"quoted-field", `* | stats by (zone) count() as "matching events" | "matching events":>5`, `{"matching events":"10","zone":"eu"}`},
	} {
		t.Run("examples/"+tc.name, func(t *testing.T) {
			i := item{query: tc.query, endpoint: "query", ordered: true}
			for _, s := range sources {
				if got := i.result(t, s); got != strings.TrimSpace(tc.want) {
					t.Errorf("%s %s\nwant %s\ngot %s", s.name, tc.query, tc.want, got)
				}
			}
		})
	}
}
