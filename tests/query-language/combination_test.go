package language_test

import (
	"fmt"
	"net/url"
	"strings"
)

func combinationCases(s *suite) {
	for i, subject := range []string{"id:=b", "id:=c", "id:=h", "id:=l", "id:=m", "id:in(c,h)", "id:in(c,l)", "id:in(e,g,j)", "level:=error", "id:=absent"} {
		for j, args := range []string{
			"before 1", "after 1", "before 1 after 1", "after 2 before 3", "after 0 before 0",
			"before 2 after 2 time_window 0s", "before 2 after 2 time_window 1ns", "before 2 after 2 time_window 9s",
			"before 2 after 2 time_window 10s", "before 1.5 time_window 1m", `after 0x2 time_window "1m"`,
		} {
			q := subject + " | stream_context " + args + " | fields id,_time,_msg,_stream"
			x := s.add("context", fmt.Sprintf("%02d-%02d", i, j), q, subject != "level:=error")
			x.localOnly = j >= 9
		}
	}
	for i, q := range []string{
		"* | filter id:=e | stream_context before 1 after 1",
		"* | where id:=e | stream_context before 1 after 1",
		"* | id:=c | stream_context before 1 after 1",
		"app:=cart | where zone:=eu | filter id:=g | stream_context before 1 after 1",
		"id:=b | stream_context before 2 after 2 time_window 0s",
		"id:=b | stream_context before 2 after 2 time_window 1ns",
		"id:=l | stream_context after 2 time_window 9000000001ns",
		"id:=l | stream_context after 2 time_window 9999999999ns",
		"id:=h | stream_context before 1 before 2",
		"id:=h | stream_context after 1 after 2",
		"id:=c | stream_context before 2 after 2 | filter level:=info",
		"id:=c | stream_context before 2 after 2 | sort by (id)",
	} {
		x := s.add("context-boundaries", key("window", i), q+" | fields id,_time,_msg", true)
		x.localOnly = i == 8 || i == 9
	}
	for i, field := range []string{"app", "zone"} {
		x := s.add("context-boundaries", key("redacted-label", i), "id:=e | stream_context before 1 after 1 | fields id", true)
		x.params = url.Values{"hidden_fields_filters": {field}}
	}
	inputs := []string{
		"(level:=error | fields app,id,level,trace)",
		"(level:=error | stats by (app) count() n)",
		"(id:=absent | fields app,id)",
		`rows({app:cart,n:1},{app:cart,n:2},{app:worker,n:3})`,
		`rows ({app:cart n:1} {app:queue n:2})`,
		`rows({app:"cart",level:other,n:1},)`,
		`rows({app:cart,app:queue,n:2},{app:worker,n:1,n:2})`,
		`rows({app:cart,ts:2026-06-01T12:00:00Z,ok:true},{app:worker,ok:false})`,
		`rows({app:'cart',n:'a|b, c',ok:true})`,
		`rows()`,
	}
	for i, input := range inputs {
		for j, typ := range []string{"", " inner", " prefix p.", " inner prefix p.", ` prefix "p." inner`} {
			q := "* | join by (app) " + input + typ + " | fields id,app,level,n,ts,ok,p.app,p.id,p.level,p.n,p.ts,p.ok"
			x := s.add("joins", fmt.Sprintf("%02d-%d", i, j), q, false)
			x.localOnly = i == 5 || i == 6 || i == 9
		}
	}
	for i, q := range []string{
		"* | join by(app)(level:=error | fields app,id) prefix p. | fields id,p.id",
		"* | join (app,zone) rows({app:cart,zone:eu,n:1},{app:cart,zone:us,n:2}) inner | fields id,n",
		"* | join by(app,zone) (level:=error | stats by (app,zone) count() n) prefix p. | fields id,p.n",
		"* | join by (trace) (level:=error | join by (app) rows({app:cart,team:checkout}) | fields trace,team) prefix p. | fields id,p.team",
		"id:=b | join by(app) (id:=c) prefix r. | fields id,r.app,r.zone,r.id,r._msg,r._stream,r._time",
		"id:=f | join by (ms) rows({n:1,ms:\"\"}) | fields id,n",
		"id:=f | join by (ms) rows({n:1}) | fields id,n",
		"* | join by (missing) rows({n:1}) | fields id,n",
		"* | join by (app) rows({app:cart,id:rhs,n:1}) | filter n:=1 | fields id,n",
		"* | join by (app) rows({app:cart,level:other}) | filter level:=other | fields id",
		"* | stats by (app) count() logs | join by(app) (level:=error | stats by(app) count() errors) | sort by(app)",
		"* | stats by (app) count() logs | join by(app) (level:=error | stats by(app) count() errors) inner | math errors/logs as fraction",
	} {
		s.add("correlation", key("join", i), q, false)
	}
	for i, literal := range []string{
		"rows()", "rows({})", "rows({}, {})", "rows({id:z,},{id:q},)", "rows({id:z} {id:q})", "rows ({id:a-b n:2})", "rows({id:z,id:y})",
		`rows({id: z, app = cache, level:warn})`, `rows({id:"hello world",user:'quoted text'})`, `rows({id:"a:b|c,d",n:42})`,
		`rows({id:"hi", ts:2026-06-01T12:00:20Z, path:/api/v1/items, ok:false, value:null})`,
		`rows({id:z,n:-1.5,top:"{'a':1}"})`, `rows({id:"",n:"z"})`, `rows({id:"",n:""})`,
		`rows({id:z} {id:z} {id:y})`,
	} {
		s.add("literals", key("rows", i), "id:=absent | fields id | union "+literal, true).localOnly = i <= 3 || i == 6
	}
	for i, q := range []string{
		"id:=b | union (id:=k) | fields id",
		"id:=b | union(id:=k) | fields id",
		"id:=b | union (id:=k | union (id:=e)) | fields id",
		"id:=b | union (id:=b) | fields id",
		"id:=b | union (id:=k) | union rows({id:z}) | fields id",
		"id:=absent | union rows({id:b},{id:c}) | union (id:=k) | fields id",
		"id:=b | union rows({id:z},{id:q}) | sort by(id) | fields id",
		"id:=b | union rows({id:z},{id:q}) | limit 2 | fields id",
		"id:=b | union rows({id:z},{id:q}) | offset 1 | fields id",
		"id:=b | union (id:=k | fields id) | stats count() n",
		"id:=b | fields id | union rows({id:b,app:cart},{id:b,app:cart}) | uniq by (id) with hits",
	} {
		// The release may schedule either branch first. Preserve literal
		// order above, and require global order here only after sort.
		s.add("unions", key("chain", i), q, strings.Contains(q, " | sort "))
	}
	for i, op := range []string{
		"stream_context", "stream_context around 2", "stream_context time_window 1m", "stream_context time_window 1m before 1",
		"stream_context after 2 time_window 1s before 1", "stream_context before -1", "stream_context before 1 time_window 0",
		"stream_context after 1 time_window 10s time_window 8s", "fields id | stream_context after 1",
		"join by app rows({app:cart})", "join app rows({app:cart})", "join by (app)", "join by (app) rows() inner inner",
		"join by(app) rows() prefix p. prefix q.", "join by (app) rows() prefix", "join by (app) rows() left",
		"union", "union rows", "union rows({id:z}) invalid", "union rows({id:})", "union rows({:x})", "union rows({name})",
		"union rows({id:a=b})", "union rows({id:foo|bar})", "union rows({id:[1,2]})", "union rows({id:{a:1}})",
	} {
		s.reject("invalid-combination", key("syntax", i), "* | "+op)
	}
}
