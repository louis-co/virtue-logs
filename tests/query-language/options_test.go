package language_test

import (
	"fmt"
	"net/url"
)

func optionCases(s *suite) {
	for n, opts := range []string{
		"concurrency=1", "concurrency=2,parallel_readers=1", "concurrency=1,parallel_readers=2", "parallel_readers=3",
		"allow_partial_response=true", "allow_partial_response=false", "ignore_global_time_filter=true", "ignore_global_time_filter=false",
		"time_offset=10s", "time_offset=-10s", "time_offset=0s", "time_offset=1s", "time_offset=1m",
		"global_filter=(level:=error)", "global_filter=(app:=cart level:=error)", `global_filter=({zone="eu"})`,
		"global_filter=(id:=b or id:=k)", "global_filter=(trace:in(level:=error | fields trace))",
		"global_filter=(level:=error), time_offset=10s", "global_filter=(level:=warn), ignore_global_time_filter=true",
	} {
		s.add("options", key("request", n), "options("+opts+") * | fields id,_time", false)
	}
	for n, q := range []string{
		"options(global_filter=(level:=error)) * | union (app:=cart) | fields id",
		"options(global_filter=(level:=error)) * | join by(trace) (* | fields trace,id) prefix r. | fields id,r.id",
		"options(global_filter=(level:=error)) trace:in(* | fields trace) | fields id",
		"options(global_filter=(level:=error)) * | union rows({id:x}) | fields id",
		"options(global_filter=(id:=b)) * | stream_context after 1 | fields id",
		"options(global_filter=(app:=cart)) * | union (options(global_filter=(level:=error)) * | fields id) | fields id",
		"options(time_offset=10s) id:=a | union (id:=m) | fields id,_time",
		"options(time_offset=10s) id:=a | union (id:=b) | fields id,_time",
		"options(time_offset=10s) id:=a | union (options(time_offset=5s) id:=b) | fields id,_time",
		"options(time_offset=10s) id:=a | join by (trace) (id:=c | fields trace,id,_time) prefix r. | fields id,_time,r._time",
		"options(time_offset=10s) _time:10s | fields id,_time",
		"options(ignore_global_time_filter=true) id:in(* | fields id) | fields id",
		"id:in(options(ignore_global_time_filter=true) * | fields id) | fields id",
		"trace:in(options(ignore_global_time_filter=true) id:=a | fields trace) | fields id",
		"options(global_filter=(*)) id:in(options(global_filter=(id:=b)) * | fields id) | fields id",
		"options(global_filter=(app:=cart)) trace:in(level:=error | fields trace) | fields id",
		"options (concurrency=2, parallel_readers=1) level:=error | fields id",
		"options (concurrency=2, parallel_readers=1) id:in(level:=error | fields id) | fields id",
	} {
		s.add("inherited-options", key("child", n), q, false)
	}
	for n, filter := range []string{"_time:10s", "_time:30s", "_time:now", "_time:now-10s", "_time:[now-10s,now)", "_time:[now-10s,now]", "_time:<=now"} {
		for j, eval := range []string{"", "2026-06-01T12:00:20Z"} {
			for _, ep := range []string{"query", "field_values", "hits", "stats_query", "stats_query_range"} {
				params := url.Values{}
				if eval != "" {
					params.Set("time", eval)
				}
				q := filter
				switch ep {
				case "query":
					q += " | fields id"
				case "field_values":
					params.Set("field", "id")
				case "hits":
					params.Set("step", "10s")
				case "stats_query":
					q += " | stats count() n"
				case "stats_query_range":
					q += " | stats count() n"
					params.Set("step", "10s")
				}
				x := s.add("evaluation-time", fmt.Sprintf("%s-%02d-%d", ep, n, j), q, false)
				x.endpoint, x.params = ep, params
			}
		}
	}
	for n, suffix := range []string{"filter level:=error", "where level:=error", "level:=error", "filter level:=error or level:=warn", "filter level:=warn | where app:=cart", "filter level:=warn | app:=cart", "filter ms:>10", "ms:>10", "filter _time:10s", "_time:10s"} {
		for j, base := range []string{"*", "app:=cart", "zone:=us or app:=queue"} {
			s.add("leading-filters", fmt.Sprintf("%02d-%d", n, j), base+" | "+suffix+" | fields id", false)
		}
	}
	for n, query := range []string{
		"trace:in(level:=error | fields trace)",
		"trace:in(level:=error | keep trace)",
		"trace:in(level:=error | uniq trace)",
		"trace:in(level:=error | uniq by (trace))",
		"trace:in(level:=error | sort by (_time) | limit 2 | fields trace)",
		"trace:in(* | stats by (trace) count() n | n:>2 | fields trace)",
		"trace:in(user:in(level:=error | fields user) | fields trace)",
		"trace:in(id:=absent | fields trace)",
		"trace:in(level:=error | uniq trace limit 10)",
		"trace:in(level:=error | union (id:=f) | fields trace)",
		"trace:in(level:=error | fields trace | uniq by (trace))",
		"trace:in(level:=error | rename trace as k | fields k)",
		"trace:contains_any(level:=error | fields trace)",
		"trace:contains_all(id:=b | fields trace)",
	} {
		for j, scope := range []string{"", "app:=cart", "zone:=us"} {
			x := s.add("membership", fmt.Sprintf("%02d-%d", n, j), query+" | fields id", false)
			if scope != "" {
				x.params = url.Values{"extra_filters": {scope}}
			}
		}
	}
	for i, q := range []string{
		"options(no_such_option=true) *", "options(concurrency=-1) *", "options(parallel_readers=1K) *",
		"options(allow_partial_response=unknown) *", "options(ignore_global_time_filter=yes) *", "options(time_offset=0) *",
		"options(time_offset=unexpected) *", "options(global_filter=()) *", "options(global_filter=level:=error) *",
		"options(global_filter=(level:=error | fields id)) *", "options(allow_partial_response=true)",
		"* | filter", "* | where", "* | error", "* | (level:=warn or level:=error)", "* | where (",
		"id:in(* | fields id,app)", "id:in(* | uniq by(id,app))", "id:in(* | fields id | limit 1)",
		"trace:in(* | uniq by (trace) with hits)",
	} {
		s.reject("invalid-options", key("local", i), q)
	}
}
