package query_test

import "net/url"

func options(kv ...string) url.Values {
	v := url.Values{}
	for i := 0; i < len(kv); i += 2 {
		v.Add(kv[i], kv[i+1])
	}
	return v
}

func probes() []probe {
	var cases []probe
	add := func(endpoint, name, q string, kv ...string) *probe {
		cases = append(cases, probe{endpoint: endpoint, name: name, query: q, params: options(kv...)})
		return &cases[len(cases)-1]
	}
	query := func(name, q string, kv ...string) *probe { return add("query", name, q, kv...) }
	const projection = "* | fields _time,id,_msg"
	p := query("projected-nanoseconds", projection)
	p.get, p.columns = true, true
	query("single-nanosecond", projection, "start", "2026-06-01T12:00:00.000000001Z", "end", "2026-06-01T12:00:00.000000002Z")
	query("aligned-range", projection, "start", "2026-06-01T12:00:00.000000001Z", "end", "2026-06-01T12:00:30.000000001Z", "step", "10s")
	query("direction-desc", projection, "limit", "4", "offset", "2").ordered = true
	query("direction-asc", projection, "limit", "4", "offset", "1", "sort_direction", "asc").ordered = true
	query("no-limit-offset", projection, "offset", "2")
	query("zero-limit-offset", projection, "limit", "0", "offset", "2")
	query("no-limit-direction", projection, "sort_direction", "desc").status = 400
	query("no-limit-bad-offset", projection, "offset", "-1").status = 400
	query("csv-quotes", projection, "format", "csv", "limit", "12").ordered = true
	query("utf8", `"Ünicode" | fields id,_msg`).get = true
	query("empty", "id:=absent")
	query("bad-pipe", "* | missing_pipe").status = 400
	query("running-literal-colon", `!id:=b | copy app as "ms:10" | running_stats by (ms:10) count() n | fields _time,id,n`)
	query("total-literal-colon", `* | copy app as "ms:10" | total_stats by (ms:10) count() n | fields id,n`)
	query("malformed", "id:(").status = 400
	query("bad-limit", "*", "limit", "-1").status = 400
	query("missing-query", "").status = 400
	query("invalid-direction", "*", "sort_direction", "invalid", "limit", "1").status = 400
	query("stream-labels", `{app="cart",zone=~"eu|us"} level:in(info,error) | fields id,_stream`)
	query("stream-absence", `{missing=""} | fields id`)
	query("extra-json", `* | fields id`, "extra_filters", `{"level":["error","warn"]}`)
	query("extra-stream-json", `* | fields id`, "extra_stream_filters", `{"app":"cart","zone":["eu"]}`)
	query("extra-stream-filter", "* | fields id", "extra_stream_filters", "app:=cart level:=error")
	query("extra-repeated", "* | fields id", "extra_filters", "level:=error", "extra_filters", "app:=cart")
	query("extra-empty", "* | fields id", "extra_filters", `{"user":""}`)
	query("extra-field-type", "* | fields id", "extra_filters", `{"app":12}`).status = 400
	query("extra-empty-list", "* | fields id", "extra_filters", `{"app":[]}`).status = 400
	query("extra-null-item", "* | fields id", "extra_filters", `{"user":["A",null]}`).status = 400
	query("extra-stream-null-item", "* | fields id", "extra_stream_filters", `{"app":["cart",null]}`).status = 400
	query("extra-null", "* | fields id", "extra_filters", `{"app":null}`).status = 400
	query("hidden-list", "* | fields id,user,trace", "hidden_fields_filters", `["user","trace"]`)
	query("hidden-repeat", "* | fields id,user,trace", "hidden_fields_filters", "user", "hidden_fields_filters", "trace")
	query("hidden-before-search", "level:=info | fields id", "hidden_fields_filters", "level")
	query("hidden-wildcard", "extra.flag:* | fields id", "hidden_fields_filters", "extra.*")
	query("nested-scope", `trace:in(level:=error | fields trace) | fields id`, "extra_filters", "app:=cart")
	query("union-scope", `id:=b | union (level:=error) | fields id`, "extra_filters", "app:=cart")
	query("join-scope", `* | join by (trace) (level:=error | fields trace,id) prefix rhs. | fields id,rhs.id`, "extra_filters", "app:=cart")
	query("global-filter", "options(global_filter=(level:=error)) * | fields id")
	query("shift", "options(time_offset=10s) * | fields id,_time")
	query("reader-options", "options(concurrency=2,parallel_readers=2) * | fields id")
	query("reset-global", "options(ignore_global_time_filter=true) * | fields id")
	for _, x := range [][2]string{
		{"first", "* | first 3 by (_time) | fields id"},
		{"last", "* | last 3 by (_time) | fields id"},
		{"compact-sort", "* | sort by(id) desc | fields id"},
		{"numeric-rank", "* | sort by (ms desc,id) offset 2 limit 4 rank as rank_no | fields id,ms,rank_no"},
		{"mixed-sort", "* | sort by (app, ms desc, id) offset 2 limit 3 | fields id"},
		{"aggregate-sort", "* | stats by (level) count() events, sum(ms) cost | sort by (level)"},
		{"rank-alias", "* | top 3 (app) rank as pos"},
		{"unique-count", "* | uniq by (app,zone) with hits | sort by (app,zone)"},
		{"structured-filter", "* | unpack_json from payload | filter code:=500 | sort by (id) | fields id,amount,code"},
		{"consecutive-array", "tags:* | unroll tags | stats by (tags) count() as n | sort by (tags)"},
		{"sorted-context", "id:=c or id:=l | stream_context before 1 after 1 | fields _time,id,_msg,_stream"},
		{"touching-context", "id:=e or id:=j | stream_context before 1 after 1 | fields _time,id,_msg"},
		{"overlapping-context", "id:=e or id:=h | stream_context before 1 after 1 | fields _time,id,_msg"},
		{"context-entry", "id:=b | stream_context before 1 after 1 | fields _time,id,_msg"},
		{"context-exit", "id:=m | stream_context before 1 after 1 | fields _time,id,_msg"},
		{"context-window", "id:=h | stream_context before 3 after 3 time_window 10s | fields _time,id,_msg"},
		{"context-zero", "id:=h | stream_context before 0 after 0 | fields id"},
		{"context-tight", "id:=h | stream_context after 1 time_window 0s | fields id"},
	} {
		query(x[0], x[1]).ordered = true
	}
	query("context-invalid-order", "* | fields id | stream_context after 1").status = 400
	query("context-invalid-arguments", "* | stream_context").status = 400
	query("multiple-stream-context", "level:=error | stream_context before 1 after 1 | fields _time,_msg,id,_stream")
	query("context-aggregate", "level:=error | stream_context before 1 after 1 | stats count() n")
	query("partition-rank", "* | sort by (ms desc,id) partition by (app) limit 2 rank as n | fields id,app,ms,n")
	query("subquery-uniq", "trace:in(level:=error | uniq trace) | fields id")
	query("subquery-nested", "trace:in(user:in(level:=error | fields user) | fields trace) | fields id")
	query("subquery-grouped", "trace:in(* | stats by (trace) count() n | filter n:>2 | fields trace) | fields id")
	query("subquery-limit", "id:in(level:=error | sort by (_time) | limit 1 | fields id) | fields id")
	query("subquery-invalid-final-stage", "id:in(level:=error | sort by (_time) | fields id | limit 1) | fields id").status = 400
	query("left-join", "* | join by (trace) (level:=error | fields trace,id,level) prefix rhs. | fields id,rhs.id,rhs.level")
	query("inner-join", "* | join by (trace) (level:=error | fields trace,id,level) inner prefix rhs. | fields id,rhs.id")
	query("join-aggregate", "* | join by (trace) (level:=error | stats by(trace) count() as n) | fields id,n")
	query("join-repeated", `* | join by (trace) rows({"trace":"z1","level":"joined","cost":"5"},{"trace":"z1","level":"other","cost":"9"}) | fields id,level,cost`)
	query("join-tuple", `* | join by (app,zone) rows({app:cart,zone:"eu",team=blue},{app:cart,zone:us,team=green}) inner | fields id,team`)
	query("union-repeated", `id:=b | union rows({"id":"b"},{"id":"q"}) | fields id`)
	query("literal-scalars", `id:=b | fields id | union rows({id:z,number:42,active:true,empty:null})`)
	query("literal-nested", `id:=b | union rows({"id":"q","nested":{"a":"x"}})`).status = 400
	query("generate-expression", "* | generate_sequence 3 | math _msg+1 as n | fields _msg,n")
	query("generate-empty", "* | generate_sequence 0").status = 400
	add("tenant_ids", "tenant-pairs", "*").get = true
	add("tenant_ids", "next-day", "*", "start", "2026-06-02T00:00:00Z", "end", "2026-06-03T00:00:00Z")
	add("field_names", "substring", "*", "filter", "app")
	add("field_names", "projected", "* | fields app,zone,level,id")
	add("field_names", "ignore-transform", "* | delete app", "filter", "app", "ignore_pipes", "1")
	for _, key := range []string{"user", "extra.flag", "trace", "hits", "absent", "_stream", "zone", "app"} {
		add("field_values", "values-"+key, "*", "field", key)
	}
	add("field_values", "substring", "*", "field", "app", "filter", "art")
	add("field_values", "leading-filter", "* | filter level:=error | fields id", "field", "app", "ignore_pipes", "1")
	add("field_values", "missing-field", "*").status = 400
	add("stream_field_names", "all", "*")
	add("stream_field_names", "filter", "*", "filter", "zo")
	add("stream_field_values", "all", "*", "field", "app")
	add("stream_field_values", "missing", "*", "field", "absent")
	add("stream_field_values", "dropped-labels", "* | fields app,level", "field", "app")
	add("stream_field_values", "missing-field", "*").status = 400
	add("streams", "all", "*")
	add("streams", "label-filter", `{zone="eu"}`)
	const facetFields = "* | fields app,zone,ms,level,user,extra.flag,trace,hits,constant"
	add("facets", "sparse", facetFields)
	add("facets", "constants", facetFields, "keep_const_fields", "1")
	add("facets", "cardinality", facetFields, "max_values_per_field", "2")
	add("facets", "length", facetFields, "max_value_len", "3")
	add("facets", "top-values", "* | fields app,zone", "limit", "1")
	add("facets", "empty", "nomatch")
	for _, tc := range [][2]string{
		{"aggregate", "* | stats count() n"},
		{"sort", "* | sort by (id)"},
		{"limit", "* | limit 3"},
		{"union", "* | union (id:=c)"},
		{"malformed", "id:("},
	} {
		add("tail", "invalid-"+tc[0], tc[1]).status = 400
	}
	for _, key := range []string{"offset", "start_offset", "refresh_interval"} {
		add("tail", "bad-"+key, "*", key, "bad").status = 400
	}
	add("tail", "nonpositive-refresh", "*", "refresh_interval", "0s").status = 400
	const first10 = "_time:[2026-06-01T12:00:00Z,2026-06-01T12:00:10Z)"
	const middle10 = "_time:[2026-06-01T12:00:05Z,2026-06-01T12:00:15Z)"
	const rates = "* | stats rate() r, rate_sum(ms) s"
	for _, ep := range []string{"stats_query", "stats_query_range"} {
		rate := func(name, q string, kv ...string) {
			if ep == "stats_query_range" {
				kv = append(kv, "step", "10s")
			}
			add(ep, "extra-clock-"+name, q, append(kv, "time", end)...)
		}
		rate("restricted", rates, "extra_filters", first10)
		rate("intersect", rates, "extra_filters", first10, "extra_filters", middle10)
		rate("inline", first10+" | stats rate() r, rate_sum(ms) s", "extra_filters", middle10)
		rate("alert", "* | stats rate() r | filter r:>0.2", "extra_filters", first10)
		rate("historical", "* | stats count() n | filter n:>0", "extra_filters", "_time:5m")
		rate("relative-inline", "_time:5m | stats count() n | filter n:>0")
	}
	query("extra-clock-historical", "* | fields id", "extra_filters", "_time:5m", "time", end)
	query("extra-clock-from-end", "* | fields id", "extra_filters", "_time:5m")
	query("extra-clock-lookup", "* | fields id", "extra_filters", "app:in(_time:5m | fields app)", "time", end)
	query("extra-clock-shift", "options(time_offset=5s) * | fields id", "extra_filters", first10, "time", end)
	seriesCases(add)
	rangeCases(add)
	return cases
}
