package query_test

type appendProbe func(endpoint, name, q string, kv ...string) *probe

func seriesCases(add appendProbe) {
	for _, api := range []string{"hits", "stats_query", "stats_query_range"} {
		base := "*"
		if api != "hits" {
			base += " | stats count() as n"
		}
		series := func(name, q string, kv ...string) *probe {
			p := add(api, name, q, kv...)
			if p.params.Get("step") == "" {
				p.params.Set("step", "10s")
			}
			if api == "stats_query" && p.params.Get("time") == "" {
				p.params.Set("time", end)
			}
			return p
		}
		series("boundaries", base)
		series("positive-offset", base, "offset", "2s")
		series("negative-offset", base, "offset", "-2s")
		series("open-first-bucket", base, "start", "2026-06-01T12:00:00.000000001Z", "end", "2026-06-01T12:00:30Z")
		series("open-last-bucket", base, "start", "2026-06-01T12:00:10Z", "end", "2026-06-01T12:00:30.000000001Z")
		series("restricted-buckets", base, "offset", "2s", "extra_filters", "_time:[2026-06-01T12:00:00Z,2026-06-01T12:00:40Z)")
		series("empty-selection", "absent"+base[1:])
		if api == "hits" {
			series("nano-buckets", "*", "step", "1ns", "end", "2026-06-01T12:00:00.000000004Z")
			series("repeated-labels", "*", "field", "app", "field", "zone")
			series("group-overflow", "*", "field", "app", "field", "zone", "fields_limit", "1")
			series("missing-label", "*", "field", "absent")
			series("sparse-grouping", "*", "field", "extra.flag")
			series("row-filter", "* | unpack_json from payload | filter code:=500 | stats count() n")
			series("ignore-transformations", "* | unpack_json from payload | filter code:=500", "ignore_pipes", "1")
			series("leading-filter", "* | filter level:=error | fields id", "ignore_pipes", "1")
			series("dropped-time", "* | fields app")
			series("stop-before-limit", "* | limit 2")
			series("stop-before-sort", "* | sort by (id) | filter level:=error")
			series("stop-before-time-write", "* | math _time+1h _time | filter level:=error")
			series("filter-before-time-write", "* | filter level:=error | copy id as _time")
			series("union-live-rows", "* | union (id:=k)")
			series("union-no-time", `* | union rows({id:"missing-time"})`)
			add(api, "missing-step", base).status = 400
			continue
		}
		series("sparse-label", "* | stats by (user) count() as n")
		series("multiple-measures", "* | stats by (level) count() as n, sum(ms) latency")
		series("histogram", "* | stats by (app) histogram(ms) h")
		series("renamed-measure", "* | stats by (app) count() as n | rename n as cnt")
		series("post-aggregation-filter", "* | stats by (app) count() as n | filter n:>1")
		series("post-aggregation-math", "* | stats by (app) count() as n | math n*2 as twice")
		series("nested-aggregation", "* | stats by (app) count() as n | stats sum(n) as events")
		const groups = "* | stats by (app) count() n | "
		series("running-sum", "* | stats count() n | running_stats sum(n) cumulative")
		series("running-by-label", groups+"running_stats by (app) sum(n) cumulative, last(n) offset 1 previous")
		series("running-by-renamed-label", groups+"rename app as service | running_stats by (service) max(n) peak")
		series("running-reordered-labels", "* | stats by (app,zone) count() n | running_stats by (zone,app) min(n) low, count() seen")
		series("running-after-filter", groups+"filter n:>1 | running_stats by (app) first(n) initial, sum(n) cumulative")
		series("running-in-place", groups+"running_stats by (app) sum(n) n | math n*2 doubled")
		series("running-chain", groups+"running_stats by (app) sum(n) cumulative | running_stats by (app) max(cumulative) peak")
		series("running-extra-filter", groups+"running_stats by (app) sum(n) cumulative", "extra_filters", "level:=error")
		series("running-formatted-label", groups+`format "<app>-alerts" as group | running_stats by (group,app) sum(n) cumulative`)
		series("total-subset", "* | stats by (app,zone) count() n | total_stats by (app) sum(n) total | math n/total share")
		series("alert-ratio", "* | stats by (app) count() n, count() if (level:=error) failures | math 100*failures/n pct | filter pct:>0")
		series("alert-example", "* | stats by (app) count() n, row_max(ms,id) example | filter n:>1")
		series("rates", "* | stats by (app) rate() requests, rate_sum(ms) latency")
		series("invalid-running-subset", "* | stats by (app,zone) count() n | running_stats by (app) sum(n) cumulative").status = 422
		series("invalid-running-superset", groups+"running_stats by (app,zone) sum(n) cumulative").status = 422
		series("invalid-running-old-label", groups+"rename app as service | running_stats by (app) sum(n) cumulative").status = 422
		series("invalid-running-skips-format", groups+`format "prod" as env | running_stats by (app) sum(n) cumulative`).status = 422
		series("invalid-total-measure", groups+"total_stats by (n) sum(n) total").status = 422
		series("invalid-total-label", groups+"total_stats by (zone) sum(n) total").status = 422
		series("invalid-window-bucket", groups+"running_stats by (app:10) sum(n) cumulative").status = 422
		if api == "stats_query" {
			add(api, "documented-day", "_time:1d | stats by (level) count(*)", "time", "2026-06-02Z").unbounded = true
			add(api, "hour-offset", "_time:1h | stats count(*)", "time", "2026-06-01T15+02:00").unbounded = true
			series("invalid-total-time", groups+"total_stats by (_time) sum(n) total").status = 422
			series("overwrite-before-instant", "* | math _time+1h as _time | stats count() n")
		} else {
			series("documented-day", "* | stats by (level) count(*)", "start", "2026-06-01Z", "end", "2026-06-02Z", "step", "6h")
			series("running-bucket", groups+"running_stats by (app,_time) sum(n) cumulative")
			series("running-ranked", groups+"running_stats by (app) sum(n) cumulative | sort by (cumulative desc,app) limit 1")
			series("running-delta", groups+"running_stats by (app) last(n) offset 1 prev | math (n-prev) default 0 change | fields _time,app,change")
			series("total-time", groups+"total_stats by (_time) sum(n) total | math n/total share")
			series("read-time", "* | math _time+1h as shifted | stats count(shifted) n")
			series("prefixed-time", "* | unpack_json from payload fields (_time) result_prefix p | stats count() n")
			for name, pipe := range map[string]string{
				"math":     "math _time+1h as _time",
				"eval":     "eval ms x, x+1 _time",
				"format":   `format if (id:=absent) "2026-06-01T12:00:15Z" as _time`,
				"copy":     "copy id as _time",
				"rename":   "rename id as _time",
				"wildcard": "copy a* as _t*",
				"hash":     "hash(id) as _time",
				"length":   "len(id) as _time",
				"array":    "json_array_len(tags) as _time",
				"split":    `split "," from id as _time`,
				"unroll":   "unroll _time",
				"replace":  `replace ("a","b") at _time`,
				"collapse": "collapse_nums at _time",
				"coalesce": "coalesce (_time,id) as _time",
				"pack":     "pack_json as _time",
				"unpack":   "unpack_json from payload fields (_time)",
				"prefix":   "unpack_json from payload fields (time) result_prefix _",
				"extract":  `extract "<_time>"`,
				"regexp":   `extract_regexp "(?P<_time>.+)"`,
			} {
				series("invalid-time-write-"+name, "* | "+pipe+" | stats count() n").status = 422
			}
		}
		for name, s := range map[string]string{
			"ranked-groups":   "sort by (n desc,app) limit 1",
			"ranked-pipeline": "sort by (n desc,app) | limit 1",
			"ranked-offset":   "sort by (n desc,app) | offset 1 | limit 1",
			"ranked-page":     "sort by (n desc,app) | limit 2 | offset 1",
			"ranked-label":    "sort by (n desc,app) limit 2 rank as pos",
			"ranked-first":    "first 1 by (app)",
			"ranked-last":     "last 1 by (app)",
			"ranked-aliases":  "order by (n desc,app) | skip 1 | head 1",
			"format-label":    `format "east" as zone`,
			"total-stats":     "total_stats sum(n) as total",
		} {
			series(name, groups+s)
		}
		for name, s := range map[string]string{
			"sample":        "sample 2",
			"shift":         "time_add 1s",
			"replace":       `replace ("a","c") at app`,
			"join":          "join by (app) rows({app:cart,n:2})",
			"union":         "union rows({app:cart,n:2})",
			"running":       "running_stats sum(n) as total",
			"modify-labels": "set_stream_fields app",
			"unpack":        "unpack_json from app",
			"uniq":          "uniq by (n)",
			"top":           "top 1 app",
		} {
			series("invalid-after-stats-"+name, groups+s).status = 422
		}
		series("projection-no-value", "* | stats by (app) count() n | fields app").status = 422
		series("not-stats", "*").status = 422
		if api == "stats_query_range" {
			add(api, "missing-step", base).status = 422
			for name, s := range map[string]string{
				"offset":             groups + "offset 1",
				"limit":              groups + "limit 1",
				"exhausted":          groups + "sort by (app) | limit 1 | offset 1",
				"intervening-filter": groups + "sort by (app) | filter n:>1 | limit 1",
				"presort":            "* | sort by (app) | stats count() n",
				"presample":          "* | sample 2 | stats count() n",
				"prelimit":           "* | limit 2 | stats count() n",
			} {
				series("invalid-range-"+name, s).status = 422
			}
		}
	}
}

func rangeCases(add appendProbe) {
	for _, p := range [][2]string{
		{"fallback", "*"},
		{"second-precision", "_time:2026-06-01T12:00:00Z"},
		{"half-open", "_time:[2026-06-01T12:00:00Z,2026-06-01T12:00:30Z)"},
		{"one-sided-start", "_time:>=2026-06-01T12:00:00Z"},
		{"one-sided-end", "_time:<2026-06-01T12:00:00Z"},
		{"epoch-zero", "_time:[1970-01-01T00:00:00Z,1970-01-01T00:00:00.000000001Z)"},
		{"epoch-end", "_time:<1970-01-01T00:00:00Z"},
		{"epoch-and", "_time:>=1970-01-01T00:00:00Z _time:<1970-01-01T00:00:02Z"},
		{"disjunction", "_time:2026-06-01T12:00:00Z or *"},
		{"negation", "!_time:2026-06-01T12:00:00Z"},
		{"intersection", "_time:2026-06-01T12:00:00Z _time:2026-06-01T12:00:01Z"},
		{"consecutive-filters", "* | filter _time:>=2026-06-01T12:00:00Z | filter _time:<2026-06-01T12:00:10Z"},
		{"after-sort", "* | sort by (_time) | filter _time:2026-06-01T12:00:00Z"},
		{"historical", "options(time_offset=1h) _time:2026-06-01T12:00:00Z"},
		{"global", "options(global_filter=(_time:2026-06-01T12:00:00Z)) *"},
		{"subquery", "id:in(_time:2026-06-01T12:00:00Z | fields id)"},
		{"join-subquery", "_time:2026-06-01T12:00:00Z | join by (app) (* | fields app)"},
		{"day-range", "_time:day_range[08:00,12:00)"},
	} {
		add("query_time_range", p[0], p[1])
		c := add("query_time_range", p[0]+"-unbounded", p[1])
		c.unbounded, c.get = true, true
	}
	add("query_time_range", "invalid-pipe", "* | badpipe").status = 400
	add("query_time_range", "explicit-step", "*", "start", "2026-06-01T12:00:01Z", "step", "10s")
	add("query_time_range", "extra-filter", "*", "extra_filters", "_time:2026-06-01T12:00:15Z")
	add("query_time_range", "numeric-zero", "*", "start", "0", "end", "0.0")
	add("query_time_range", "fractional-seconds", "*", "start", "0.000000001", "end", "1.000000001")
	add("query_time_range", "rfc3339-epoch", "*", "start", "1970-01-01T00:00:00Z")
	add("query_time_range", "calendar-year", "*", "start", "2026", "end", "2027Z")
	add("query_time_range", "calendar-month", "*", "start", "2026-06Z", "end", "2026-07+02:00")
	add("query_time_range", "calendar-clock", "*", "start", "2026-06-01T12Z", "end", "2026-06-01T12:30Z")
	add("query_time_range", "calendar-invalid", "*", "start", "2026-02-29Z").status = 400
}
