package language_test

import (
	"fmt"
	"net/url"
	"strings"
)

func orderCases(s *suite) {
	for i, q := range []string{
		`* | rename level as "log level" | "log level":=error | fields id`,
		`* | rename level as "log level" | filter "log level":=error | fields id`,
		`* | rename level as "log level" | top 2 by ("log level") rank as "priority number"`,
		`* | rename level as "log level" | field_values "log level" filter e`,
		`* | rename level as "log level" | uniq by ("log level",zone) with hits`,
		`* | rename level as "log level" | sort by ("log level",id) rank as "priority number" | fields id,"priority number"`,
		`* | rename level as "log level" | first 2 by(id) partition by ("log level") rank as p | sort by(id) | fields id,p`,
		`* | stats by (zone) count() as "my count" | "my count":>5`,
		`* | fields app,id | join by(app) rows({app:cart,team:shop},{app:worker,team:support}) | sort | fields id,team`,
		`id:=absent | fields app,id | union rows({app:cart,key:b},{app:cart,key:a}) | sort`,
		`id:=absent | union rows({foo:1,bar:z},{foo:2,bar:y},{foo:3,bar:x}) | sort`,
		`id:=absent | union rows({foo:1,bar:z},{foo:2,bar:y},{foo:3,bar:x}) | sort by (foo desc) rank | sort`,
		`id:=absent | union rows({id:x010},{id:x2},{id:x1},{id:x01},{id:x9},{id:x10}) | sort by(id) limit 3`,
		`id:=absent | union rows({id:x010},{id:x2},{id:x1},{id:x01},{id:x9},{id:x10}) | first 3 by(id)`,
		`* | fields app,id | top 2 by (app) rank | sort`,
		`* | fields app,level | uniq by (app,level) with hits | sort`,
		`* | stats by (app) count() n | sort`,
		`* | fields id | rename id as x | sort | fields x`,
	} {
		s.add("projected-order", key("columns", i), q, strings.Contains(q, "| sort") || strings.Contains(q, "first 3"))
	}
	for _, field := range []string{"app", "level", "trace"} {
		for _, api := range []string{"stats_query_range", "stats_query"} {
			for j, suffix := range []string{"sort by(n desc,app) limit 2", "sort by(n desc,app) limit 2 offset 1", "sort by(n desc,app) offset 1 limit 2",
				"sort by(n desc,app) | offset 1 | head 2", "sort by(n desc,app) | limit 2 | skip 1", "sort by(n desc,app) | head 2 | skip 1 | head 1",
				"first 2 by(n desc,app)", "last 2 by(n desc,app)", "sort by(n desc,app) | limit 1", "sort by(n desc,app) rank as r limit 1", "sort by(n desc,app) | head"} {
				q := strings.ReplaceAll("* | stats by (app) count() n | "+suffix, "app", field)
				x := s.add("ranked-series", fmt.Sprintf("%s-%s-%02d", api, field, j), q, true)
				x.endpoint = api
				if api == "stats_query_range" {
					x.params = url.Values{"step": {"10s"}}
				}
			}
		}
	}
	for i, fields := range []string{"id", "_time", "app,id", "id desc", "ms desc,id", "level,zone desc,id", "trace,user,id", "ms,level desc,id", "id asc", "id,app", "zone,app,ms desc,id", "app,_time"} {
		for j, op := range []string{
			"sort by (%s)", "order by(%s) desc", "sort (%s) asc", "sort(%s)", "order(%s)",
			"sort by (%s) offset 2 limit 4 rank as position", "sort by (%s) limit 4 offset 2 rank as position",
			"sort by (%s) rank as position limit 3", "first by (%s)", "last (%s)", "first 4 (%s) rank as position", "last 4 by(%s) rank position",
		} {
			q := "* | " + fmt.Sprintf(op, fields) + " | fields id,position"
			s.add("ordering", fmt.Sprintf("keys-%02d-op-%02d", i, j), q, true)
		}
	}
	for i, projection := range []string{"", "id,ms", "ms,id", "app,id", "id,app", "level,id", "_msg,id", "_time,id", "id,_time", "id,trace", "trace,id"} {
		q := "*"
		if projection != "" {
			q += " | fields " + projection
		}
		for j, op := range []string{"sort", "sort desc", "sort by ()", "first 3", "last 3"} {
			s.add("whole-row-order", fmt.Sprintf("%02d-%d", i, j), q+" | "+op+" | fields id", true)
		}
	}
	for i, keys := range []string{"app", "zone", "app,zone", "user", "level", "missing"} {
		for j, op := range []string{
			"sort by (ms desc,id) partition by (%s) offset 1 limit 2 rank as pos",
			"sort by (ms desc,id) partition (%s) limit 3 rank",
			"first 2 by (ms,id) partition by (%s) rank pos",
			"last 3 by (ms,id) partition by(%s) rank as pos",
			"order (id) limit 2 partition by (%s) rank as pos",
		} {
			// Partitions may be scheduled independently. Compare exact
			// rank, membership and count for every key via stable ID.
			q := "* | " + fmt.Sprintf(op, keys) + " | sort by (id) | fields id,rank,pos,app,zone"
			s.add("partition", fmt.Sprintf("%02d-%d", i, j), q, true)
		}
	}
	for i, values := range []string{
		"x1 x01 x9 x2 x001 x10 x020",
		"192.168.1.100 10.2.3.5 10.2.3.10 10.20.2.9",
		"1d 15ms 2h 1h30m 4s",
		"1001B 1KB 50B 2MB 1GiB 99B",
		"NaN 0 10 3 2 500",
		"-5 -10 1 -7.1 0.025 0.4 222",
		"abc3 abc1 abc10 abc9 a50 a9",
		"b A aa B Z a z",
	} {
		var literals []string
		for _, x := range strings.Fields(values) {
			literals = append(literals, fmt.Sprintf("{_msg:%q}", x))
		}
		for j, op := range []string{"sort", "sort by (_msg)", "sort by (_msg) desc", "first 3 by (_msg)", "last 4 by (_msg)", "sort by (_msg) limit 2"} {
			q := "id:=absent | union rows(" + strings.Join(literals, ",") + ") | " + op
			s.add("natural-order", fmt.Sprintf("%02d-%d", i, j), q, true)
		}
	}
	for i, op := range []string{"head", "limit", "offset", "skip"} {
		for j, count := range []string{"0", "1", "2.0", "1_0", "0xA", "0b11", "0o7", "2B", "0.002K", `"3"`, "1KiB", "1ns"} {
			s.add("paging", fmt.Sprintf("%02d-%02d", i, j), "* | sort by (id) | "+op+" "+count+" | fields id", true)
		}
	}
	for i, op := range []string{"sort by (_msg) | limit 3", "sort by (_msg) | head 3", "sort by (_msg) | offset 1 | limit 3",
		"sort by (_msg) rank | offset 2 | limit 2", "sort by (_msg) limit 4 offset 1 rank", "sort by (_msg) offset 1 limit 4 rank",
		"sort by (_msg) | limit 4 | offset 1", "sort by (_msg) | limit 4 | offset 1 | limit 5", "sort by (_msg) | limit 0"} {
		s.add("paging", key("units", i), "id:=absent | union rows({_msg:1d},{_msg:15ms},{_msg:2h},{_msg:1h30m},{_msg:4s}) | "+op, true)
	}
	for i, op := range []string{"limit", "head", "skip 1 | head 2", "offset 3 | limit 4", "limit 5 | offset 1", "head 4 | skip 2 | head 1", "offset 5 | offset 2 | limit 5", "head 10 | limit 3", "limit 0 | offset 4"} {
		s.add("paging", key("chain", i), "* | sort by (id) | "+op+" | fields id", true)
	}
	for i, op := range []string{"first 0", "last 0", "first -1", "first 2 by id", "last 1 (id) limit 2", "first 3 by (ms) desc", "sort by id", "sort id", "sort by (app*)", "sort by (*)", "sort by (id unknown)", "sort by (id) bad", "sort by (id) offset -1", "sort by (id) partition by (app)", "sort by (id) partition by (app) limit 0", "sort by (id) partition by app limit 1", "sort by (id) partition by (app) offset 1", "sort by (id) limit 1 limit 2", "sort by (id) offset 1 offset 2", "sort by (id) asc desc", "sort by (id) rank as", "sort by", "offset", "skip", "limit -1", "limit 1.5", "limit +3", "offset 2.2", "sample 0", "sample -1", "sample", "head two", "sort by (id) limit 01"} {
		s.reject("invalid-order", key("syntax", i), "* | "+op+" | fields id")
	}
}
