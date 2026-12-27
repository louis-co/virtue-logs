package language_test

import "fmt"

func distributionCases(s *suite) {
	for i, k := range []string{"app", "level", "app,zone", "level,app", "hits", "user", "missing", "trace", "zone,level", "app,hits", "rank,level"} {
		for j, op := range []string{
			"top by (%s)", "top 3 by(%s) rank", "top 2 (%s) hits as requests rank as position", "top (%s) rank as p hits as n",
			"top (%s) hits n rank p", "top 12 (%s) hits as events", "top by (%s) hits as hits rank as rank",
			"uniq by (%s)", "uniq (%s) with hits", "uniq by(%s) hits", "uniq (%s) with hits limit 100", "uniq by(%s) limit 0",
		} {
			s.add("frequency", fmt.Sprintf("group-%02d-op-%02d", i, j), "* | "+fmt.Sprintf(op, k), false)
		}
	}
	for i, op := range []string{
		"top 1 app", "top app, zone", "top app hits as app", "top app rank as app", "top app rank as position hits as count",
		"top 1.9 by(app)", "top 0x2 by (app)", "top 0.002K (app)", "top 0b11 app", "top 1_0 (app)", "top by(app,)", "top(app)", "top 2 by (app,app)",
		"uniq app, zone", "uniq by app", "uniq (app,)", "uniq by (app,app)", "uniq(app)", "uniq app filter ar", "uniq app filter ar with hits", "uniq app filter ar with hits limit 3",
		"uniq (hits) with hits", "uniq app with hits limit 3", "uniq app with hits limit 4", "uniq app with hits limit 0",
		"field_names filter app", "field_names filter app as column", "field_names filter app column",
		"field_values app", "field_values (app)", "field_values hits", "field_values user", "field_values missing", "field_values app filter ca", "field_values app filter ca limit 1",
		"field_values app filter nowhere", "field_values app limit 0", "field_values app limit 3", "field_values app limit 1_0",
	} {
		x := s.add("distribution-syntax", key("form", i), "* | "+op, false)
		x.localOnly = i == 5 || i == 10 || i == 12 || i == 15 || i == 16
	}
	for i, op := range []string{
		"field_names", "field_names as key", "field_names key", "field_names filter e", "field_names filter e as key", "field_names filter e key",
		"facets", "facets 2", "facets 2 keep_const_fields", "facets 3 max_values_per_field 3", "facets max_value_len 3",
		"facets 4 keep_const_fields max_value_len 8 max_values_per_field 4", "facets 1 max_values_per_field 32 max_value_len 6 keep_const_fields",
	} {
		s.add("metadata", key("dense", i), "* | fields app,zone,level,id,constant | "+op, false)
	}
	for i, op := range []string{"facets", "facets 2", "facets keep_const_fields", "facets 1 max_values_per_field 3", "facets 10 max_value_len 2"} {
		s.add("metadata", key("sparse", i), "* | fields user,trace,extra.flag,hits,ms | "+op, false)
	}
	for i, op := range []string{
		"top", "top 2", "top (*)", "top 3 (app,*)", "top 3 (app*)", "top 0 by(app)", "top 3 ()", "top app with hits",
		"top app hits", "top app hits as", "top app rank as", "top app limit 2", "top app filter ar",
		"uniq", "uniq (*)", "uniq by ()", "uniq app*", "uniq app rank", "uniq app with", "uniq app with hits as n", "uniq app hits as n", "uniq app limit 2 with hits",
		"uniq by(app,zone) filter eu", "uniq app with hits filter ca", "uniq app limit -1", "field_names limit 2", "field_names as",
		"field_names as name filter app", "field_values", "field_values by app", "field_values app,zone", "field_values app as n", "field_values app hits as n",
		"field_values app limit 3 filter ca", "field_values app filter", "field_values app filter ar filter t", "field_values app*",
		"facets 0", "facets max_value_len 0", "facets max_values_per_field 0", "facets limit 3", "facets invalid",
	} {
		s.reject("invalid-distribution", key("syntax", i), "* | "+op)
	}
}
