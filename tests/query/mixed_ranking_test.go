package query_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Use stable, distinct ranks here. Some mixtures (e.g. "-", "-1", "0")
// have no permutation-independent order in the release. Exercise those
// locally in TestRankingTransitive instead.
func TestMixedRankingOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	ref, got := server{"VictoriaLogs", base, client}, local(t)
	cases := []struct {
		name   string
		values []string
	}{
		{"review", []string{"2026-06-01T12:00:00Z", "2026-06-01", "10.0.0.1", "10.0.0.1:8080", "100", "3000", "Inf", "abc"}},
		{"ports", []string{"10.0.0.2:80", "10.0.0.1:8080", "10.0.0.2", "10.0.0.1", "10.0.0.1:443", "10.12.0.1", "10.2.0.1"}},
		{"hosts", []string{"10.0.0.1", "10.0.0.1:80", "100", "2001:db8::1", "2001:db8::2", "Inf", "[2001:db8::1]:80", "host:80", "host:443"}},
		{"dates", []string{"2026-06-02", "2026-06-01T00:00:00.1Z", "2026-06-01", "2026-01-01T00:00:00Z", "2026-06-01T00:00:00Z", "2026", "2027"}},
		{"decimals", []string{"1.5abc", "1.2abc", "1.10abc", "1.1", "1.5", "1.9", "1abc", "1-abc", "1.2.3.4", "1:80", "2"}},
		{"signs", []string{"0", "10", "-", "+", "Inf", "NaN", "abc"}},
		{"signed", []string{"-10", "+5", "1.25", "-1.25", "0", "-Inf", "Inf", "host10", "host2"}},
	}
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	var series []string
	for _, tc := range cases {
		for _, name := range []string{tc.name, tc.name + "_reverse"} {
			series = append(series, name)
			values := tc.values
			if name != tc.name {
				values = slices.Clone(values)
				slices.Reverse(values)
			}
			for i, x := range values {
				if err := enc.Encode(map[string]string{
					"_time": fmt.Sprintf("2026-06-01T12:00:01.%09dZ", i), "_msg": "sample",
					"series": name, "x": x, "id": "r" + strconv.Itoa(i),
				}); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for _, s := range []server{ref, got} {
		s.write(t, "/insert/jsonline?_stream_fields=series", primary, body.String())
		s.write(t, "/internal/force_flush", tenant{}, "")
	}
	for _, name := range series {
		for _, tc := range []struct{ op, metrics string }{
			{"ranks", "min(x) lo, max(x) hi, field_min(x,id) flo, field_max(x,id) fhi, median(x) med, uniq_values(x) uq"},
			{"objects", "json_values(id,x) sort by (x asc,id asc) j"},
			{"bounded", "uniq_values(x) limit 3 uq, json_values(id,x) sort by (x asc,id asc) limit 3 lo, json_values(id,x) sort by (x desc,id asc) limit 3 hi"},
		} {
			t.Run(name+"/"+tc.op, func(t *testing.T) {
				p := probe{endpoint: "query", query: "series:=" + name + " | stats " + tc.metrics}
				want := p.observe(t, ref)
				if actual := p.observe(t, got); actual != want {
					t.Errorf("%s\nVictoriaLogs: %s\nOpen VLogs: %s", p.query, want, actual)
				}
			})
		}
	}
}
