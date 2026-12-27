package language_test

import (
	"slices"
	"strconv"
	"strings"
	"testing"
)

// A facet can have more equally frequent values than it has slots.
// Compare the full population exactly first. Then require each returned
// value to have its true frequency, appear once, and hold the right rank.
func checkFacets(t *testing.T, pair [2]backend, i item) {
	t.Helper()
	prefix, args, _ := strings.Cut(i.query, " | facets")
	fields := strings.Fields(args)
	n := 10
	if len(fields) > 0 {
		if parsed, err := strconv.Atoi(fields[0]); err == nil {
			n = parsed
			fields = fields[1:]
		}
	}
	full := item{endpoint: "query", query: prefix + " | facets 100 " + strings.Join(fields, " ")}
	if want, got := full.result(t, pair[0]), full.result(t, pair[1]); want != got {
		t.Fatalf("full facets differ for %s\nVictoriaLogs: %s\nOpen VLogs: %s", i.query, want, got)
	}
	available := map[string]map[string]int{}
	ranked := map[string][]int{}
	for _, v := range rows(t, full.read(t, pair[0])) {
		k, label := v["field_name"], v["field_value"]
		hits, err := strconv.Atoi(v["hits"])
		if err != nil || hits <= 0 || k == "" || label == "" {
			t.Fatalf("invalid reference facet %v", v)
		}
		if available[k] == nil {
			available[k] = map[string]int{}
		}
		available[k][label] = hits
		ranked[k] = append(ranked[k], hits)
	}
	for _, counts := range ranked {
		slices.Sort(counts)
		slices.Reverse(counts)
	}
	for _, s := range pair {
		used := map[[2]string]bool{}
		count := map[string]int{}
		for _, v := range rows(t, i.read(t, s)) {
			k, label := v["field_name"], v["field_value"]
			key := [2]string{k, label}
			hits := available[k][label]
			rank := count[k]
			if len(v) != 3 || used[key] || hits == 0 || v["hits"] != strconv.Itoa(hits) || rank >= min(n, len(ranked[k])) || ranked[k][rank] != hits {
				t.Fatalf("%s %s incorrect facet at rank %d: %v", s.name, i.query, rank+1, v)
			}
			count[k]++
			used[key] = true
		}
		for k, values := range ranked {
			if count[k] != min(n, len(values)) {
				t.Errorf("%s %s got %d facets for %s", s.name, i.query, count[k], k)
			}
		}
	}
}
