package language_test

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
)

func diagnosticCases(s *suite) {
	for n, q := range []string{
		"*", "id:=b", "id:=absent", "* | filter level:=error", "* | fields level | filter level:=error", "* | stats count() n",
		"* | join by (app) (level:=error | fields app,id)", "* | union (level:=error)", "* | union rows({id:x})",
		"app:=cart | where level:=error", "* | sample 1", "options(global_filter=(level:=error)) *",
	} {
		s.add("diagnostics", key("found", n), q+" | query_stats | fields RowsFound", true)
	}
	for n, q := range []string{
		"id:=b | blocks_count", "id:=b | blocks_count as n", "id:=absent | blocks_count",
		"id:=b | fields id | blocks_count", "* | stats count() n | block_stats", "* | stats count() n, sum(ms) total | block_stats",
		"* | generate_sequence 5 | block_stats", "* | generate_sequence 1 | block_stats",
		"* | sample 1 | fields id", "* | sample 1 | stats count() n",
	} {
		s.add("diagnostics", key("profile", n), q, false)
	}
	for j, n := range []int{1, 3, 17, 1024, 1025, 2049, 10000} {
		for i, tpl := range []string{
			"stats count() n", "head 3", "offset 1022 | head 3", "last 3 by (_msg)", "first 5 by (_msg) rank",
			"filter _msg:=2", "math _msg % 7 as rem | stats by(rem) count() n | sort by (rem)",
		} {
			s.add("sequence", fmt.Sprintf("%02d-%02d", j, i), fmt.Sprintf("* | generate_sequence %d | %s", n, tpl), true)
		}
	}
	for i, op := range []string{
		"query_stats abc", "block_stats as a", "blocks_count as", "blocks_count a b", "generate_sequence", "generate_sequence 0",
		"generate_sequence -1", "generate_sequence 100000001", "generate_sequence invalid", "stream_context before 1 time_window -5s",
	} {
		s.reject("invalid-diagnostics", key("syntax", i), "* | "+op)
	}
}

func counters(t *testing.T, s backend, row map[string]string, keys ...string) map[string]uint64 {
	t.Helper()
	values := make(map[string]uint64, len(keys))
	for _, k := range keys {
		n, err := strconv.ParseUint(row[k], 10, 64)
		if err != nil {
			t.Fatalf("%s invalid value for %s in %v", s.name, k, row)
		}
		values[k] = n
	}
	return values
}

// The two engines use different block layouts and encodings. Verify the public
// schema, consistency of the counters, and the exact matching row count.
func diagnosticChecks(t *testing.T, sources ...backend) {
	t.Helper()
	for n, tc := range []struct {
		q     string
		found uint64
	}{
		{"*", 12}, {"id:=b", 1}, {"id:=absent", 0}, {"* | fields app", 12}, {"level:=error | stats count() n", 3},
	} {
		t.Run(key("diagnostic-accounting/query", n), func(t *testing.T) {
			i := item{query: tc.q + " | query_stats"}
			for _, s := range sources {
				got := rows(t, i.read(t, s))
				if len(got) != 1 {
					t.Fatalf("%s expected one query profile: %v", s.name, got)
				}
				m := counters(t, s, got[0], "BytesReadColumnsHeaders", "BytesReadColumnsHeaderIndexes", "BytesReadBloomFilters",
					"BytesReadValues", "BytesReadTimestamps", "BytesReadBlockHeaders", "BytesReadTotal", "BlocksProcessed", "RowsProcessed",
					"RowsFound", "ValuesRead", "TimestampsRead", "BytesProcessedUncompressedValues", "QueryDurationNsecs")
				total := m["BytesReadColumnsHeaders"] + m["BytesReadColumnsHeaderIndexes"] + m["BytesReadBloomFilters"] + m["BytesReadValues"] + m["BytesReadTimestamps"] + m["BytesReadBlockHeaders"]
				if m["RowsFound"] != tc.found || m["RowsFound"] > m["RowsProcessed"] || total != m["BytesReadTotal"] {
					t.Errorf("%s inconsistent counters for %s: %v", s.name, tc.q, m)
				}
			}
		})
	}
	t.Run("diagnostic-accounting/blocks", func(t *testing.T) {
		i := item{query: "* | block_stats"}
		for _, s := range sources {
			got := rows(t, i.read(t, s))
			names := map[string]bool{}
			for _, r := range got {
				attrs := counters(t, s, r, "rows", "values_bytes", "bloom_bytes", "dict_items", "dict_bytes")
				if r["field"] == "" || r["type"] == "" || attrs["rows"] == 0 || attrs["dict_items"] > attrs["rows"] {
					t.Errorf("%s invalid block: %v", s.name, r)
				}
				names[r["field"]] = true
			}
			for _, name := range []string{"id", "level", "app", "_msg"} {
				if !names[name] {
					t.Errorf("%s missing physical field %s", s.name, name)
				}
			}
		}
	})
	t.Run("diagnostic-accounting/sample", func(t *testing.T) {
		i := item{query: "* | generate_sequence 20000 | sample 10 | stats count() n"}
		for _, s := range sources {
			got := rows(t, i.read(t, s))
			if len(got) != 1 {
				t.Fatalf("%s no sample: %v", s.name, got)
			}
			n := counters(t, s, got[0], "n")["n"]
			// A deliberately broad interval for 20k independent draws.
			if n < 1000 || n > 3000 {
				t.Errorf("%s sample size %d", s.name, n)
			}
		}
	})
	for _, op := range []string{"uniq by (app) with hits", "field_values app"} {
		for n := 1; n <= 2; n++ {
			t.Run(key("limited-groups/"+op, n), func(t *testing.T) {
				i := item{query: fmt.Sprintf("* | %s limit %d", op, n)}
				for _, s := range sources {
					got := rows(t, i.read(t, s))
					if len(got) != n {
						t.Fatalf("%s %s expected %d groups, got %v", s.name, op, n, got)
					}
					seen := map[string]bool{}
					for _, r := range got {
						if len(r) != 2 || seen[r["app"]] || !slices.Contains([]string{"cart", "queue", "worker"}, r["app"]) || r["hits"] != "0" {
							t.Errorf("%s invalid capped groups: %v", s.name, got)
						}
						seen[r["app"]] = true
					}
				}
			})
		}
	}
}
