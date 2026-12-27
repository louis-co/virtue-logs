package search

import (
	"encoding/json"
	"net/url"
	"strings"
	"testing"
)

func TestAdditionalPipesScope(t *testing.T) {
	f := setup(t)
	req := Request{
		Tenant: customer, Now: fixed, Query: "*",
		Policy:      []string{"secret:=private ms:>10"},
		Hidden:      []string{"secret", "zone"},
		Extra:       []string{"app:cart or app:mail | level:error or level:warn", "trace:t1"},
		ExtraStream: []string{`{app="cart"} | filter level:error`},
	}
	check := func(req Request, want string) {
		t.Helper()
		plan, err := Compile(t.Context(), f.db, req)
		if err != nil {
			t.Fatal(err)
		}
		result, err := plan.Collect()
		if err != nil {
			t.Fatal(err)
		}
		if want == "" && len(result.Rows) == 0 {
			return
		}
		if len(result.Rows) != 1 || result.Rows[0].Fields["_msg"] != want {
			t.Fatalf("want %q, got %v", want, result.Rows)
		}
		fields := result.Rows[0].Fields
		if fields["secret"] != "" || fields["zone"] != "" || fields["_stream"] != `{app="cart"}` {
			t.Fatalf("incorrect redaction: %v", fields)
		}
	}
	check(req, "payment error order 81")
	req.Extra = []string{"* | secret:private"}
	check(req, "")
	req.Extra = []string{`* | {zone="eu"}`}
	check(req, "")
	// Neither a policy-excluded cart row nor an otherwise visible mail
	// row outside the stream constraint may supply a trace to a lookup.
	req.ExtraStream = []string{`{app="cart"} | filter *`}
	for _, lookup := range []string{"ms:=5", "app:mail"} {
		req.Extra = []string{"level:error | trace:in(" + lookup + " | fields trace)"}
		check(req, "")
	}
	req.Extra = []string{"* | filter level:info"}
	check(req, "")
	req.Policy = []string{"* | filter level:info"}
	if _, err := Compile(t.Context(), f.db, req); err == nil {
		t.Fatal("HTTP pipe syntax enabled in policy")
	}
	if got := f.query(t, "* | fields _msg", "extra_filters", "* | filter another"); got != "" {
		t.Fatalf("other tenant visible: %s", got)
	}
}

func TestAdditionalPipesRawTime(t *testing.T) {
	f := setup(t)
	const window = "_time:[2026-06-01T12:00:15Z,2026-06-01T12:00:16Z)"
	for _, extra := range []string{window, "* | filter " + window} {
		w := f.request(t, "stats_query", url.Values{
			"query":         {"options(time_offset=10s) * | stats count() n"},
			"extra_filters": {extra}, "time": {"2026-06-01T12:01:00Z"},
		})
		var result struct {
			Data struct{ Result []seriesResult }
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Data.Result) != 1 ||
			result.Data.Result[0].Value == nil || result.Data.Result[0].Value[1] != "1" {
			t.Errorf("%s: %d %s", extra, w.Code, w.Body.String())
		}
	}
	if got := f.query(t, "* | fields _msg", "time", "2026-06-01T12:00:20Z", "extra_filters", "app:cart | _time:40s"); len(lines(got)) != 1 || !strings.Contains(got, "upstream error") {
		t.Fatalf("extra pipe lost the request clock: %s", got)
	}
}

func TestAdditionalPipesValidation(t *testing.T) {
	f := setup(t)
	for _, key := range []string{"extra_filters", "extra_stream_filters"} {
		for _, extra := range []string{
			"| level:error", "* |", "* || level:error", "* | where", "* | filter (level:error",
			"* | level:error | fields _msg", "* | limit 1 | filter *", "* | sort by (_time)",
			"* | stats count()", "* | count()", "* | math 1 as n", "* | union (*)",
			"* | options(ignore_global_time_filter=true) *", "* | level:error # comment\n | drop app",
			`{"app":"cart"} | filter *`, `* | filter "unclosed`, "* | filter *; | fields id",
			"* | filter level:error) or (app:mail", "*" + strings.Repeat(" | *", 256),
		} {
			w := f.request(t, "query", url.Values{"query": {"*"}, key: {extra}, "ignore_pipes": {"1"}})
			if w.Code != 400 || strings.Contains(w.Body.String(), "payment error") {
				t.Errorf("%s=%.80s: %d %s", key, extra, w.Code, w.Body.String())
			}
		}
	}
}
