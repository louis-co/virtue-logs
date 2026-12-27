package migrate

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

const (
	replayVector = `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"errors","service":"checkout","region":"west"},"value":[1780315200.000000001,"9007199254740993"]}]}}`
	replayMatrix = `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"events"},"values":[[1,"12.0"],[2,"3"]]}]}}`
	replayHits   = `{"hits":[{"fields":{"service":"checkout"},"timestamps":["2026-06-01T12:00:00Z"],"values":[9007199254740993],"total":9007199254740993}]}`
)

func TestReplayComparison(t *testing.T) {
	const a = "{\"level\":\"error\",\"id\":\"1\"}\n"
	const b = "{\"level\":\"info\"}\n"
	const c = "{\"id\":\"1\",\"level\":\"error\"}\n"
	for _, tc := range []struct {
		api, left, right string
		ordered, equal   bool
	}{
		{"query", a + b, b + c, false, true},
		{"query", a + b, b + c, true, false},
		{"query", a + a + b, b + b + c, false, false},
		{"query", a, strings.Replace(a, "1", "1.0", 1), false, false},
		{"query", "", "", false, true},
		{"hits", replayHits, strings.ReplaceAll(replayHits, "993", "992"), false, false},
		{"hits", replayHits, strings.Replace(replayHits, "00Z", "00.000Z", 1), false, true},
		{"stats_query", replayVector, strings.Replace(replayVector, "993", "992", 1), false, false},
		{"stats_query", replayVector, strings.Replace(replayVector, "993", "993.0", 1), false, true},
		{"stats_query", replayVector, strings.Replace(replayVector, "west", "east", 1), false, false},
		{"stats_query", replayVector, strings.Replace(replayVector, "errors", "events", 1), false, false},
		{"stats_query", replayVector, strings.Replace(replayVector, "000000001", "000000002", 1), false, false},
		{"stats_query_range", replayMatrix, strings.Replace(replayMatrix, "12.0", "1.2e1", 1), true, true},
		{"stats_query_range", replayMatrix, strings.Replace(replayMatrix, `[1,"12.0"],[2,"3"]`, `[2,"3"],[1,"12.0"]`, 1), false, false},
		{"stats_query_range", replayMatrix, strings.Replace(replayMatrix, `[2,"3"]`, `[2,"3"],[2,"3"]`, 1), false, false},
	} {
		r := replayRequest{api: tc.api, ordered: tc.ordered}
		left, err := r.results(t.Context(), []byte(tc.left))
		if err != nil {
			t.Fatal(err)
		}
		right, err := r.results(t.Context(), []byte(tc.right))
		if err != nil || slices.Equal(left, right) != tc.equal {
			t.Errorf("%s: comparison failed: %v, %v %v", tc.api, err, left, right)
		}
	}
}

func TestReplayBadResults(t *testing.T) {
	for api, invalid := range map[string][]string{
		"query":             {`{"k":"v"}`, "[]\n", "null\n", "{}{}\n", "{\"a\":1}\n", "{\"x\":\"\\ud800\"}\n", "{\"k\":\"x\",\"\\u006b\":\"y\"}\n", "{\"x\":\"\xff\"}\n", strings.Repeat("{}\n", 10001)},
		"hits":              {`{"hits":null}`, replayHits + "{}", strings.Replace(replayHits, "993", "992", 1), strings.Replace(replayHits, "2026", "invalid", 1), strings.Replace(replayHits, `"values"`, `"wrong"`, 1)},
		"stats_query":       {replayMatrix, strings.Replace(replayVector, "success", "error", 1), strings.Replace(replayVector, `"west"`, `"west","region":"east"`, 1), strings.Replace(replayVector, "9007199254740993", "1e999999999", 1), strings.Replace(replayVector, "__name__", "other", 1), strings.Replace(replayVector, `"checkout"`, "null", 1), strings.Replace(replayVector, `"data"`, `"isPartial":true,"data"`, 1)},
		"stats_query_range": {replayVector, strings.Replace(replayMatrix, `[1,"12.0"]`, `[1,"1",2]`, 1), strings.Replace(replayMatrix, `"12.0"`, `12.0`, 1)},
	} {
		for _, bad := range invalid {
			if _, err := (replayRequest{api: api}).results(t.Context(), []byte(bad)); err == nil {
				t.Errorf("accepted %s: %.100s", api, bad)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (replayRequest{api: "hits"}).results(ctx, []byte(replayHits)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestReplayDecimals(t *testing.T) {
	for raw, want := range map[string]string{
		"0": "0", "-0.00e+32": "0", "100": "1e2", "-10.0020e-10": "-10002e-13",
		"1.20": "12e-1", "12e-1": "12e-1", "1e+999": "1e999",
		"1e1000": "", "1/2": "", "1_000": "", strings.Repeat("1", 129): "",
	} {
		if got := replayDecimal(raw); got != want {
			t.Errorf("%q -> %q, want %q", raw, got, want)
		}
	}
}
