package operations_test

import (
	"fmt"
	"strings"
	"testing"
)

// Both processes run the same requests and assertions. Use completed requests
// as a barrier because the release can cache /metrics across POSTs.
func (e engine) ingestionMetrics(t *testing.T) {
	flags := []string{"-insert.maxFieldsPerLine=3", "-retentionPeriod=2d", "-futureRetention=1d"}
	const (
		jsonline = "/insert/jsonline"
		good     = `{"_msg":"kept"}`
		wide     = `{"_msg":"wide","a":1,"b":2,"c":3}`
		bulk     = "/insert/elasticsearch/_bulk"
		loki     = "/insert/loki/api/v1/push"
		push     = `{"streams":[{"stream":{"job":"test","a":"a","b":"b","c":"c"},"values":[["0","one"],["0","two"]]}]}`
	)
	if !e.reference {
		t.Run("DefaultReject", func(t *testing.T) {
			s := e.start(t, t.TempDir(), flags...)
			for _, tc := range []struct{ path, body string }{
				{jsonline, wide}, {bulk, "{\"index\":{}}\n" + wide + "\n"}, {loki, push},
			} {
				s.call(t, "POST", tc.path, primary, "application/json", []byte(tc.body), 400)
			}
			m := s.metric(t)
			// Bulk and Loki stop on the first rejected entry.
			if m.sum("vl_rows_ingested_total") != 0 || m.sum("vl_rows_dropped_total") != 3 ||
				m.sum("vl_rows_dropped_total", `reason="too_many_fields"`) != 3 ||
				m.sum("vl_http_errors_total") != 3 {
				t.Fatal("field-limit rejections must each count once, without ingestion")
			}
		})
		flags = append(flags, "-insert.dropExcessFields")
	}
	s := e.start(t, t.TempDir(), flags...)
	const path = `path="/insert/jsonline"`
	const private = "private-synthetic-value"
	statusErrors := 0
	for i, tc := range []struct {
		name, body                                  string
		code, errors, ingested, old, future, excess int // cumulative counters
	}{
		{"normal", good, 200, 0, 1, 0, 0, 0},
		{"mixed", "!\n" + good + "\n{\n", 200, 2, 2, 0, 0, 0},
		{"invalid", "!\n{\n" + `{"_time":"bad"}`, 400, 5, 2, 0, 0, 0},
		{"expired", `{"_msg":"expired","_time":"2000-01-01T00:00:00Z"}`, 200, 5, 3, 1, 0, 0},
		{"future", `{"_msg":"future","_time":"2099-01-01T00:00:00Z"}`, 200, 5, 4, 1, 1, 0},
		{"wide", wide, 200, 5, 5, 1, 1, 1},
		{"wide-mixed", wide + "\n!\n" + good + "\n" + wide, 200, 6, 8, 1, 1, 3},
	} {
		s.call(t, "POST", jsonline+"?_stream_fields="+private, primary, "application/stream+json", []byte(tc.body), tc.code)
		if tc.code >= 400 {
			statusErrors++
		}
		var m samples
		poll(t, tc.name, func() bool {
			m = s.metric(t)
			return m.sum("vl_http_requests_total", path) == i+1
		})
		if strings.Contains(string(m), private) {
			t.Fatal("request parameter appeared in metrics")
		}
		for _, expected := range []struct {
			key   string
			value int
		}{
			{`vl_http_errors_total{path="/insert/jsonline"}`, tc.errors},
			{`vl_rows_ingested_total{type="jsonline"}`, tc.ingested},
			{`vl_rows_dropped_total{reason="too_small_timestamp"}`, tc.old},
			{`vl_rows_dropped_total{reason="too_big_timestamp"}`, tc.future},
			{`vl_rows_dropped_total{reason="too_many_fields"}`, tc.excess},
		} {
			want := fmt.Sprintf("\n%s %d\n", expected.key, expected.value)
			if !strings.Contains(string(m), want) || strings.Count(string(m), "\n"+expected.key+" ") != 1 {
				t.Fatalf("%s: expected one exact %s = %d", tc.name, expected.key, expected.value)
			}
		}
		drops := tc.old + tc.future + tc.excess
		if !e.reference {
			drops += tc.errors // Open VLogs also exposes invalid input by protocol.
			if m.sum("vl_rows_dropped_total", `reason="invalid"`, `type="jsonline"`) != tc.errors ||
				m.sum("open_vlogs_http_status_errors_total", path) != statusErrors {
				t.Fatalf("%s: unexpected native counters", tc.name)
			}
		}
		if m.sum("vl_rows_dropped_total") != drops || m.sum("vl_http_errors_total", path) != tc.errors {
			t.Fatalf("%s: duplicate or missing drops or errors", tc.name)
		}
		t.Logf("%s HTTP %d, cumulative errors=%d ingested=%d expired=%d future=%d excess=%d", tc.name, tc.code, tc.errors, tc.ingested, tc.old, tc.future, tc.excess)
	}
	s.call(t, "POST", bulk, primary, "application/x-ndjson", []byte("{\"index\":{}}\n"+wide+"\n"), 200)
	poll(t, "one bulk field drop", func() bool {
		m := s.metric(t)
		return m.sum("vl_rows_dropped_total", `reason="too_many_fields"`) == 4 &&
			m.sum("vl_rows_ingested_total") == 9 && m.sum("vl_http_errors_total") == 6
	})
	s.call(t, "POST", loki, primary, "application/json", []byte(push), 204)
	poll(t, "two Loki field drops", func() bool {
		m := s.metric(t)
		return m.sum("vl_rows_dropped_total", `reason="too_many_fields"`) == 6 &&
			m.sum("vl_rows_ingested_total") == 11 && m.sum("vl_http_errors_total") == 6
	})
	s.post(t, "force_flush")
	got := s.query(t, primary, "*")
	if len(got) != 3 {
		t.Fatalf("stored %d rows, expected only three valid rows", len(got))
	}
	for _, row := range got {
		if row["_msg"] != "kept" {
			t.Fatal("unexpected dropped row in query")
		}
	}
}
