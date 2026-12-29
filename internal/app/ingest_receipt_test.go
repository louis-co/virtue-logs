package app

import (
	"strings"
	"testing"
)

func TestJSONLineReceipt(t *testing.T) {
	const (
		old    = `{"_time":"2001-01-01T00:00:00Z"}` + "\n"
		future = `{"_time":"2100-01-01T00:00:00Z"}` + "\n"
		good   = `{"_msg":"keep"}` + "\n"
	)
	for _, tc := range []struct {
		name, query, body, ingested, skipped string
		rows                                 int
		code                                 int
	}{
		{"single", "", old, "0", "1", 0, 200},
		{"packed", "", good + old + future + good, "2", "2", 2, 200},
		{"ordinary", "?extra_fields=source=test", old + good + future, "1", "2", 1, 200},
		{"malformed", "", good + "{broken\n" + good + "{secret\n", "2", "2", 2, 200},
		{"invalid only", "", "{broken\n", "0", "1", 0, 400},
		{"multiple flushes", "", old + strings.Repeat(good, 1023) + "{broken\n" + good + future, "1024", "3", 1024, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := database(t, Config{})
			w := request{method: "POST", path: lineURL + tc.query, body: tc.body}.call(t, a, tc.code)
			if tc.name == "malformed" && w.Header().Get("X-Open-VLogs-First-Invalid") != "line 2: invalid record" {
				t.Fatal(w.Header())
			}
			if got := strings.Count(get(t, a, queryURL+"*"), "\n"); got != tc.rows {
				t.Fatalf("read back %d rows, want %d", got, tc.rows)
			}
			if w.Header().Get("X-Open-VLogs-Ingested") != tc.ingested || w.Header().Get("X-Open-VLogs-Skipped") != tc.skipped {
				t.Fatalf("headers %v, want %s ingested and %s skipped", w.Header(), tc.ingested, tc.skipped)
			}
		})
	}
}
