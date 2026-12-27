package translate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

type example struct{ input, key, want string }

var sqlExamples = []example{
	{`SELECT * FROM logs`, "id", "a,b,c,d,e"},
	{`SELECT id, message FROM logs WHERE level='error' AND (app = 'cart' OR app='worker')`, "id", "a,b"},
	{`SELECT id FROM logs WHERE message LIKE '%timeout%'`, "id", "a,b"},
	{`SELECT id FROM logs WHERE message ILIKE 'PAYMENT TIMEOUT_'`, "id", "b"},
	{`SELECT id FROM logs WHERE level NOT IN ('error','info')`, "id", "c"},
	{`SELECT id FROM logs WHERE level IN ('warn','error') AND ms BETWEEN 20 AND 80`, "id", "a,c"},
	{`SELECT id FROM logs WHERE level <> 'error' ORDER BY ms DESC LIMIT 1 OFFSET 1;`, "id", "d"},
	{`SELECT DISTINCT app FROM logs ORDER BY app`, "app", "cart,worker"},
	{`SELECT id FROM logs WHERE app IN (SELECT app FROM logs WHERE level='warn')`, "id", "c,e"},
	{`SELECT id FROM logs WHERE optional IS NULL`, "id", "a,b,c,d"},
	{`SELECT id FROM logs WHERE optional IS NOT NULL`, "id", "e"},
	{`SELECT id FROM logs WHERE message REGEXP 'queued$'`, "id", "c"},
	{`SELECT id FROM logs WHERE timestamp >= NOW() - INTERVAL '1 hour' AND timestamp < CURRENT_TIMESTAMP`, "id", "a,b,c,d,e"},
	{`SELECT id FROM logs WHERE timestamp > '2000-01-01T00:00:00Z' AND timestamp < '2099-12-31'`, "id", "a,b,c,d,e"},
	{`SELECT id FROM logs WHERE message = 'it''s a payment timeout'`, "id", "a"},
	{`SELECT id FROM logs WHERE id='a' UNION ALL SELECT id FROM logs WHERE id='e'`, "id", "a,e"},
	{`SELECT app AS application FROM logs WHERE id = 'a'`, "application", "cart"},
	{`SELECT ms + 10 AS total FROM logs WHERE id = 'a'`, "total", "30"},
	{`SELECT CONCAT('zone:', zone, '/', app) AS name FROM logs WHERE id='e'`, "name", "zone:west/worker"},
	{`SELECT COUNT(*) FROM logs`, "count", "5"},
	{`SELECT COUNT(DISTINCT app) AS apps FROM logs`, "apps", "2"},
	{`SELECT COUNT(optional) AS present FROM logs`, "present", "1"},
	{`SELECT COUNT(*) FILTER (WHERE level='error') AS errors FROM logs`, "errors", "2"},
	{`SELECT count_if(level='error') AS errors FROM logs`, "errors", "2"},
	{`SELECT app, COUNT(*) hits FROM logs GROUP BY app ORDER BY hits DESC LIMIT 1`, "app", "cart"},
	{`SELECT app, COUNT(*) hits FROM logs GROUP BY 1 HAVING COUNT(*) > 2`, "hits", "3"},
	{`SELECT app, sum(ms) total FROM logs GROUP BY app HAVING total>100`, "app", "cart"},
	{`SELECT app, avg(ms) AS mean FROM logs GROUP BY app ORDER BY 2 DESC LIMIT 1`, "mean", "60"},
	{`SELECT date_trunc('minute', timestamp) AS minute, count(*) AS hits FROM logs GROUP BY minute`, "hits", "5"},
	{`SELECT time_bucket('5 minutes', _time) AS t, app, count(*) AS hits FROM logs GROUP BY 1,2`, "hits", "2,3"},
	{`SELECT quantile(0.95,ms) AS p95 FROM logs`, "p95", "120"},
	{`SELECT quantile(9.5e-1,ms) AS p95 FROM logs`, "p95", "120"},
	{`SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY ms) AS p95 FROM logs`, "p95", "120"},
	{`SELECT histogram(ms) AS distribution FROM logs`, "distribution", "@histogram"},
	{`SELECT id FROM logs WHERE NOT (level='error' OR level='info')`, "id", "c"},
	{`SELECT COUNT(1) AS present FROM logs WHERE level="error"`, "present", "2"},
	{`SELECT id FROM logs WHERE ms NOT BETWEEN 15 AND 100`, "id", "b,e"},
	{`SELECT id FROM logs WHERE message NOT LIKE '%timeout%'`, "id", "c,d,e"},
	{`SELECT id FROM logs WHERE ms>=-1 AND ms<=1e2`, "id", "a,c,d,e"},
	{`SELECT app FROM logs GROUP BY app`, "app", "cart,worker"},
	{`SELECT app AS service, COUNT(*) AS requests FROM logs GROUP BY service ORDER BY requests DESC LIMIT 1`, "service", "cart"},
	{`SELECT date_trunc('hour', timestamp) AS period, COUNT(*) AS events FROM logs GROUP BY date_trunc('hour', timestamp)`, "events", "5"},
	{`SELECT id FROM logs WHERE timestamp BETWEEN CURRENT_TIMESTAMP - INTERVAL 1 HOUR AND NOW()`, "id", "a,b,c,d,e"},
	{`SELECT id FROM logs WHERE timestamp NOT BETWEEN '2001-01-01' AND '2001-02-01'`, "id", "a,b,c,d,e"},
	{`SELECT id FROM logs WHERE timestamp >= now() - INTERVAL '1' HOUR`, "id", "a,b,c,d,e"},
}
var logExamples = []example{
	{`{app="cart",zone="east"} |= "timeout"`, "id", "a,b"},
	{`{app="cart"} |= "timeout" != "timeouts"`, "id", "a"},
	{`{app=~"cart|worker",zone!="west"} |~ "timeout[s]?$"`, "id", "a,b"},
	{`{app="cart"} !~ "timeouts?"`, "id", "d"},
	{`{app="worker"} |> "<_> queued"`, "id", "c"},
	{`{app="cart"} | level="error" and ms>=20 and ms<100`, "id", "a"},
	{`{app="cart"} | level=~"error|warn" or ms>100`, "id", "a,b"},
	{`{app="cart"} | level="error" or ms>10 and ms<100`, "id", "a,d"},
	{`{app="cart"} | level="error" or (ms>10 and ms<100)`, "id", "a,b,d"},
	{`{app="cart"} | level="error" ms<100`, "id", "a"},
	{`{app="cart"} | level="error",ms<100`, "id", "a"},
	{`{app="worker"} | client = ip("10.0.0.0/8")`, "id", "e"},
	{`{app="cart"} | json | nested.code=503`, "id", "d"},
	{`{app="cart"} | json response="nested.code" | response>=500`, "response", "503"},
	{`{app="worker"} | logfmt | latency>=1s`, "id", "e"},
	{`{app="worker"} | pattern "status=<status> latency=<latency>" | status="500"`, "latency", "2s"},
	{`{app="worker"} | regexp "status=(?P<code>[0-9]+)" | code="500"`, "id", "e"},
	{`{app="worker"} |= "retry" | line_format "{{.app}} {{ .id }}"`, "_msg", "worker c"},
	{`{app="worker"} |= "retry" | label_format name="{{.app}}-{{.zone}}"`, "name", "worker-west"},
	{`{app="worker"} |= "retry" | label_format source=app`, "source", "worker"},
	{`{app="worker"} |= "retry" | keep id,zone`, "id", "c"},
	{`{app="worker"} |= "retry" | drop zone`, "id", "c"},
	{`count_over_time({app=~".+"}[5m])`, "value", "2,3"},
	{`count_over_time({app="cart"}[5m] offset 1s)`, "value", "3"},
	{`sum(count_over_time({app=~".+"}[5m]))`, "value", "5"},
	{`sum by(app) (count_over_time({app=~".+"} |= "timeout" [5m]))`, "value", "2"},
	{`sum(count_over_time({app=~".+"}[5m])) by (zone)`, "value", "2,3"},
	{`topk(1, sum by(app) (count_over_time({app=~".+"}[5m])))`, "app", "cart"},
	{`bottomk(1, count_over_time({app=~".+"}[5m]))`, "value", "2"},
	{`count(count_over_time({app=~".+"}[5m]))`, "value", "2"},
	{`max(count_over_time({app=~".+"}[5m]))`, "value", "3"},
	{`avg_over_time({app="cart"} | unwrap ms [5m]) by (app)`, "value", "60"},
	{`max_over_time({app="worker"} | logfmt | unwrap duration_seconds(latency) [5m]) by (app)`, "value", "2"},
	{`quantile_over_time(0.95, {app="cart"} | unwrap ms [5m])`, "value", "120"},
	{`quantile_over_time(.0, {app="cart"} | unwrap ms [5m])`, "value", "20"},
	{`quantile_over_time(.5, {app="cart"} | unwrap ms [5m])`, "value", "40"},
	{`sum(rate({app="cart"}[5m]))`, "value", "0.01"},
	{`sum(count_over_time({app="cart"}[5m])) * 2 > 4`, "value", "6"},
	{`first_over_time({app="cart"} | unwrap ms [5m])`, "value", "20"},
	{`last_over_time({app="cart"} | unwrap ms [5m])`, "value", "40"},
	{`bytes_over_time({app="worker"} |= "retry" [5m])`, "value", "12"},
	{`bytes_rate({app="worker"} |= "retry" [5m])`, "value", "0.04"},
	{`{app="cart"} |= "timeout" or "nested"`, "id", "a,b,d"},
	{`{app="cart"} != "timeout" or "nested"`, "id", ""},
	{`{app="cart"} !> "<_>timeout<_>"`, "id", "d"},
	{`{app="cart"} | client != ip("192.0.2.1-192.0.2.4")`, "id", "d"},
	{`{app="cart"} | client = ip("192.0.2.2")`, "id", "b"},
	{`{app="cart"} | level!~"err|info"`, "id", "a,b"},
	{`{app="cart"} | level="info" | json code="nested.code" | line_format "{{.code}}"`, "_msg", "503"},
	{`{app="worker"} |= "retry" | line_format "{{__line__}}!"`, "_msg", "retry queued!"},
	{`{app="worker"} | drop level="warn"`, "id", "c,e"},
	{`max_over_time({app="worker"} | logfmt | unwrap duration_seconds(latency) | __error__="" [5m])`, "value", "2"},
	{`sum by (zone) (sum_over_time({app=~".+"} | unwrap ms [5m]))`, "value", "180,90"},
	{`max by (zone) (avg_over_time({app=~".+"} | unwrap ms [5m]))`, "value", "45,60"},
	{`(count_over_time({app="cart"}[5m])) > 2`, "value", "3"},
}

func TestTranslatedQueries(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	mux := http.NewServeMux()
	(&ingest.Server{Write: db.Write}).RegisterJSON(mux)
	(&search.Server{Source: db}).Register(mux)
	local := httptest.NewServer(mux)
	t.Cleanup(local.Close)
	checkExamples(t, local.URL, local.Client(), false)
}
func TestReferenceQueries(t *testing.T) {
	u, c := testoracle.Start(t)
	checkExamples(t, u, c, true)
}

func checkExamples(t *testing.T, base string, c *http.Client, flush bool) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	var events strings.Builder
	for i, input := range []struct {
		app, zone, level, message, ip string
		ms                            int
	}{
		{"cart", "east", "error", "it's a payment timeout", "192.0.2.1", 20},
		{"cart", "east", "error", "payment timeouts", "192.0.2.2", 120},
		{"worker", "west", "warn", "retry queued", "192.0.2.3", 80},
		{"cart", "east", "info", `{"nested":{"code":503}}`, "10.0.0.4", 40},
		{"worker", "west", "info", "status=500 latency=2s", "10.0.0.5", 10},
	} {
		row := map[string]any{"id": string(rune('a' + i)), "app": input.app, "zone": input.zone, "level": input.level, "_time": now.Add(time.Duration(i) * time.Second).Format(time.RFC3339), "_msg": input.message, "client": input.ip, "ms": input.ms}
		if i == 4 {
			row["optional"] = "ok"
		}
		if err := json.NewEncoder(&events).Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	post := func(t *testing.T, path, body string) []byte {
		ct := "application/x-www-form-urlencoded"
		if strings.HasPrefix(path, "/insert/") {
			ct = "application/x-ndjson"
		}
		resp, err := c.Post(base+path, ct, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil || resp.StatusCode != 200 {
			t.Fatalf("HTTP %d: %s %v", resp.StatusCode, data, err)
		}
		return data
	}
	post(t, "/insert/jsonline?_stream_fields=app,zone", events.String())
	if flush {
		post(t, "/internal/force_flush", "")
	}
	for lang, examples := range map[string][]example{"sql": sqlExamples, "logql": logExamples} {
		for i, test := range examples {
			t.Run(fmt.Sprintf("%s-%02d", lang, i), func(t *testing.T) {
				result, err := Convert(lang, test.input)
				if err != nil {
					t.Fatalf("%s: %v", test.input, err)
				}
				t.Logf("%s -> %s", test.input, result.Query)
				data := post(t, "/select/logsql/query", url.Values{"query": {result.Query}}.Encode())
				dec := json.NewDecoder(bytes.NewReader(data))
				var got []string
				for dec.More() {
					var row map[string]string
					if err := dec.Decode(&row); err != nil {
						t.Fatal(err)
					}
					val, ok := row[test.key]
					if !ok {
						t.Fatalf("missing %s in %v", test.key, row)
					}
					if test.want == "@histogram" {
						var bins []struct{ Hits json.Number }
						if json.Unmarshal([]byte(val), &bins) != nil {
							t.Fatalf("bad histogram: %s", val)
						}
						var n int
						for _, bin := range bins {
							hits, _ := strconv.Atoi(string(bin.Hits))
							n += hits
						}
						if n != 5 {
							t.Fatalf("expected 5 histogram observations, got %s", val)
						}
						val = "@histogram"
					}
					got = append(got, val)
				}
				slices.Sort(got)
				if strings.Join(got, ",") != test.want {
					t.Fatalf("%s got %v, want %q", test.key, got, test.want)
				}
			})
		}
	}
}
