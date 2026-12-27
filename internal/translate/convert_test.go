package translate

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestExactQueriesAndWarnings(t *testing.T) {
	for _, tc := range []struct{ lang, input, want, warning string }{
		{"SQL", `SELECT * FROM logs;`, "*", "tenant"},
		{"sql", `SELECT timestamp, message FROM events WHERE app='checkout' AND ms>=10 ORDER BY timestamp DESC LIMIT 25`, `app:="checkout" AND ms:>=10 | sort by (_time desc) | limit 25 | fields _time, _msg`, "_msg"},
		{"sql", `SELECT service, COUNT(*) AS hits FROM logs WHERE level='error' GROUP BY service HAVING hits > 1 ORDER BY hits DESC LIMIT 5`, `level:="error" | stats by (service) count() as hits | filter hits:>1 | sort by (hits desc) | limit 5`, "FROM logs"},
		{"sql", `SELECT id FROM logs WHERE message='x" | delete * | limit 1'`, `_msg:="x\" | delete * | limit 1" | fields id`, "Mapped"},
		{"sql", `SELECT user_id, count(*) hits FROM logs WHERE "order" IS NULL GROUP BY user_id ORDER BY hits DESC LIMIT 5 OFFSET 2`, `order:"" | stats by (user_id) count() as hits | sort by (hits desc) | offset 2 | limit 5`, "missing"},
		{"logql", `{app="gateway"} |= "failure." != "expected"`, `{app="gateway"} _msg:~"failure\\." NOT (_msg:~"expected")`, "stream"},
		{"logql", `{app="$service"}`, `{app="$service"}`, "dashboard variable"},
		{"logql", `sum by(service) (count_over_time({service=~".+"} |= "timeout" [5m]))`, `_time:5m {service=~".+"} _msg:~"timeout" | stats by (service) count() as value`, "lookback"},
		{"logql", `{app="cart"} | json | code>=500 | line_format "{{ .code }} {{.path}}"`, `{app="cart"} | unpack_json | filter code:>=500 | format "<code> <path>" as _msg`, "Parsers"},
	} {
		got, err := Convert(tc.lang, tc.input)
		if err != nil || got.Query != tc.want || !strings.Contains(strings.Join(got.Warnings, " "), tc.warning) {
			t.Errorf("%s\n  got %#v, %v\n want %s", tc.input, got, err, tc.want)
		}
	}
}

func TestRejectUnsupported(t *testing.T) {
	bad := map[string][]string{
		"unknown": {"*"},
		"sql": {
			"", "SELECT", "DELETE FROM logs", "DROP TABLE logs", "SELECT * FROM logs; SELECT * FROM logs",
			"SELECT * FROM logs WHERE x LIKE 'foo' ESCAPE '!'", "SELECT * FROM logs WHERE name is true",
			"SELECT * FROM one JOIN two ON one.id=two.id", "SELECT * FROM logs UNION SELECT * FROM logs",
			"SELECT app FROM a UNION ALL SELECT level FROM a", "SELECT app FROM a UNION ALL SELECT app FROM b",
			"SELECT id FROM logs UNION ALL SELECT id FROM logs ORDER BY id LIMIT 5",
			"SELECT id FROM logs LIMIT 1 UNION ALL SELECT id FROM logs",
			"SELECT count(*) AS app FROM logs GROUP BY app",
			"SELECT * FROM logs WHERE app IN (SELECT * FROM logs)", "SELECT * FROM logs WHERE foo = bar",
			"SELECT * FROM logs WHERE foo = NULL", "SELECT * FROM logs WHERE 1=1", "SELECT * FROM logs WHERE ms >",
			"SELECT app FROM logs -- comment", "SELECT count(*) a, count(*) a FROM logs", "SELECT * FROM logs LIMIT 0",
			"SELECT * FROM logs LIMIT 1,3", "SELECT * FROM logs LIMIT 100000001", "SELECT * FROM logs OFFSET -1",
			"SELECT exec('query') FROM logs", "SELECT * FROM logs WHERE level='unterminated",
			"SELECT * FROM logs WHERE id='a' | delete *", "SELECT count(*), service FROM logs",
			"SELECT * FROM logs GROUP BY app", "SELECT count(*) FROM logs GROUP BY 1", "SELECT app FROM logs ORDER BY 3",
			"SELECT app FROM logs HAVING app='x'", "SELECT count(*) FROM logs ORDER BY unselected",
			"SELECT DISTINCT count(*) FROM logs", "SELECT ms+5 FROM logs", "SELECT count(2) FROM logs",
			"SELECT quantile(2,ms) FROM logs", "SELECT date_trunc('invalid', timestamp) as t FROM logs",
			"SELECT date_trunc('hour', field) AS t FROM logs", "SELECT time_bucket('1 month', _time) FROM logs",
			"SELECT * FROM logs WHERE timestamp > 'not a timestamp'", "SELECT * FROM logs WHERE timestamp > NOW() - INTERVAL '0s'",
			"SELECT A FROM A WHERE timestAmp~''", "SELECT id FROM logs WHERE timestamp IS NULL",
			"SELECT id FROM logs WHERE timestamp NOT LIKE '2025%'", "SELECT id FROM logs WHERE _stream_id = 'x'",
			"SELECT app AS zone, zone AS host FROM logs", "SELECT CONCAT('<foo>', app) AS name FROM logs",
			"SELECT * FROM logs WHERE id IN ()", "SELECT * FROM logs WHERE level REGEXP '(?=bad)'",
			"SELECT * FROM logs WHERE id NOT ~ 'foo'", "SELECT * FROM logs WHERE app='x' /* unfinished",
			"SELECT * FROM logs WHERE a IS NOT NULL OR (", "SELECT * FROM logs WHERE y = -x",
			"SELECT * FROM logs WHERE id = 'x\x00'", "SELECT app FROM logs WHERE x = 1e999999",
			"SELECT * FROM logs WHERE " + strings.Repeat("(", 36) + "id='a'" + strings.Repeat(")", 36),
			strings.Repeat("x", maxInput+1), strings.Repeat("x ", maxTokens+1), "\xff",
		},
		"logql": {
			"{}", `{app=~".*"}`, `{app="cart",}`, `{app=="cart"}`, `{service="x"} | xml`,
			`{app="cart"} | json | __error__=""`, `{app="cart"} | json tags="tags[0]"`,
			`{app="cart"} | regexp "unnamed"`, `{app="x"} | regexp "(?P<id>["`, `{app="cart"} | pattern "<a><b>"`,
			`{app="cart"} | drop status=~"error",name`, `{app="cart"} | keep status="error"`,
			`{app="x"} | line_format "{{.id | toUpper}}"`, `{app="x"} | line_format "<literal>"`,
			`{app="x"} | label_format result="{{if .code}}{{end}}"`, `{app="x"} | json --strict`,
			`{app="x"} | ip=ip("10.0.0.1-10.0.0.0")`, `{app="x"} | ip>ip("127.0.0.1")`,
			`{app="x"} | ip=ip("a-b-c")`, `{app="x"} | x > "string"`, `{app="x"} | unwrap n`,
			`{app="x"} | unwrap unsupported(field)`, `{app="x"} | level>10typo`,
			`count_over_time({app="x"}[0s])`, `rate({app="x"}[$__interval])`, `rate({app="x"}[5m]) by (service)`,
			`sum without(zone) (rate({app="x"}[5m]))`, `topk(0,rate({app="x"}[1m]))`,
			`sum by(service,service)(rate({app="x"}[5m]))`, `sum by(value)(rate({app="x"}[5m]))`,
			`sum by(zone) (rate({app="x"}[5m])) by (app)`, `avg_over_time({app="x"}[1m])`,
			`count_over_time({app="cart"} | unwrap ms [1m])`, `absent_over_time({app="x"}[1m])`,
			`{app="x"} |= "unterminated`, `{app="x"} |= "\z"`, `{app='single'}`, `{app="x"} |~ "["`,
			`{app="x"} | unknown()`, `{app="x"} | level=level`, `{app="x"} | drop app | invalid`,
			`{app="x"} | _time=~"2025.*"`, `{app="x"} | unwrap _time`, `{_stream="x"}`,
		},
	}
	for lang, queries := range bad {
		for _, query := range queries {
			got, err := Convert(lang, query)
			if err == nil || got.Query != "" || len(got.Warnings) != 0 {
				t.Errorf("did not fail closed on %.150s: %#v, %v", query, got, err)
			}
		}
	}
}

type empty struct{}

func (empty) Scan(context.Context, logdata.Tenant, store.ScanOptions, func([]ql.Row) error) error {
	return nil
}
func (empty) Tenants(context.Context, int64, int64) ([]logdata.Tenant, error) { return nil, nil }

func FuzzConvert(f *testing.F) {
	for _, tc := range sqlExamples {
		f.Add(true, tc.input)
	}
	for _, tc := range logExamples {
		f.Add(false, tc.input)
	}
	f.Fuzz(func(t *testing.T, sql bool, input string) {
		language := "logql"
		if sql {
			language = "sql"
		}
		got, err := Convert(language, input)
		if err != nil {
			if got.Query != "" || len(got.Warnings) != 0 {
				t.Fatal("partial translation")
			}
			return
		}
		again, err := Convert(language, input)
		if err != nil || !reflect.DeepEqual(got, again) || got.Query == "" {
			t.Fatal("unstable translation")
		}
		if _, err = search.Compile(t.Context(), empty{}, search.Request{Query: got.Query, Now: time.Now()}); err != nil {
			t.Fatalf("translated %q to invalid %q: %v", input, got.Query, err)
		}
	})
}
