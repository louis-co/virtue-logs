package alertrules

import (
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRejectInvalidConfigurations(t *testing.T) {
	empty := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Fatal("initialization queried data") })
	valid := file(t, compactRule)
	for _, cfg := range []Config{
		{}, {Files: []string{valid}},
		{Handler: empty}, {Handler: empty, Files: []string{filepath.Join(t.TempDir(), "*.yaml")}},
		{Handler: empty, Files: []string{valid}, Interval: -1},
		{Handler: empty, Files: []string{valid}, Headers: http.Header{"AccountID": {"2", "3"}}},
		{Handler: empty, Files: []string{valid}, NotifierURL: "file:///tmp/test"},
		{Handler: empty, Files: []string{valid}, RemoteWriteURL: "http://127.0.0.1/?q=ignored"},
		{Handler: empty, Files: []string{valid}, NotifierURL: "https://user@example.invalid/"},
		{Handler: empty, Files: []string{t.TempDir()}},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("accepted invalid configuration: %+v", cfg)
		}
	}
	cases := map[string]string{
		"empty": "", "no groups": "groups: []", "multiple documents": compactRule + "\n---\n" + compactRule,
		"missing type":           strings.ReplaceAll(compactRule, "type: vlogs", ""),
		"wrong type":             strings.ReplaceAll(compactRule, "vlogs", "prometheus"),
		"invalid offset":         strings.ReplaceAll(compactRule, "interval: 1m", "interval: 1m\n    eval_offset: 2m"),
		"offset and delay":       strings.ReplaceAll(compactRule, "interval: 1m", "interval: 1m\n    eval_offset: -30s\n    eval_delay: 1s"),
		"bad delay":              strings.ReplaceAll(compactRule, "interval: 1m", "eval_delay: -1s"),
		"invalid interval":       strings.ReplaceAll(compactRule, "interval: 1m", "interval: 0"),
		"invalid negative limit": strings.ReplaceAll(compactRule, "interval: 1m", "limit: -1"),
		"unsupported parameter":  strings.ReplaceAll(compactRule, "interval: 1m", "params: {query: ['*']}"),
		"unsafe header":          strings.ReplaceAll(compactRule, "interval: 1m", "headers: ['Authorization: test']"),
		"negative account":       strings.ReplaceAll(compactRule, "interval: 1m", "headers: ['AccountID: -1']"),
		"duplicate headers":      strings.ReplaceAll(compactRule, "interval: 1m", "headers: ['accountid: 0', 'AccountID: 1']"),
		"unknown option":         strings.ReplaceAll(compactRule, "interval: 1m", "inverval: 1m"),
		"no stats":               strings.ReplaceAll(compactRule, "level:=error | stats by (service) count() errors | filter errors:>0", "*"),
		"bad query":              strings.ReplaceAll(compactRule, "count()", "count("),
		"bad duration":           strings.ReplaceAll(compactRule, "20s", "-3h"),
		"bad recovery duration":  strings.ReplaceAll(compactRule, "10s", "sometimes"),
		"invalid template":       strings.ReplaceAll(compactRule, "$value", "unknownFunction"),
		"bad label":              strings.ReplaceAll(compactRule, "team:", "__name__:"),
		"bad label template":     strings.ReplaceAll(compactRule, "toUpper", "unknownFunction"),
		"ambiguous rule":         strings.ReplaceAll(compactRule, "alert: Failures", "alert: Failures\n        record: counts"),
		"invalid recording":      strings.ReplaceAll(compactRule, "alert: Failures", "record: Failures"),
		"duplicate rule":         compactRule + "      - alert: Failures\n        expr: '* | stats count()'\n",
	}
	for key, content := range cases {
		t.Run(key, func(t *testing.T) {
			if _, err := New(Config{Handler: empty, Files: []string{file(t, content)}}); err == nil {
				t.Fatal("invalid rule accepted")
			}
		})
	}
	tenantRule := file(t, strings.ReplaceAll(compactRule, "interval: 1m", "headers: ['ProjectID: 2']"))
	if _, err := New(Config{Handler: empty, Files: []string{tenantRule}, Headers: http.Header{"AccountID": {"8"}}}); err == nil {
		t.Fatal("overrode tenant pin")
	}
	if _, err := New(Config{Handler: empty, Files: []string{valid, file(t, compactRule)}}); err == nil {
		t.Fatal("duplicate groups")
	}
	if got := engine(t, Config{Handler: empty, Files: []string{valid, valid}}).Snapshot().Groups; len(got) != 1 {
		t.Fatal(got)
	}
}

const vectorOne = `{"metric":{"__name__":"errors","service":"cart"},"value":[1780315200,"1"]}`

func vector(items ...string) string {
	return `{"status":"success","data":{"resultType":"vector","result":[` + strings.Join(items, ",") + `]}}`
}

func TestQueryErrorsCannotRecoverActiveAlert(t *testing.T) {
	var mode string
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode {
		case "denied":
			http.Error(w, "private", http.StatusForbidden)
			return
		case "partial":
			w.Header().Set("VL-Partial-Response", "true")
		case "wrong tenant":
			w.Header().Set("AccountID", "9")
		case "trailer":
			w.Header().Set("X-Open-VLogs-Error", "partial")
		case "json partial":
			fmt.Fprint(w, strings.ReplaceAll(vector(), `"data":`, `"isPartial":true,"data":`))
			return
		case "invalid":
			fmt.Fprint(w, "invalid")
			return
		case "matrix":
			fmt.Fprint(w, strings.ReplaceAll(vector(), "vector", "matrix"))
			return
		case "timeout":
			<-r.Context().Done()
			return
		case "empty":
			fmt.Fprint(w, vector())
			return
		case "duplicates":
			fmt.Fprint(w, vector(vectorOne, vectorOne))
			return
		case "non-numeric":
			fmt.Fprint(w, vector(strings.ReplaceAll(vectorOne, `"1"`, `"oops"`)))
			return
		case "missing sample":
			fmt.Fprint(w, vector(`{"metric":{}}`))
			return
		case "bad timestamp":
			fmt.Fprint(w, vector(strings.ReplaceAll(vectorOne, "1780315200", "null")))
			return
		case "oversized":
			_, _ = w.Write(make([]byte, (16<<20)+1))
			return
		case "limit":
			fmt.Fprint(w, vector(vectorOne, vectorOne, vectorOne))
			return
		}
		fmt.Fprint(w, vector(vectorOne))
	})
	simple := strings.NewReplacer("interval: 1m", "interval: 1m\n    limit: 2", "for: 20s", "for: 0s", "keep_firing_for: 10s", "keep_firing_for: 0s").Replace(compactRule)
	e := engine(t, Config{Files: []string{file(t, simple)}, Handler: handler, Timeout: 50 * time.Millisecond})
	if got := evaluate(t, e, 0)[0].Rules[0].State; got != "firing" {
		t.Fatal(got)
	}
	for i, k := range []string{"denied", "partial", "wrong tenant", "trailer", "json partial", "invalid", "matrix", "timeout", "duplicates", "non-numeric", "missing sample", "bad timestamp", "oversized", "limit"} {
		mode = k
		if err := e.Evaluate(t.Context(), clock.Add(time.Duration(i+1)*time.Minute)); err == nil {
			t.Fatal(k)
		}
		got := e.Snapshot().Groups[0].Rules[0]
		if got.Health != "err" || strings.Contains(got.LastError, "private") || got.State != "firing" || len(got.Alerts) != 1 || !got.Alerts[0].StartsAt.Equal(clock) {
			t.Fatalf("%s: %+v", k, got)
		}
	}
	mode = "empty"
	got := evaluate(t, e, time.Hour)[0].Rules[0]
	if got.State != "resolved" || got.Health != "ok" || got.LastError != "" {
		t.Fatal(got)
	}
}

func TestLabelConflictsAndTemplateFunctions(t *testing.T) {
	samples, err := decodeVector([]byte(vector(`{"metric":{"__name__":"count","stats_result":"upstream","exported_stats_result":"original","k8s.pod.name":"cart-2"},"value":[1780315200,"0"]}`)), 1)
	if err != nil {
		t.Fatal(err)
	}
	labels := samples[0].Labels
	if labels["stats_result"] != "count" || labels["exported_stats_result"] != "original" || labels["exported_exported_stats_result"] != "upstream" {
		t.Fatal(labels)
	}
	ts, err := compileTemplates(map[string]string{
		"summary": `{{ index .Labels "k8s.pod.name" }} {{ $value }} {{ .Type }} {{ $for }} {{ $expr | queryEscape }}`,
		"units":   `{{ humanize 100000 }} {{ humanize1024 1024 }} {{ humanizePercentage 0.125 }} {{ humanizeDuration 4 }} {{ parseDuration "2m" }}`,
		"time":    `{{ humanizeTimestamp 0 }} {{ (toTime 10).Unix }}`,
		"text":    `{{ reReplaceAll "art" "ool" "cart" }} {{jsonEscape "hello"}}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := ts.render(templateData{Labels: labels, Type: "vlogs", Expr: "* | stats count()", Value: 0, For: time.Minute})
	if err != nil || got["summary"] != "cart-2 0 vlogs 1m0s %2A+%7C+stats+count%28%29" || got["time"] != "1970-01-01T00:00:00Z 10" || got["units"] != "100K 1ki 12.5% 4s 120" || got["text"] != `cool "hello"` {
		t.Fatal(got, err)
	}
	for _, bad := range []string{`{{ reReplaceAll "(" "" "input" }}`, strings.Repeat("large", 14000)} {
		badTemplate, err := compileTemplates(map[string]string{"bad": bad})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := badTemplate.render(templateData{}); err == nil {
			t.Fatal("invalid template executed")
		}
	}
}
