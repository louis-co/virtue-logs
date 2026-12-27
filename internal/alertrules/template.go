package alertrules

import (
	"encoding/json"
	"fmt"
	"html"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"text/template"
	"time"

	"github.com/louis-co/open-vlogs/internal/ql"
)

type templateData struct {
	Labels, ExternalLabels                    map[string]string
	Value                                     float64
	Expr, Type, AlertID, GroupID, ExternalURL string
	For, Interval                             time.Duration
	ActiveAt                                  time.Time
	IsPartial                                 bool
}

type templates map[string]*template.Template

const variables = `{{ $labels := .Labels }}{{ $value := .Value }}{{ $expr := .Expr }}{{ $type := .Type }}{{ $for := .For }}{{ $interval := .Interval }}{{ $activeAt := .ActiveAt }}{{ $alertID := .AlertID }}{{ $groupID := .GroupID }}{{ $externalLabels := .ExternalLabels }}{{ $externalURL := .ExternalURL }}{{ $isPartial := .IsPartial }}`

func humanize(base float64, prefix string) func(float64) string {
	return func(n float64) string {
		i := 0
		for math.Abs(n) >= base && i < len(prefix) {
			n /= base
			i++
		}
		suffix := ""
		if i > 0 {
			suffix = prefix[i-1 : i]
			if base == 1024 {
				suffix += "i"
			}
		}
		return strconv.FormatFloat(n, 'g', 4, 64) + suffix
	}
}

var templateFuncs = template.FuncMap{
	"toUpper": strings.ToUpper, "toLower": strings.ToLower,
	"queryEscape": url.QueryEscape, "pathEscape": url.PathEscape, "htmlEscape": html.EscapeString,
	"jsonEscape": func(s string) string { b, _ := json.Marshal(s); return string(b) },
	"match":      regexp.MatchString,
	"reReplaceAll": func(pattern, repl, subject string) (string, error) {
		re, err := regexp.Compile(pattern)
		if err != nil {
			return "", err
		}
		return re.ReplaceAllString(subject, repl), nil
	},
	"humanize":           humanize(1000, "KMGTPE"),
	"humanize1024":       humanize(1024, "kMGTPE"),
	"humanizeDuration":   func(n float64) string { return (time.Duration(n * float64(time.Second))).String() },
	"humanizePercentage": func(n float64) string { return strconv.FormatFloat(100*n, 'g', 4, 64) + "%" },
	"humanizeTimestamp":  func(n float64) string { return time.Unix(int64(n), 0).UTC().Format(time.RFC3339) },
	"parseDurationTime":  ql.Duration,
	"parseDuration":      func(s string) (float64, error) { d, err := ql.Duration(s); return d.Seconds(), err },
	"toTime":             func(n float64) time.Time { return time.Unix(int64(n), 0).UTC() },
}

func compileTemplates(fields map[string]string) (templates, error) {
	result := templates{}
	for k, text := range fields {
		if k == "" {
			return nil, fmt.Errorf("empty label or annotation name")
		}
		t, err := template.New(k).Funcs(templateFuncs).Option("missingkey=zero").Parse(variables + text)
		if err != nil {
			return nil, err
		}
		result[k] = t
	}
	return result, nil
}

type rendered struct{ strings.Builder }

func (w *rendered) Write(b []byte) (int, error) {
	if w.Len()+len(b) > 64<<10 {
		return 0, fmt.Errorf("rendered field exceeds 64 KiB")
	}
	return w.Builder.Write(b)
}

func (ts templates) render(v templateData) (map[string]string, error) {
	out := make(map[string]string, len(ts))
	for k, t := range ts {
		var w rendered
		if err := t.Execute(&w, v); err != nil {
			return nil, fmt.Errorf("cannot render field %q: %w", k, err)
		}
		out[k] = w.String()
	}
	return out, nil
}
