package query_test

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
)

const (
	start = "2026-06-01T12:00:00Z"
	end   = "2026-06-01T12:00:40Z"
)

type probe struct {
	endpoint, name, query            string
	params                           url.Values
	ordered, columns, get, unbounded bool
	status                           int
}

func (p probe) request(t *testing.T, s server) *http.Response {
	t.Helper()
	v := url.Values{"query": {p.query}}
	if !p.unbounded {
		v.Set("start", start)
		v.Set("end", end)
	}
	for k, a := range p.params {
		v[k] = a
	}
	scope := primary
	if p.endpoint == "tenant_ids" {
		scope = tenant{}
	}
	method := "POST"
	if p.get {
		method = "GET"
	}
	return s.query(t, method, p.endpoint, v, scope)
}

func read(t *testing.T, s server, r *http.Response, status int) []byte {
	t.Helper()
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil || len(body) >= 1<<20 {
		t.Fatalf("%s incomplete/oversize body: %v", s.label, err)
	}
	if r.StatusCode != status {
		t.Fatalf("%s HTTP %d, expected %d: %.360s", s.label, r.StatusCode, status, body)
	}
	if partial := r.Header.Get("VL-Partial-Response"); partial != "" && partial != "false" || r.Trailer.Get("X-Open-VLogs-Error") != "" {
		t.Fatalf("%s partial response", s.label)
	}
	return body
}

func decode(t *testing.T, src []byte) any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(src))
	d.UseNumber()
	var result any
	if err := d.Decode(&result); err != nil || d.Decode(new(any)) != io.EOF {
		t.Fatalf("expected one JSON value: %.240s", src)
	}
	return result
}

func normalize(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func sortMultiset(a []any) {
	slices.SortFunc(a, func(x, y any) int { return strings.Compare(normalize(x), normalize(y)) })
}

func (p probe) observe(t *testing.T, s server) string {
	t.Helper()
	r := p.request(t, s)
	expected := p.status
	if expected == 0 {
		expected = 200
	}
	b := read(t, s, r, expected)
	media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8") {
		t.Fatalf("%s unsupported media type %q", s.label, r.Header.Get("Content-Type"))
	}
	if expected >= 400 {
		// Backend diagnostics differ. Keep the status and protocol-specific
		// error envelope, and require a nonempty diagnostic on either side.
		if len(bytes.TrimSpace(b)) == 0 {
			t.Fatal("missing error diagnostic")
		}
		if media == "application/json" {
			m := decode(t, b).(map[string]any)
			if m["status"] != "error" || m["error"] == nil || m["error"] == "" {
				t.Fatal("missing stats error")
			}
			return fmt.Sprint(expected, " ", media, " ", m["errorType"])
		}
		return fmt.Sprint(expected, " ", media)
	}
	if p.endpoint != "tenant_ids" && p.endpoint != "query_time_range" {
		if r.Header.Get("AccountID") != primary.account || r.Header.Get("ProjectID") != primary.project {
			t.Errorf("%s missing tenant echo", s.label)
		}
		if r.Header.Get("VL-Request-Duration-Seconds") == "" {
			t.Errorf("%s missing duration", s.label)
		}
		if got := r.Header.Get("VL-Partial-Response"); got != "false" {
			t.Errorf("%s expected complete response, got VL-Partial-Response=%q", s.label, got)
		}
	}
	if media == "text/csv" {
		rows, err := csv.NewReader(bytes.NewReader(b)).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		return media + " " + normalize(rows)
	}
	if p.endpoint == "query" {
		var lines []string
		for raw := range bytes.SplitSeq(b, []byte{'\n'}) {
			if len(bytes.TrimSpace(raw)) == 0 {
				continue
			}
			v := decode(t, raw)
			if _, ok := v.(map[string]any); !ok {
				t.Fatal("query did not return objects")
			}
			if p.columns {
				// Re-encode a sequence of string-valued pairs to compare
				// explicit projection order independently of JSON escaping.
				d := json.NewDecoder(bytes.NewReader(raw))
				_, _ = d.Token()
				var pairs [][2]string
				for d.More() {
					key, err := d.Token()
					if err != nil {
						t.Fatal(err)
					}
					var value string
					if err := d.Decode(&value); err != nil {
						t.Fatal(err)
					}
					pairs = append(pairs, [2]string{key.(string), value})
				}
				lines = append(lines, normalize(pairs))
			} else {
				lines = append(lines, normalize(v))
			}
		}
		if !p.ordered {
			slices.Sort(lines)
		}
		return media + " " + strings.Join(lines, "\n")
	}
	result := decode(t, b)
	switch p.endpoint {
	case "stats_query", "stats_query_range":
		// Result series are unordered. Keep labels, all sample values and
		// each series' ordered points intact, including duplicates.
		data := result.(map[string]any)["data"].(map[string]any)
		sortMultiset(data["result"].([]any))
	case "hits":
		sortMultiset(result.(map[string]any)["hits"].([]any))
	case "tenant_ids":
		sortMultiset(result.([]any))
	}
	return media + " " + normalize(result)
}
