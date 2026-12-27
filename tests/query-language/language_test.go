// Package language_test exercises LogsQL through public HTTP requests.
// Set OPEN_VLOGS_TEST_REFERENCE_BINARY to compare with an isolated
// VictoriaLogs release. Neither process uses an existing storage path.
package language_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

const start = "2026-06-01T12:00:00Z"
const end = "2026-06-01T12:00:40Z"

type backend struct {
	name, base string
	client     *http.Client
	db         *store.DB
}

func local(t *testing.T) backend {
	t.Helper()
	now := func() time.Time { return time.Date(2026, 6, 1, 12, 4, 0, 0, time.UTC) }
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	mux := http.NewServeMux()
	(&ingest.Server{Write: db.Write, Now: now}).RegisterJSON(mux)
	(&search.Server{Source: db, Now: now}).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	client := srv.Client()
	client.Timeout = 5 * time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return backend{"Open VLogs", srv.URL, client, db}
}

func (s backend) request(t *testing.T, path, content string, body []byte) (int, string, []byte) {
	t.Helper()
	r, err := http.NewRequestWithContext(t.Context(), "POST", s.base+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", content)
	r.Header.Set("AccountID", "7")
	r.Header.Set("ProjectID", "9")
	res, err := s.client.Do(r)
	if err != nil {
		t.Fatalf("%s: %v", s.name, err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(io.LimitReader(res.Body, 2<<20))
	if err != nil || len(data) >= 2<<20 || res.Trailer.Get("X-Open-VLogs-Error") != "" || res.Header.Get("VL-Partial-Response") == "true" {
		t.Fatalf("%s incomplete or oversized response (%d bytes): %v", s.name, len(data), err)
	}
	media, _, _ := mime.ParseMediaType(res.Header.Get("Content-Type"))
	return res.StatusCode, media, data
}

func (s backend) seed(t *testing.T) {
	t.Helper()
	fixture, err := os.ReadFile("../query/testdata/events.ndjson")
	if err != nil {
		t.Fatal(err)
	}
	code, _, b := s.request(t, "/insert/jsonline?_stream_fields=app,zone", "application/stream+json", fixture)
	if code/100 != 2 {
		t.Fatalf("%s fixture HTTP %d: %.100s", s.name, code, b)
	}
	if s.db != nil {
		if err := s.db.Flush(); err != nil {
			t.Fatal(err)
		}
	} else {
		if code, _, _ := s.request(t, "/internal/force_flush", "text/plain", nil); code/100 != 2 {
			t.Fatalf("reference flush HTTP %d", code)
		}
	}
}

type item struct {
	group, title, query, endpoint string
	ordered, invalid              bool
	localOnly                     bool // permissive grammar extensions, checked without an oracle
	params                        url.Values
}

type suite []item

func (s *suite) add(group, title, query string, ordered bool) *item {
	*s = append(*s, item{group: group, title: title, query: query, ordered: ordered, endpoint: "query"})
	return &(*s)[len(*s)-1]
}

func (s *suite) reject(group, title, query string) {
	s.add(group, title, query, false).invalid = true
}

func (i item) read(t *testing.T, s backend) []byte {
	t.Helper()
	v := url.Values{"query": {i.query}, "start": {start}, "end": {end}}
	for k, values := range i.params {
		v[k] = values
	}
	endpoint := i.endpoint
	if endpoint == "" {
		endpoint = "query"
	}
	code, media, b := s.request(t, "/select/logsql/"+endpoint, "application/x-www-form-urlencoded", []byte(v.Encode()))
	expected, ct := 200, "application/stream+json"
	if endpoint != "query" {
		ct = "application/json"
	}
	if i.invalid {
		expected, ct = 400, "text/plain"
	}
	if code != expected || media != ct || i.invalid && len(bytes.TrimSpace(b)) == 0 {
		t.Fatalf("%s, %s %s: HTTP %d %s (expected %d %s) %.280s", s.name, i.query, i.params, code, media, expected, ct, b)
	}
	return b
}

func canonical(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func rows(t *testing.T, b []byte) []map[string]string {
	t.Helper()
	var result []map[string]string
	for line := range bytes.SplitSeq(bytes.TrimSpace(b), []byte{'\n'}) {
		if len(line) == 0 {
			continue
		}
		var row map[string]string
		if err := json.Unmarshal(line, &row); err != nil || row == nil {
			t.Fatalf("malformed query result: %.200s", line)
		}
		result = append(result, row)
	}
	return result
}

func (i item) result(t *testing.T, s backend) string {
	t.Helper()
	b := i.read(t, s)
	if i.invalid {
		return "HTTP 400 with diagnostic"
	}
	if i.endpoint != "query" {
		d := json.NewDecoder(bytes.NewReader(b))
		d.UseNumber()
		var doc any
		if d.Decode(&doc) != nil || d.Decode(new(any)) != io.EOF {
			t.Fatal("expected JSON response")
		}
		// A matrix is a set of labelled series. Keep every series,
		// duplicate and ordered point. Vector rankings remain ordered.
		if i.endpoint == "stats_query_range" {
			object, _ := doc.(map[string]any)
			data, _ := object["data"].(map[string]any)
			result, ok := data["result"].([]any)
			if !ok || data["resultType"] != "matrix" {
				t.Fatalf("%s expected matrix: %.200s", s.name, b)
			}
			slices.SortFunc(result, func(a, b any) int { return strings.Compare(canonical(t, a), canonical(t, b)) })
		}
		return canonical(t, doc)
	}
	var lines []string
	for _, row := range rows(t, b) {
		lines = append(lines, canonical(t, row))
	}
	// Preserve order for ranked rows, explicit stable sorts, literal
	// sequences and single-stream context. All other comparisons retain
	// every duplicate and all field names and values.
	if !i.ordered {
		slices.Sort(lines)
	}
	return strings.Join(lines, "\n")
}

func cases() suite {
	var cases suite
	orderCases(&cases)
	distributionCases(&cases)
	combinationCases(&cases)
	optionCases(&cases)
	diagnosticCases(&cases)
	return cases
}

func TestLanguage(t *testing.T) {
	base, client := testoracle.Start(t)
	pair := [2]backend{{name: "VictoriaLogs", base: base, client: client}, local(t)}
	for _, s := range pair {
		s.seed(t)
	}
	diagnosticChecks(t, pair[:]...)
	exampleChecks(t, pair[:]...)
	for _, i := range cases() {
		if i.invalid || i.localOnly {
			continue
		}
		t.Run(i.group+"/"+i.title, func(t *testing.T) {
			if i.group == "metadata" && strings.Contains(i.query, " | facets") {
				checkFacets(t, pair, i)
				return
			}
			got := i.result(t, pair[1])
			want := i.result(t, pair[0])
			if want != got {
				t.Errorf("%s %s\nVictoriaLogs: %.620s\nOpen VLogs: %.620s", i.query, i.params, want, got)
			}
		})
	}
	t.Run("natural-order/tie-cutoff", func(t *testing.T) {
		i := item{query: `id:=absent | union rows({_msg:1000B},{_msg:1KB},{_msg:50B},{_msg:2MB},{_msg:1GiB},{_msg:99B}) | first 3 by (_msg)`}
		for _, s := range pair {
			got := rows(t, i.read(t, s))
			if len(got) != 3 || got[0]["_msg"] != "50B" || got[1]["_msg"] != "99B" || !slices.Contains([]string{"1KB", "1000B"}, got[2]["_msg"]) {
				t.Errorf("%s tied cutoff: %v", s.name, got)
			}
		}
	})
}

func TestLocalLanguage(t *testing.T) {
	s := local(t)
	s.seed(t)
	diagnosticChecks(t, s)
	exampleChecks(t, s)
	for _, it := range cases() {
		t.Run(it.group+"/"+it.title, func(t *testing.T) {
			// Invalid requests are exercised only against this implementation.
			it.result(t, s)
		})
	}
}

func key(prefix string, n int) string { return fmt.Sprintf("%s-%02d", prefix, n) }
