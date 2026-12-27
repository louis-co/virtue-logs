package predicate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// These synthetic rows and their matching ID sets were measured against
// VictoriaLogs v1.56.0 via the JSON Lines and LogsQL HTTP endpoints. The
// normal test suite requires neither network access nor a second binary.
type reference struct {
	Rows    []map[string]string `json:"rows"`
	Queries map[string]string   `json:"queries"`
}

func TestReference(t *testing.T) {
	files, err := filepath.Glob("testdata/*.json")
	if err != nil || len(files) == 0 {
		t.Fatal("missing reference cases", err)
	}
	for _, path := range files {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var cases reference
			if err := json.Unmarshal(data, &cases); err != nil {
				t.Fatal(err)
			}
			t.Run("live", func(t *testing.T) { checkOracle(t, cases) })
			rows := make([]ql.Row, 0, len(cases.Rows))
			for _, fields := range cases.Rows {
				ns, err := logdata.ParseTime(fields["_time"], time.Time{})
				if err != nil {
					t.Fatal(err)
				}
				fields["_stream"] = logdata.Stream(fields, []string{"app", "zone"})
				fields["_stream_id"] = logdata.StreamID(logdata.Tenant{}, fields["_stream"])
				rows = append(rows, ql.Row{Fields: fields, Time: ns})
			}
			for _, query := range slices.Sorted(maps.Keys(cases.Queries)) {
				t.Run(query, func(t *testing.T) {
					f, err := Compile(query, ql.Env{Now: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)})
					if err != nil {
						t.Fatal(query, err)
					}
					var hits strings.Builder
					for _, r := range rows {
						if !f.Match(r) {
							continue
						}
						hits.WriteString(r.Fields["id"])
						assertPruning(t, f, r)
					}
					if hits.String() != cases.Queries[query] {
						t.Errorf("%s got %q, oracle %q", query, hits.String(), cases.Queries[query])
					}
				})
			}
		})
	}
}

func assertPruning(t *testing.T, f ql.Filter, r ql.Row) {
	t.Helper()
	if f.Start != 0 && r.Time < f.Start || f.End != 0 && r.Time >= f.End {
		t.Fatalf("time bounds prune matching row %v", r)
	}
	for _, h := range f.Hints {
		v := r.Fields[h.Field]
		if h.Word {
			if !slices.Contains(strings.FieldsFunc(v, func(r rune) bool { return !isWord(r) }), h.Value) {
				t.Fatalf("word hint %v prunes matching row %v", h, r)
			}
		} else if v != h.Value {
			t.Fatalf("equality hint %v prunes matching row %v", h, r)
		}
	}
	if f.Fields != nil {
		projected := ql.Row{Time: r.Time, Fields: map[string]string{}}
		for _, k := range f.Fields {
			if v, ok := r.Fields[k]; ok {
				projected.Fields[k] = v
			}
		}
		if !f.Match(projected) {
			t.Fatalf("field projection %v prunes matching row %v", f.Fields, r)
		}
	}
}

// Optional repeatable black-box check. Always create a fresh private data
// directory, bind only loopback and terminate the test process on exit.
func checkOracle(t *testing.T, cases reference) {
	t.Helper()
	base, client := testoracle.Start(t)
	post := func(path, contentType string, data io.Reader) []byte {
		t.Helper()
		resp, err := client.Post(base+path, contentType, data)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode/100 != 2 {
			t.Fatalf("%s %s: %s", path, resp.Status, b)
		}
		return b
	}
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, r := range cases.Rows {
		if err := enc.Encode(r); err != nil {
			t.Fatal(err)
		}
	}
	post("/insert/jsonline?_stream_fields=app,zone", "application/stream+json", &body)
	post("/internal/force_flush", "", nil)
	for query, want := range cases.Queries {
		form := url.Values{"query": {query + " | fields id"}}
		b := post("/select/logsql/query", "application/x-www-form-urlencoded", strings.NewReader(form.Encode()))
		dec := json.NewDecoder(bytes.NewReader(b))
		var ids []string
		for dec.More() {
			var r map[string]string
			if err := dec.Decode(&r); err != nil {
				t.Fatal(fmt.Errorf("%s: %w", query, err))
			}
			ids = append(ids, r["id"])
		}
		slices.Sort(ids)
		if strings.Join(ids, "") != want {
			t.Errorf("%s current oracle %v, saved %s", query, ids, want)
		}
	}
}
