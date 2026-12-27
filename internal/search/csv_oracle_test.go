package search

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestCSVBytes(t *testing.T) {
	f := setup(t)
	local := httptest.NewServer(f.mux)
	t.Cleanup(local.Close)
	checkCSVBytes(t, local.URL, local.Client(), f.db.Flush)
}

func TestCSVBytesOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	checkCSVBytes(t, base, client, nil)
}

// Pin the entire CSV file, including blank records. A CSV reader would
// silently skip empty lines and normalize some embedded line endings.
func checkCSVBytes(t *testing.T, base string, client *http.Client, flush func() error) {
	t.Helper()
	post := func(t *testing.T, path, media, body string) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		logdata.Tenant{Account: 177, Project: 71}.SetHeaders(req.Header)
		req.Header.Set("Content-Type", media)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil || res.StatusCode/100 != 2 || len(b) >= 1<<20 || res.Trailer.Get("X-Open-VLogs-Error") != "" {
			t.Fatalf("%s: %v HTTP %d %.250q", path, err, res.StatusCode, b)
		}
		if strings.HasPrefix(path, "/select/") && (!strings.HasPrefix(res.Header.Get("Content-Type"), "text/csv") || res.Header.Get("VL-Partial-Response") != "false") {
			t.Fatalf("unexpected CSV headers: %v", res.Header)
		}
		return b
	}
	post(t, "/insert/jsonline", "application/stream+json", `{"_time":"2026-06-01T12:00:00Z","_msg":"Grüezi, \"雪\"\n🌍","id":"a","tag":"é"}
{"_time":"2026-06-01T12:00:01Z","_msg":"bye","id":"b"}
`)
	if flush == nil {
		post(t, "/internal/force_flush", "text/plain", "")
	} else if err := flush(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, query, want string }{
		{"multiline", "* | sort by (id) | fields tag,_msg,id,missing", "tag,_msg,id,missing\né,\"Grüezi, \"\"雪\"\"\n🌍\",a,\n,bye,b,\n"},
		{"sparse", "* | keep tag,id | sort by (id)", "id,tag\na,é\nb,\n"},
		{"empty", "id:=none | fields tag,id", "tag,id\n"},
		{"filtered", "* | keep tag,id | filter id:=none | limit 1", "tag,id\n"},
		{"blank", "id:=b | fields tag", "tag\n\n"},
		{"missing", "* | fields missing,other", "missing,other\n,\n,\n"},
		{"rank", "* | fields tag,id | sort by (id desc) rank as rn", "rn,id,tag\n1,b,\n2,a,é\n"},
		{"page", "* | fields tag,id | sort by (missing,id) | offset 1 | limit 1", "missing,id,tag\n,b,\n"},
		{"stats", "* | stats by (id,tag) count() as n | sort by (id)", "id,tag,n\na,é,1\nb,,1\n"},
		{"empty-group", "id:=none | stats by (id) count() as n", "id,n\n"},
		{"dynamic", "* | fields tag,id | rename tag as x | sort by (id)", "id,x\na,é\nb,\n"},
		{"dynamic-empty", "id:=none | fields tag,id | rename tag as x", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := url.Values{"format": {"csv"}, "query": {tc.query}}
			got := post(t, "/select/logsql/query", "application/x-www-form-urlencoded", v.Encode())
			if !bytes.Equal(got, []byte(tc.want)) {
				t.Errorf("%s: got %q want %q", tc.query, got, tc.want)
			}
		})
	}
}
