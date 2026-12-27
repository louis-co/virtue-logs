package cluster

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Compare a released vlselect reading Open VLogs with an independent
// released node containing the same synthetic events. Never connect to a
// configured service, or pass a real credential to either process.
func TestVictoriaReadReference(t *testing.T) {
	oracle, c := testoracle.Start(t)
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	mux := http.NewServeMux()
	token := rand.Text()
	RegisterVictoriaRead(mux, db, func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer "+token })
	edge := httptest.NewServer(mux)
	t.Cleanup(edge.Close)
	start := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456789*time.Nanosecond).UnixNano()
	a := logdata.Tenant{Account: 258, Project: 7}
	b := logdata.Tenant{Account: 258, Project: 8}
	post := vlTestClient{c}.post
	var expected []logdata.Row
	large := logdata.Tenant{Account: 1, Project: 2}
	for _, id := range []logdata.Tenant{a, b, {Account: 259, Project: 7}, {}, large} {
		var rows []logdata.Row
		var src bytes.Buffer
		for i, delta := range []int64{-1, 0, 0, 1, 1_000_000_000, 2_000_000_000} {
			host := "red"
			if i == 3 || i == 4 {
				host = "blue"
			}
			ts := start + delta
			msg := fmt.Sprintf("tenant %s event %d ✓\n", id, delta)
			if id == large {
				msg += strings.Repeat("a", 140<<10)
			}
			if i == 3 {
				msg += strings.Repeat("abc", 60)
			}
			f := map[string]string{"_time": logdata.FormatTime(ts), "_msg": msg, "host": host, "service.name": "app-" + host, "n": fmt.Sprint(delta)}
			if host == "blue" {
				f["optional"] = "yes"
			}
			if err := json.NewEncoder(&src).Encode(f); err != nil {
				t.Fatal(err)
			}
			f["_stream"] = logdata.Stream(f, []string{"host"})
			f["_stream_id"] = logdata.StreamID(id, f["_stream"])
			rows = append(rows, logdata.Row{Time: ts, Fields: f})
		}
		if err := db.WriteStrict(t.Context(), id, rows); err != nil {
			t.Fatal(err)
		}
		post(t, oracle, "/insert/jsonline?_stream_fields=host", id, src.String(), true)
		if id == a {
			expected = rows[1:5]
		}
	}
	post(t, oracle, "/internal/force_flush", logdata.Tenant{}, "", true)
	for _, plain := range []bool{false, true} {
		if plain {
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		t.Run(fmt.Sprintf("plain=%t", plain), func(t *testing.T) {
			front, _ := testoracle.StartWithFlags(t,
				"-storageNode="+strings.TrimPrefix(edge.URL, "http://"),
				"-storageNode.bearerToken="+token,
				"-insert.disable", "-search.allowPartialResponse=false",
				fmt.Sprintf("-select.disableCompression=%t", plain))
			form := url.Values{"start": {logdata.FormatTime(start)}, "end": {logdata.FormatTime(start + 2e9)}, "allow_partial_response": {"0"}}
			compare := func(id logdata.Tenant, api, query, field string, ordered bool) {
				t.Helper()
				form.Set("query", query)
				if field != "" {
					form.Set("field", field)
				} else {
					form.Del("field")
				}
				read := func(base string) []string {
					t.Helper()
					raw := post(t, base, "/select/logsql/"+api, id, form.Encode(), true)
					var values []string
					if api == "query" {
						values = vlTestRows(t, raw)
					} else {
						values = vlTestHits(t, raw)
					}
					if !ordered {
						slices.Sort(values)
					}
					return values
				}
				want, got := read(oracle), read(front)
				if !slices.Equal(got, want) {
					t.Errorf("tenant %v %s %s %s\n got %d rows %.500s\nwant %d rows %.500s", id, api, query, field, len(got), strings.Join(got, "\n"), len(want), strings.Join(want, "\n"))
				}
			}
			for _, id := range []logdata.Tenant{a, b, {Account: 259, Project: 7}, {}, {Account: 42}} {
				compare(id, "query", "* | fields _time, _msg, host, n, service.name, optional, absent", "", false)
			}
			// Cross multiple response frames with one query.
			compare(large, "query", "* | fields _msg, _time", "", false)
			for _, query := range []string{
				"* | fields _msg",
				"* | stats count()",
				"* | stats sum(n)",
				"* | stats by (host) count() as n",
				"host:=absent | stats count() as n",
				"host:=red | fields n, _time",
				"host:blue | fields _msg, service.name",
				"{host=\"red\"} | fields _msg, _stream",
				"host:!=blue | fields host, _msg",
				"service.name:=app-red | fields _msg",
				"event host:bl* | fields host, _msg",
				"host:=unknown | fields _time",
				"* | fields optional",
				"* | fields _time, _msg | sort by (_time desc) limit 3",
				"* | sort by (_time) | fields _time, n",
				"host:=red | sort by (_time) desc | fields _msg",
				"* | fields _time, _msg | sort by (_time) desc offset 1 limit 2",
				"optional:* | fields _msg, optional",
				"host:=blue n:=1 | fields _msg, host, n",
			} {
				compare(a, "query", query, "", strings.Contains(query, "sort by"))
			}
			for _, api := range []string{"field_names", "field_values", "streams", "stream_field_names", "stream_field_values"} {
				field := ""
				if strings.HasSuffix(api, "values") {
					field = "host"
				}
				compare(a, api, "*", field, false)
				compare(a, api, "host:=blue", field, false)
				compare(a, api, "host:=absent", field, false)
				if api != "streams" {
					form.Set("filter", map[bool]string{true: "lu", false: "os"}[field != ""])
					compare(a, api, "*", field, false)
					form.Set("filter", "DOES_NOT_EXIST")
					compare(a, api, "*", field, false)
					form.Del("filter")
				}
				form.Set("limit", "10")
				compare(a, api, "*", field, false)
				form.Del("limit")
			}
			compare(a, "field_values", "*", "optional", false)
			compare(a, "field_values", "*", "_time", false)
			compare(a, "field_values", "*", "_msg", false)
			form.Del("field")
			form.Set("limit", "2")
			compare(a, "query", "* | fields _time, _msg", "", true)
			form.Del("limit")
			form.Set("query", "*")
			// Stream IDs are local opaque identities. Verify all columns and
			// duplicate multiplicities against the actual Open VLogs rows.
			var want []string
			counts := map[string]int{}
			for _, r := range expected {
				j, _ := json.Marshal(r.Fields)
				want = append(want, string(j))
				counts[r.Fields["_stream_id"]]++
			}
			got := vlTestRows(t, post(t, front, "/select/logsql/query", a, form.Encode(), true))
			slices.Sort(want)
			slices.Sort(got)
			if !slices.Equal(want, got) {
				t.Fatalf("full rows differ: %q", got)
			}
			got = vlTestHits(t, post(t, front, "/select/logsql/stream_ids", a, form.Encode(), true))
			want = nil
			for id, n := range counts {
				want = append(want, fmt.Sprintf("%q=%d", id, n))
			}
			slices.Sort(want)
			slices.Sort(got)
			if !slices.Equal(want, got) {
				t.Fatal("wrong stream IDs", got)
			}
			form.Set("query", "_stream_id:"+expected[0].Fields["_stream_id"]+" | fields _stream_id")
			localIDs := vlTestRows(t, post(t, front, "/select/logsql/query", a, form.Encode(), true))
			idRow := fmt.Sprintf(`{"_stream_id":%q}`, expected[0].Fields["_stream_id"])
			if !slices.Equal(localIDs, []string{idRow, idRow}) {
				t.Fatalf("wrong local stream selection: %q", localIDs)
			}
			form.Set("end", logdata.FormatTime(start+1))
			compare(a, "query", "* | fields _time, _msg", "", false)
			form.Set("start", logdata.FormatTime(start+1))
			form.Set("end", logdata.FormatTime(start+2))
			compare(a, "query", "* | fields _time, _msg", "", false)
			for _, bad := range []string{"host:in(* | fields host)", "* | uniq by (host) limit 1", "* | sort by (_stream_id)"} {
				form.Set("query", bad)
				post(t, front, "/select/logsql/query", a, form.Encode(), false)
			}
		})
	}
}

func vlTestRows(t *testing.T, data []byte) []string {
	t.Helper()
	var result []string
	d := json.NewDecoder(bytes.NewReader(data))
	for {
		row := map[string]string{}
		if err := d.Decode(&row); err == io.EOF {
			return result
		} else if err != nil {
			t.Fatal(err)
		}
		j, _ := json.Marshal(row)
		result = append(result, string(j))
	}
}

func vlTestHits(t *testing.T, data []byte) []string {
	t.Helper()
	var meta struct {
		Values []struct {
			Value string
			Hits  int
		}
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		t.Fatal(err)
	}
	var result []string
	for _, v := range meta.Values {
		result = append(result, fmt.Sprintf("%q=%d", v.Value, v.Hits))
	}
	return result
}

type vlTestClient struct{ *http.Client }

func (c vlTestClient) post(t *testing.T, base, path string, id logdata.Tenant, body string, success bool) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	id.SetHeaders(req.Header)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if success {
		if res.StatusCode != 200 || strings.HasPrefix(path, "/select/") && res.Header.Get("VL-Partial-Response") != "false" {
			t.Fatalf("%s %d %.500s partial=%q", path, res.StatusCode, data, res.Header.Get("VL-Partial-Response"))
		}
	} else if res.StatusCode < 400 || !bytes.Contains(data, []byte("unsupported")) {
		t.Fatalf("expected explicit refusal, got %s %.500s", res.Status, data)
	}
	return data
}
