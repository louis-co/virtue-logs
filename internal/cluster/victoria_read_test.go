package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

const vlTestWindow = "_time:[2026-10-01T00:00:00.000000000Z,2026-10-01T00:00:00.999999999Z]"

func vlTestRequest(t *testing.T, op, token string, changes map[string]string) *http.Request {
	t.Helper()
	form := map[string]string{
		"query": vlTestWindow + " | fields _msg, host", "timestamp": "1790812800999999999",
		"version": "v5", "tenant_ids": `[{"account_id":258,"project_id":7}]`,
		"allow_partial_response": "false", "disable_compression": "true", "hidden_fields_filters": "null",
	}
	for k, v := range changes {
		form[k] = v
	}
	var b bytes.Buffer
	mw := multipart.NewWriter(&b)
	for k, v := range form {
		if err := mw.WriteField(strings.TrimPrefix(k, "duplicate:"), v); err != nil {
			t.Fatal(err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/internal/rpc/select/"+op, &b)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return r
}

func TestVictoriaReadAdmission(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	token := rand.Text()
	mux := http.NewServeMux()
	(&Server{Reader: db}).Register(mux)
	RegisterVictoriaRead(mux, db, nil)
	check := func(r *http.Request, status int) {
		t.Helper()
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s got %d, want %d: %.100s", r.URL, w.Code, status, w.Body.String())
		}
		if status != 200 && w.Header().Get("Content-Type") == "application/octet-stream" {
			t.Fatal("binary data on error")
		}
	}
	check(vlTestRequest(t, "query", token, nil), 404)
	RegisterVictoriaRead(mux, db, func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer "+token })
	check(vlTestRequest(t, "query", "", nil), 403)
	check(vlTestRequest(t, "query", rand.Text(), nil), 403)
	r := vlTestRequest(t, "query", token, nil)
	r.Header.Add("Authorization", "Bearer "+token)
	check(r, 403)
	check(vlTestRequest(t, "query", token, nil), 200)
	check(vlTestRequest(t, "field_values", token, map[string]string{"query": vlTestWindow, "limit": "0", "field": "host", "filter": ""}), 200)
	check(vlTestRequest(t, "tenant_ids", token, nil), 426) // still exclusively the Open VLogs RPC
	check(vlTestRequest(t, "unknown", token, nil), 404)
	r = vlTestRequest(t, "query", token, nil)
	r.Method = "GET"
	check(r, 405)
	for _, key := range []string{"AccountID", "ProjectID", versionHeader, "Content-Encoding", "VL-Partial-Response", "X-Scope-OrgID", hopHeader} {
		r = vlTestRequest(t, "query", token, nil)
		r.Header.Set(key, "7")
		check(r, 400)
	}
	for _, changes := range []map[string]string{
		{"version": "v4"}, {"unknown": "true"}, {"hidden_fields_filters": "[]"}, {"allow_partial_response": "true"},
		{"disable_compression": "1"}, {"timestamp": "invalid"}, {"tenant_ids": "null"}, {"tenant_ids": "[]"},
		{"tenant_ids": `[{"account_id":1}]`}, {"tenant_ids": `[{"account_id":1,"account_id":2,"project_id":0}]`},
		{"tenant_ids": `[{"account_id":0,"project_id":0},{"account_id":1,"project_id":1}]`},
		{"duplicate:query": "*"}, {"duplicate:tenant_ids": "[]"}, {"query": "*"}, {"query": vlTestWindow + " | stats_remote count(*)"},
		{"query": vlTestWindow + " host:in(* | fields host)"}, {"query": vlTestWindow + " | fields host, host"},
		{"query": vlTestWindow + " | fields host | sort by (_time)"}, {"query": vlTestWindow + " | fields host*"},
		{"query": vlTestWindow + " | limit 1"}, {"query": vlTestWindow + " or host:=red"},
		{"query": strings.Replace(vlTestWindow, "2026", "2025", 1)},
	} {
		check(vlTestRequest(t, "query", token, changes), 400)
	}
	check(vlTestRequest(t, "stream_field_names", token, map[string]string{"filter": ""}), 400)
	for _, chunked := range []bool{false, true} {
		r = vlTestRequest(t, "query", token, map[string]string{"query": strings.Repeat("x", vlReadRequest)})
		if chunked {
			r.ContentLength = -1
		}
		check(r, 413)
	}
	r = vlTestRequest(t, "query", token, nil)
	r.Body = io.NopCloser(io.LimitReader(r.Body, r.ContentLength-12))
	check(r, 400)
}

func TestVictoriaReadCompletion(t *testing.T) {
	q, err := parseVLRead(t.Context(), vlTestRequest(t, "query", "", nil), "query")
	if err != nil {
		t.Fatal(err)
	}
	makeRow := func() logdata.Row {
		f := map[string]string{"_time": logdata.FormatTime(q.filter.Start), "_msg": "ok", "host": "x", "_stream": `{host="x"}`}
		f["_stream_id"] = logdata.StreamID(q.tenant, f["_stream"])
		return logdata.Row{Time: q.filter.Start, Fields: f}
	}
	late := errors.New("late failure")
	for _, tc := range []struct {
		op     string
		want   error
		change func(*logdata.Row)
	}{
		{"query", nil, nil}, {"query", late, nil}, {"query", errVLReadData, func(r *logdata.Row) { r.Fields["host"] = "shadow" }},
		{"field_names", errVLReadData, func(r *logdata.Row) { r.Fields["sparse"] = "yes" }},
		{"query", errVLReadData, func(r *logdata.Row) { r.Fields["_stream_id"] = logdata.StreamID(logdata.Tenant{}, r.Fields["_stream"]) }},
		{"query", errVLReadLimit, func(r *logdata.Row) { r.Fields["_msg"] = strings.Repeat("x", vlReadBytes) }},
		{"query", errVLReadData, nil}, {"streams", errVLReadLimit, nil},
	} {
		q.op = tc.op
		q.metadataLimit = 1
		got, err := q.run(t.Context(), func(ctx context.Context, id logdata.Tenant, o store.ScanOptions, visit func([]logdata.Row) error) error {
			if id != (logdata.Tenant{Account: 258, Project: 7}) || o.AllowPartial || o.Start != 1790812800000000000 || o.End != 1790812801000000000 {
				t.Fatal(id, o)
			}
			if err := visit([]logdata.Row{makeRow()}); err != nil {
				return err
			}
			if tc.want == late {
				return late
			}
			if tc.change == nil && tc.want == errVLReadData {
				o.Stats.Partial = true
			}
			r := makeRow()
			if tc.change != nil {
				tc.change(&r)
			}
			return visit([]logdata.Row{r})
		})
		if !errors.Is(err, tc.want) || err != nil && len(got) != 0 {
			t.Fatalf("%s got %d bytes, %v, want %v", tc.op, len(got), err, tc.want)
		}
		if tc.want == nil {
			block := []byte("\x00\x01\x02\x04_msg\x00\x02ok\x04host\x00\x01x")
			n := binary.BigEndian.Uint64(got)
			if !slices.Equal(got[8:8+n], bytes.Repeat(block, 2)) || got[8+n+8] != 1 || !bytes.HasSuffix(got, []byte("QueryCompleteness\x00\x013")) {
				t.Fatal("wrong data or completion frame")
			}
		}
	}
}

// A highly compressible projection can be small on the wire while its
// repeated missing field names exceed the decoded response budget.
func TestVictoriaReadLimits(t *testing.T) {
	for _, tc := range []struct {
		name          string
		rows, columns int
	}{
		{"scan", vlReadRows + 1, 0},
		{"decoded", 1500, 80},
		{"decodedSorted", 1500, 80},
	} {
		t.Run(tc.name, func(t *testing.T) {
			query := vlTestWindow + " | fields _msg"
			for i := range tc.columns {
				query += ", " + strings.Repeat("a", 80) + strconv.Itoa(i)
			}
			if tc.name == "decodedSorted" {
				query += " | sort by (_msg) limit 1500"
			}
			q, err := parseVLRead(t.Context(), vlTestRequest(t, "query", "", map[string]string{"query": query, "disable_compression": "false"}), "query")
			if err != nil {
				t.Fatal(err)
			}
			f := map[string]string{"_time": logdata.FormatTime(q.filter.Start), "_msg": "ok", "_stream": "{}", "_stream_id": logdata.StreamID(q.tenant, "{}")}
			row := logdata.Row{Time: q.filter.Start, Fields: f}
			data, err := q.run(t.Context(), func(_ context.Context, _ logdata.Tenant, _ store.ScanOptions, visit func([]logdata.Row) error) error {
				return visit(slices.Repeat([]logdata.Row{row}, tc.rows))
			})
			if !errors.Is(err, errVLReadLimit) || len(data) != 0 {
				t.Fatalf("got %d bytes, %v", len(data), err)
			}
		})
	}
}
