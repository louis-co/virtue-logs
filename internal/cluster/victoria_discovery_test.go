package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func vlDiscoveryStorage(t *testing.T) (*store.DB, *http.ServeMux, string) {
	t.Helper()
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
	discovery := RegisterVictoriaRead(mux, db, func(r *http.Request) bool {
		return r.Header.Get("Authorization") == "Bearer "+token
	})
	(&Server{Reader: db, VictoriaDiscovery: discovery}).Register(mux)
	return db, mux, token
}

func vlDiscoveryRow(id logdata.Tenant, ns int64, msg string) logdata.Row {
	const stream = `{host="worker"}`
	return logdata.Row{Time: ns, Fields: map[string]string{
		"_time": logdata.FormatTime(ns), "_msg": msg, "host": "worker",
		"_stream": stream, "_stream_id": logdata.StreamID(id, stream),
	}}
}

func vlDiscoveryForm(t *testing.T, token string, parts ...string) *http.Request {
	t.Helper()
	var b bytes.Buffer
	mw := multipart.NewWriter(&b)
	for i := 0; i < len(parts); i += 2 {
		if err := mw.WriteField(parts[i], parts[i+1]); err != nil {
			t.Fatal(err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", rpcRoot+"select/tenant_ids", &b)
	r.Header.Set("Content-Type", mw.FormDataContentType())
	r.Header.Set("Authorization", "Bearer "+token)
	return r
}

func TestVictoriaDiscoveryAdmission(t *testing.T) {
	db, mux, token := vlDiscoveryStorage(t)
	good := func() *http.Request { return vlDiscoveryForm(t, token, "start", "1", "end", "1") }
	check := func(h http.Handler, r *http.Request, status int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status || strings.Contains(w.Body.String(), token) {
			t.Fatalf("got HTTP %d, want %d", w.Code, status)
		}
		if status == 200 {
			if w.Body.String() != "[]" || w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("Content-Type") != "application/json" {
				t.Fatalf("bad empty result: %s %v", w.Body, w.Header())
			}
		} else if strings.Contains(w.Body.String(), "account_id") || strings.Contains(w.Body.String(), "project_id") {
			t.Fatal("returned tenant data on failure")
		}
	}
	off := http.NewServeMux()
	(&Server{Reader: db}).Register(off)
	check(off, good(), 426)
	check(mux, good(), 200)
	r := good()
	r.Header.Del("Authorization")
	check(mux, r, 403)
	r = good()
	r.Header.Add("Authorization", "Bearer "+token)
	check(mux, r, 403)
	check(mux, vlDiscoveryForm(t, rand.Text(), "start", "1", "end", "2"), 403)
	for _, key := range []string{versionHeader, hopHeader} {
		r = good()
		r.Header.Set(key, "1")
		check(mux, r, 426)
	}
	for _, key := range []string{"AccountID", "ProjectID", "X-Scope-OrgID", "VL-Hidden-Fields-Filters", "X-Open-VLogs-Workspace", "Content-Encoding", "Content-Type"} {
		r = good()
		r.Header.Add(key, "1")
		check(mux, r, 400)
	}
	r = good()
	r.URL.RawQuery = "start=1"
	check(mux, r, 400)
	r = good()
	r.Method = "GET"
	check(mux, r, 405)
	r = good()
	r.Body = io.NopCloser(io.LimitReader(r.Body, r.ContentLength-10))
	check(mux, r, 400)
	maxSpan := int64(31 * 24 * time.Hour)
	check(mux, vlDiscoveryForm(t, token, "end", strconv.FormatInt(maxSpan, 10), "start", "1"), 200)
	for _, parts := range [][]string{
		{}, {"start", "1"}, {"end", "1"}, {"start", "2", "end", "1"}, {"start", "0", "end", "1"},
		{"start", "-9223372036854775808", "end", "9223372036854775807"},
		{"start", "9223372036854775806", "end", "9223372036854775807"},
		{"start", "1", "end", strconv.FormatInt(maxSpan+1, 10)},
		{"start", "1", "end", "1", "start", "2"}, {"start", "1", "end", "1", "end", "1"},
		{"start", "1", "end", "1", "tenant_ids", "1"}, {"start", "1", "end", "1", "hidden_fields_filters", "1"},
		{"start", "01", "end", "1"}, {"start", "+1", "end", "1"}, {"start", "1", "end", "18446744073709551616"},
	} {
		check(mux, vlDiscoveryForm(t, token, parts...), 400)
	}
	for _, chunked := range []bool{false, true} {
		r = vlDiscoveryForm(t, token, "start", "1", "end", strings.Repeat("1", vlDiscoveryRequest))
		if chunked {
			r.ContentLength = -1
		}
		check(mux, r, 413)
	}
	r = good()
	r.ContentLength = -1
	r.Body = io.NopCloser(io.MultiReader(r.Body, strings.NewReader(strings.Repeat("x", vlDiscoveryRequest))))
	check(mux, r, 413)
	// Hold both query slots inside the multipart reader. A synchronous
	// pipe write confirms admission without guessing a scheduling delay.
	func() {
		for range 2 {
			reader, writer := io.Pipe()
			query := vlTestRequest(t, "query", token, nil)
			query.Body = reader
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer reader.Close()
				mux.ServeHTTP(httptest.NewRecorder(), query)
			}()
			defer func() { writer.Close(); <-done }()
			if _, err := writer.Write([]byte("-")); err != nil {
				t.Fatal(err)
			}
		}
		check(mux, good(), 429)
	}()
	check(mux, good(), 200)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check(mux, good().WithContext(ctx), 504)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	check(mux, good(), 502)
}

// Test the shared tenant_ids route with events on either side of an empty
// interior range. A day index or even a block overlap alone would be wrong.
func TestVictoriaDiscoveryReference(t *testing.T) {
	db, mux, token := vlDiscoveryStorage(t)
	edge := httptest.NewServer(mux)
	t.Cleanup(edge.Close)
	ns := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456789*time.Nanosecond).UnixNano()
	a := logdata.Tenant{Account: 258, Project: 7}
	b := logdata.Tenant{Account: 258, Project: 8}
	c := logdata.Tenant{Account: 259, Project: 7}
	for id, offsets := range map[logdata.Tenant][]int64{a: {-2, 0, 0, 4}, b: {-1, 1}, c: {-2, 4}} {
		var rows []logdata.Row
		for _, delta := range offsets {
			rows = append(rows, vlDiscoveryRow(id, ns+delta, "private-event"))
		}
		if err := db.WriteStrict(t.Context(), id, rows); err != nil {
			t.Fatal(err)
		}
	}
	for _, plain := range []bool{false, true} {
		t.Run(fmt.Sprintf("plain=%t", plain), func(t *testing.T) {
			if plain {
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			native, err := New(Config{Nodes: []string{edge.URL}, DisableSelectCompression: plain})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(native.Close)
			got, err := native.Tenants(t.Context(), ns, ns+1)
			if err != nil || !slices.Equal(got, []logdata.Tenant{a}) {
				t.Fatal("native tenant discovery", got, err)
			}
			front, client := testoracle.StartWithFlags(t,
				"-storageNode="+strings.TrimPrefix(edge.URL, "http://"), "-storageNode.bearerToken="+token,
				"-insert.disable", "-search.allowPartialResponse=false", fmt.Sprintf("-select.disableCompression=%t", plain))
			for _, tc := range []struct {
				start, end int64
				want       []logdata.Tenant
			}{
				{0, 1, []logdata.Tenant{a}}, {1, 2, []logdata.Tenant{b}}, {-1, 1, []logdata.Tenant{a, b}},
				{2, 4, []logdata.Tenant{}}, {4, 5, []logdata.Tenant{a, c}}, {-2, 5, []logdata.Tenant{a, b, c}},
				{0, 0, nil}, {0, int64(32 * 24 * time.Hour), nil},
			} {
				form := url.Values{}
				if tc.end != 0 {
					form.Set("start", logdata.FormatTime(ns+tc.start))
					form.Set("end", logdata.FormatTime(ns+tc.end))
				}
				res, err := client.PostForm(front+"/select/tenant_ids", form)
				if err != nil {
					t.Fatal(err)
				}
				raw, err := io.ReadAll(res.Body)
				res.Body.Close()
				if err != nil {
					t.Fatal(err)
				}
				if tc.want == nil {
					if res.StatusCode < 400 || bytes.Contains(raw, []byte("account_id")) {
						t.Fatalf("unsafe discovery HTTP %d", res.StatusCode)
					}
					continue
				}
				var got []logdata.Tenant
				if res.StatusCode != 200 || json.Unmarshal(raw, &got) != nil || got == nil || !slices.Equal(got, tc.want) {
					t.Fatalf("[%d,%d): HTTP %d, got %v, want %v", tc.start, tc.end, res.StatusCode, got, tc.want)
				}
			}
		})
	}
}
