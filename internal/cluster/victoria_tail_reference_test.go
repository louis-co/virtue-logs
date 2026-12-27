package cluster

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// The released live-tail frontend issues a series of ordinary bounded
// queries. Seed the exact boundaries of its first poll, then append events
// only after the public client has received the history.
func TestVictoriaTailReference(t *testing.T) {
	for _, plain := range []bool{false, true} {
		for _, projected := range []bool{false, true} {
			t.Run(fmt.Sprintf("plain=%t/projected=%t", plain, projected), func(t *testing.T) {
				vlTailReference(t, plain, projected)
			})
		}
	}
}

func vlTailReference(t *testing.T, plain, projected bool) {
	db, mux, token := vlDiscoveryStorage(t)
	a := logdata.Tenant{Account: 258, Project: 7}
	b := logdata.Tenant{Account: 258, Project: 8}
	var polls atomic.Int32
	first := make(chan [2]int64, 1)
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Inspect a copy. The real handler still authenticates and
		// parses the original request and generates every response.
		raw, err := io.ReadAll(io.LimitReader(r.Body, vlReadRequest+1))
		if err != nil {
			http.Error(w, "read failed", 400)
			return
		}
		copyReq := r.Clone(r.Context())
		copyReq.Body = io.NopCloser(bytes.NewReader(raw))
		r.Body = io.NopCloser(bytes.NewReader(raw))
		q, err := parseVLRead(r.Context(), copyReq, "query")
		if err != nil || r.URL.Path != rpcRoot+"select/query" || q.plain != plain || q.tenant != a {
			t.Errorf("unexpected tail RPC %s (%v)", r.URL.Path, err)
			http.Error(w, "unexpected poll", 400)
			return
		}
		if polls.Add(1) == 1 {
			start, end := q.filter.Start, q.filter.End
			if end-start != int64(30*time.Second)+1 {
				t.Errorf("first window spans %d ns", end-start)
			}
			for _, id := range []logdata.Tenant{a, b} {
				rows := []logdata.Row{
					vlDiscoveryRow(id, start-1, "too early"),
					vlDiscoveryRow(id, start, "first "+id.String()),
					vlDiscoveryRow(id, end-1, "last "+id.String()),
					vlDiscoveryRow(id, end-1, "last "+id.String()),
					vlDiscoveryRow(id, end, "next "+id.String()),
				}
				if projected {
					other := vlDiscoveryRow(id, start+1, "filtered out")
					other.Fields["host"] = "other"
					other.Fields["_stream"] = logdata.Stream(other.Fields, []string{"host"})
					other.Fields["_stream_id"] = logdata.StreamID(id, other.Fields["_stream"])
					rows = append(rows, other)
				}
				if err := db.WriteStrict(r.Context(), id, rows); err != nil {
					t.Error(err)
					http.Error(w, "fixture write", 500)
					return
				}
			}
			first <- [2]int64{start, end}
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(edge.Close)
	front, c := testoracle.StartWithFlags(t,
		"-storageNode="+strings.TrimPrefix(edge.URL, "http://"),
		"-storageNode.bearerToken="+token,
		"-insert.disable", "-search.allowPartialResponse=false",
		fmt.Sprintf("-select.disableCompression=%t", plain))
	query := "*"
	if projected {
		query = "host:=worker | fields _time, _msg, _stream_id"
	}
	params := url.Values{"query": {query}, "start_offset": {"30s"}, "offset": {"0s"}, "refresh_interval": {"100ms"}, "allow_partial_response": {"0"}}
	req, err := http.NewRequestWithContext(t.Context(), "GET", front+"/select/logsql/tail?"+params.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	a.SetHeaders(req.Header)
	res, err := c.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != 200 || res.Header.Get("Content-Type") != "application/x-ndjson" {
		t.Fatalf("tail HTTP %d %s", res.StatusCode, res.Header.Get("Content-Type"))
	}
	d := json.NewDecoder(res.Body)
	next := func(ns int64, msg string) {
		t.Helper()
		var got map[string]string
		if err := d.Decode(&got); err != nil {
			t.Fatalf("missing %q: %v", msg, err)
		}
		want := vlDiscoveryRow(a, ns, msg).Fields
		if projected {
			delete(want, "host")
			delete(want, "_stream")
		}
		if !maps.Equal(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	select {
	case bounds := <-first:
		start, end := bounds[0], bounds[1]
		next(start, "first "+a.String())
		next(end-1, "last "+a.String())
		next(end-1, "last "+a.String())
		next(end, "next "+a.String())
	case <-time.After(2 * time.Second):
		t.Fatal("missing initial storage query")
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	ns := time.Now().UnixNano()
	for _, id := range []logdata.Tenant{b, a} {
		row := vlDiscoveryRow(id, ns, "live "+id.String())
		if err := db.WriteStrict(t.Context(), id, []logdata.Row{row, row, vlDiscoveryRow(id, ns+1, "fence "+id.String())}); err != nil {
			t.Fatal(err)
		}
	}
	next(ns, "live "+a.String())
	next(ns, "live "+a.String())
	next(ns+1, "fence "+a.String())
	if polls.Load() < 3 {
		t.Fatalf("expected repeated storage polls, got %d", polls.Load())
	}
}

func TestVictoriaTailReferenceDenials(t *testing.T) {
	db, mux, token := vlDiscoveryStorage(t)
	id := logdata.Tenant{Account: 258, Project: 7}
	row := vlDiscoveryRow(id, time.Now().Add(-time.Second).UnixNano(), "private-event")
	if err := db.WriteStrict(t.Context(), id, []logdata.Row{row}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, auth, hidden string
		status             int
	}{
		{"hidden-label", token, "host", 400},
		{"unauthorized", rand.Text(), "", 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var status atomic.Int32
			edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, r)
				status.Store(int32(rec.Code))
				for k, v := range rec.Header() {
					w.Header()[k] = v
				}
				w.WriteHeader(rec.Code)
				_, _ = w.Write(rec.Body.Bytes())
			}))
			t.Cleanup(edge.Close)
			front, c := testoracle.StartWithFlags(t, "-storageNode="+strings.TrimPrefix(edge.URL, "http://"), "-storageNode.bearerToken="+tc.auth, "-insert.disable", "-search.allowPartialResponse=false")
			params := url.Values{"query": {"*"}, "start_offset": {"30s"}, "offset": {"0s"}, "refresh_interval": {"100ms"}, "allow_partial_response": {"0"}}
			if tc.hidden != "" {
				params.Set("hidden_fields_filters", tc.hidden)
			}
			req, err := http.NewRequestWithContext(t.Context(), "GET", front+"/select/logsql/tail?"+params.Encode(), nil)
			if err != nil {
				t.Fatal(err)
			}
			id.SetHeaders(req.Header)
			res, err := c.Do(req)
			if err != nil {
				t.Fatal(err, status.Load())
			}
			defer res.Body.Close()
			raw, err := io.ReadAll(io.LimitReader(res.Body, 4096))
			if err != nil || res.StatusCode < 400 || int(status.Load()) != tc.status ||
				bytes.Contains(raw, []byte(row.Fields["_msg"])) || bytes.Contains(raw, []byte(row.Fields["host"])) ||
				bytes.Contains(raw, []byte(row.Fields["_stream_id"])) || bytes.Contains(raw, []byte(tc.auth)) {
				t.Fatalf("tail denial HTTP %d, storage HTTP %d, bytes=%d, err=%v", res.StatusCode, status.Load(), len(raw), err)
			}
		})
	}
}
