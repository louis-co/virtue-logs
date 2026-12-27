package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestFrameSelection(t *testing.T) {
	for _, plain := range []bool{true, false} {
		for _, data := range [][]byte{nil, []byte("large " + strings.Repeat("aaa", 1000))} {
			var b bytes.Buffer
			var w io.Writer = &b
			if plain {
				w = uncompressed{w}
			}
			if err := writeFrame(w, msgHeartbeat, data); err != nil {
				t.Fatal(err)
			}
			if (b.Bytes()[0]&rawFlag != 0) != plain {
				t.Fatal("wrong encoding")
			}
			if len(data) > 0 {
				if _, _, err := readBoundedFrame(bytes.NewReader(b.Bytes()), int64(len(data))-1); !errors.Is(err, errOversized) {
					t.Fatal(err)
				}
			}
			bad := bytes.Clone(b.Bytes())
			bad[len(bad)-1] ^= 1
			if _, _, err := readFrame(bytes.NewReader(bad)); err == nil {
				t.Fatal("checksum failed")
			}
			k, got, err := readFrame(&b)
			if err != nil || k != msgHeartbeat || !bytes.Equal(got, data) {
				t.Fatal(k, err)
			}
		}
	}
}

func TestNegotiatedEncoding(t *testing.T) {
	for _, insertRaw := range []bool{true, false} {
		for _, selectRaw := range []bool{true, false} {
			t.Run(fmt.Sprintf("insert=%t/select=%t", insertRaw, selectRaw), func(t *testing.T) {
				db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				mux := http.NewServeMux()
				(&Server{Reader: db, Write: db.Write}).Register(mux)
				var sawInsert, sawSelect atomic.Bool
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					b, err := io.ReadAll(r.Body)
					if err != nil || len(b) < 9 {
						t.Errorf("bad body: %v", err)
						return
					}
					r.Body = io.NopCloser(bytes.NewReader(b))
					if strings.HasSuffix(r.URL.Path, "/insert") {
						sawInsert.Store(true)
						if (b[0]&rawFlag != 0) != insertRaw {
							t.Error("wrong request compression")
						}
					}
					rr := httptest.NewRecorder()
					mux.ServeHTTP(rr, r)
					if strings.HasSuffix(r.URL.Path, "/select/scan") {
						sawSelect.Store(true)
						if rr.Body.Len() < 9 || (rr.Body.Bytes()[0]&rawFlag != 0) != selectRaw {
							t.Error("wrong response compression")
						}
					}
					for k, v := range rr.Header() {
						w.Header()[k] = v
					}
					w.WriteHeader(rr.Code)
					_, _ = io.Copy(w, rr.Body)
				}))
				defer server.Close()
				c, err := New(Config{Nodes: []string{server.URL}, DisableInsertCompression: insertRaw, DisableSelectCompression: selectRaw})
				if err != nil {
					t.Fatal(err)
				}
				defer c.Close()
				expected := []logdata.Row{event(1)}
				if err := c.Write(t.Context(), tenant, expected); err != nil {
					t.Fatal(err)
				}
				var rows []logdata.Row
				if err := c.Scan(t.Context(), tenant, store.ScanOptions{}, func(batch []logdata.Row) error { rows = append(rows, batch...); return nil }); err != nil {
					t.Fatal(err)
				}
				if !sawInsert.Load() || !sawSelect.Load() || !reflect.DeepEqual(rows, expected) {
					t.Fatal("bad roundtrip", rows)
				}
			})
		}
	}
}

func TestInsertLimitBeforeCommit(t *testing.T) {
	var count atomic.Int64
	node := start(t, &Server{MaxInsertBytes: 8192, Write: func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		count.Add(int64(len(rows)))
		return nil
	}})
	large := event(0)
	large.Fields["_msg"] = strings.Repeat("A", 32<<10)
	for _, raw := range []bool{false, true} {
		var body bytes.Buffer
		var frames io.Writer = &body
		if raw {
			frames = uncompressed{frames}
		}
		if err := writeJSON(frames, msgRequest, request{Tenant: tenant}); err != nil {
			t.Fatal(err)
		}
		if err := writeRows(frames, []logdata.Row{large}); err != nil {
			t.Fatal(err)
		}
		if (body.Len() > 8192) != raw {
			t.Fatalf("wire size=%d", body.Len())
		}
		for _, chunked := range []bool{false, true} {
			r, err := http.NewRequestWithContext(t.Context(), "POST", node.URL+rpcRoot+"insert", bytes.NewReader(body.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			if chunked {
				r.ContentLength = -1
			}
			r.Header.Set(versionHeader, wireVersion)
			r.Header.Set("Content-Type", mime)
			r.Header.Set(hopHeader, "1")
			resp, err := node.Client().Do(r)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != 413 || count.Load() != 0 {
				t.Fatal(resp.StatusCode, count.Load())
			}
		}
	}
	if err := connect(t, node).Write(t.Context(), tenant, []logdata.Row{event(2)}); err != nil || count.Load() != 1 {
		t.Fatal(err, count.Load())
	}
}

func TestInsertRerouteAndWait(t *testing.T) {
	write := func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error { return nil }
	c, err := New(Config{Nodes: []string{start(t, &Server{Write: write}).URL, start(t, &Server{Write: write}).URL}, InsertConcurrency: 1, MaxConcurrent: 5})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	a, b := c.nodes[0], c.nodes[1]
	if cap(a.writes) != 1 || cap(a.slots) != 5 {
		t.Fatal("write and read limits not independent")
	}
	a.writes <- struct{}{}
	if err := c.Write(t.Context(), tenant, []logdata.Row{event(0)}); err != nil {
		t.Fatal(err)
	}
	if a.reroutes.Load() != 1 || b.stored.Load() != 1 || a.failures.Load() != 0 {
		t.Fatal(c.Nodes())
	}
	b.writes <- struct{}{}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := c.Write(ctx, tenant, []logdata.Row{event(1)}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if len(a.writes) != 1 || len(b.writes) != 1 || a.calls.Load() != 0 || b.calls.Load() != 1 {
		t.Fatal("slot leaked")
	}
	done := make(chan error, 1)
	go func() { done <- c.Write(t.Context(), tenant, []logdata.Row{event(2)}) }()
	<-b.writes
	select {
	case err := <-done:
		if err != nil || b.stored.Load() != 2 || a.reroutes.Load() != 2 {
			t.Fatal(err, c.Nodes())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("writer blocked despite an available slot")
	}
	<-a.writes
	// A refused target is ineligible during the remainder of the same call.
	b.writes <- struct{}{}
	ctx2, cancel2 := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel2()
	if _, err := c.reserve(ctx2, 0, []bool{true, false}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	<-b.writes
}

func TestSplitLargeInsert(t *testing.T) {
	var n atomic.Int64
	c := connect(t, start(t, &Server{Write: func(ctx context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		n.Add(int64(len(rows)))
		return nil
	}}))
	rows := make([]logdata.Row, maxRows+1)
	row := event(1)
	for i := range rows {
		rows[i] = row
	}
	if err := c.Write(t.Context(), tenant, rows); err != nil || n.Load() != int64(len(rows)) || c.Nodes()[0].Requests != 2 {
		t.Fatal(err, n.Load(), c.Nodes())
	}
}
