package cluster

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestStrictInsertRequiresReceipt(t *testing.T) {
	for _, mode := range []string{"old", "rewritten", "legacy-ack", "wrong-count", "trailing", "truncated", "busy"} {
		t.Run(mode, func(t *testing.T) {
			var ordinary, requests atomic.Int32
			legacy := http.NewServeMux()
			(&Server{Write: func(context.Context, logdata.Tenant, []logdata.Row) error {
				ordinary.Add(1)
				return nil
			}}).Register(legacy)
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.URL.Path != rpcRoot+insertStrict {
					t.Errorf("unexpected path %s", r.URL.Path)
				}
				if mode == "old" || mode == "rewritten" {
					if mode == "rewritten" {
						r.URL.Path = rpcRoot + "insert"
					}
					legacy.ServeHTTP(w, r)
					return
				}
				w.Header().Set(versionHeader, wireVersion)
				w.Header().Set("Content-Type", mime)
				switch mode {
				case "legacy-ack":
					_ = writeJSON(w, msgEnd, completion{Stored: 1})
				case "wrong-count":
					_ = writeJSON(w, msgStrictEnd, 2)
				case "trailing":
					_ = writeJSON(w, msgStrictEnd, int(requests.Load()-1))
					_ = writeJSON(w, msgEnd, completion{})
				case "truncated":
					w.WriteHeader(200)
				case "busy":
					w.Header().Set("X-Open-VLogs-Retryable", "1")
					w.WriteHeader(http.StatusTooManyRequests)
				}
			}))
			defer peer.Close()
			var probes, stored atomic.Int32
			mux := http.NewServeMux()
			(&Server{WriteStrict: func(_ context.Context, id logdata.Tenant, rows []logdata.Row) error {
				if id != tenant {
					t.Error("wrong tenant", id)
				}
				probes.Add(1)
				stored.Add(int32(len(rows)))
				return nil
			}}).Register(mux)
			healthy := httptest.NewServer(mux)
			defer healthy.Close()
			c, err := New(Config{Nodes: []string{peer.URL, healthy.URL}, DisableInsertCompression: true})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			for _, rows := range [][]logdata.Row{nil, {event(1)}} {
				if err := c.WriteStrict(t.Context(), tenant, rows); err == nil {
					t.Fatalf("acknowledged %d rows", len(rows))
				}
			}
			if requests.Load() != 2 || probes.Load() != 2 || stored.Load() != 0 || ordinary.Load() != 0 {
				t.Fatalf("requests=%d probes=%d rerouted=%d ordinary=%d", requests.Load(), probes.Load(), stored.Load(), ordinary.Load())
			}
			for _, n := range c.Nodes() {
				if n.Active != 0 || n.ActiveInserts != 0 || n.Inserted != 0 || n.Rerouted != 0 {
					t.Fatal(n)
				}
			}
		})
	}
}

func TestStrictInsertVictoriaUnsupported(t *testing.T) {
	peer := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("strict write downgraded to VictoriaLogs insert")
	}))
	defer peer.Close()
	c, err := New(Config{VictoriaLogsInsert: []string{peer.URL}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, rows := range [][]logdata.Row{nil, {event(1)}} {
		if err := c.WriteStrict(t.Context(), tenant, rows); err == nil {
			t.Fatal("accepted unsupported destination")
		}
	}
}

func TestStrictInsertAdmission(t *testing.T) {
	var calls atomic.Int32
	var readOnly atomic.Bool
	peer := start(t, &Server{
		MaxInsertBytes: 1024,
		ReadOnly:       readOnly.Load,
		WriteStrict: func(context.Context, logdata.Tenant, []logdata.Row) error {
			calls.Add(1)
			return nil
		},
	})
	c := connect(t, peer)
	large := event(1)
	large.Fields["_msg"] = string(make([]byte, 4096))
	wrong := event(2)
	wrong.Fields["_stream_id"] = logdata.StreamID(logdata.Tenant{}, "{}")
	for _, row := range []logdata.Row{large, wrong} {
		if err := c.WriteStrict(t.Context(), tenant, []logdata.Row{row}); err == nil {
			t.Fatal("accepted an oversized or mismatched event")
		}
	}
	readOnly.Store(true)
	for _, rows := range [][]logdata.Row{nil, {event(3)}} {
		if err := c.WriteStrict(t.Context(), tenant, rows); err == nil {
			t.Fatal("read-only node acknowledged a strict write")
		}
	}
	if calls.Load() != 0 {
		t.Fatal("rejected strict inserts reached storage")
	}
}
