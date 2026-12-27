package collector

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/mirror"
)

func mirrorQueue(t *testing.T, workers int, flush time.Duration) (*Queue, *receiver, *receiver, mirror.Request) {
	t.Helper()
	a, b := &receiver{}, &receiver{}
	for _, r := range []*receiver{a, b} {
		// Register the native route behind the test receiver's status gate.
		n := &ingest.Server{Write: func(_ context.Context, id logdata.Tenant, rows []logdata.Row) error {
			r.mu.Lock()
			defer r.mu.Unlock()
			for _, row := range rows {
				r.events = append(r.events, received{id, row})
			}
			return nil
		}}
		mux := http.NewServeMux()
		n.RegisterNative(mux)
		r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			r.requests.Add(1)
			if code := r.status.Load(); code != 0 {
				w.WriteHeader(int(code))
				return
			}
			mux.ServeHTTP(w, req)
		}))
		t.Cleanup(r.server.Close)
	}
	d1, d2 := a.destination(), b.destination()
	d1.URL += "/insert/native"
	d2.URL += "/insert/multitenant/native"
	t.Setenv("OV_QUEUE_CONTROL", rand.Text())
	q, err := (RelayOptions{MirrorKey: Secret{Env: "OV_QUEUE_CONTROL"}}).Open(Config{Dir: t.TempDir(), Destinations: []Destination{d1, d2}, Queues: workers, FlushInterval: flush}, Auth{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stopQueue(q) })
	targets, err := mirror.Targets(b.server.URL, a.server.URL)
	if err != nil {
		t.Fatal(err)
	}
	return q, a, b, mirror.Request{Version: mirror.Version, Action: "begin", Targets: targets, HoldMillis: 15000}
}

func TestMirrorBarrierWhileSending(t *testing.T) {
	for _, workers := range []int{1, 4} {
		for _, delay := range []time.Duration{0, time.Minute} {
			t.Run(fmt.Sprintf("%d/%s", workers, delay), func(t *testing.T) {
				q, left, right, req := mirrorQueue(t, workers, delay)
				// Block before creating a connection. A lost response or an
				// upstream rejection would now invalidate verification.
				blocking := make(chan struct{})
				original := q.targets[1].client.Transport
				q.targets[1].client.Transport = mirrorTransport(func(r *http.Request) (*http.Response, error) {
					select {
					case <-blocking:
						return original.RoundTrip(r)
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
				})
				tenant := logdata.Tenant{Account: 9, Project: 1}
				publish := func(msg string, n int) {
					t.Helper()
					for range n {
						if err := q.Write(t.Context(), tenant, []logdata.Row{testRow(msg, "host")}); err != nil {
							t.Fatal(err)
						}
					}
				}
				publish("before", 10)
				if delay == 0 {
					eventually(t, func() bool { return len(left.read()) > 0 })
				}
				state, err := q.mirrorStep(req, req.Targets)
				if err != nil || state.Pending < 10 || !state.Healthy {
					t.Fatal("starting hold", err, state)
				}
				if _, err := q.mirrorStep(req, req.Targets); err == nil {
					t.Fatal("overlapping hold accepted")
				}
				req.ID = state.ID
				req.Action, req.HoldMillis = "status", 0
				publish("during", 7)
				close(blocking)
				eventually(t, func() bool {
					state, err = q.mirrorStep(req, req.Targets)
					if err != nil || !state.Healthy || state.Buffered != 7 {
						t.Fatal("state", state, err)
					}
					return state.Pending == 0
				})
				for _, dst := range []*receiver{left, right} {
					if len(dst.read()) != 10 {
						t.Fatalf("hold leaked %d rows", len(dst.read()))
					}
					for _, item := range dst.read() {
						if item.tenant != tenant || item.row.Fields["_msg"] != "before" {
							t.Fatal("wrong packet delivered")
						}
					}
				}
				stale := req
				stale.Action, stale.ID = "release", rand.Text()
				if _, err := q.mirrorStep(stale, req.Targets); err == nil {
					t.Fatal("foreign release accepted")
				}
				req.Action = "release"
				state, err = q.mirrorStep(req, req.Targets)
				if err != nil || !state.Released || !state.Healthy || state.Pending != 0 || state.Buffered != 7 {
					t.Fatal("release", err, state)
				}
				if _, err := q.mirrorStep(req, req.Targets); err == nil {
					t.Fatal("second release accepted")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				if err := q.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
				for _, dst := range []*receiver{left, right} {
					n := 0
					for _, item := range dst.read() {
						if item.row.Fields["_msg"] == "during" {
							n++
						}
					}
					if n != 7 || len(dst.read()) != 17 {
						t.Fatal("missing or duplicate packets after release", n)
					}
				}
			})
		}
	}
}

func TestMirrorExpirationAndShutdown(t *testing.T) {
	q, a, b, req := mirrorQueue(t, 2, 0)
	req.HoldMillis = 1000
	for _, expiry := range []bool{true, false} {
		state, err := q.mirrorStep(req, req.Targets)
		if err != nil {
			t.Fatal(err)
		}
		if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("queued", "a")}); err != nil {
			t.Fatal(err)
		}
		if expiry {
			eventually(t, func() bool { return len(a.read()) == 1 && len(b.read()) == 1 })
			stale := req
			stale.Action, stale.ID, stale.HoldMillis = "release", state.ID, 0
			if _, err := q.mirrorStep(stale, req.Targets); err == nil {
				t.Fatal("expired barrier verified")
			}
		} else {
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			if err := q.Shutdown(ctx); err != nil || len(a.read()) != 2 || len(b.read()) != 2 {
				t.Fatal("blocked shutdown", err)
			}
		}
	}
}

func TestMirrorAuthAndAdmission(t *testing.T) {
	q, _, _, req := mirrorQueue(t, 1, 0)
	ship, control := rand.Text(), rand.Text()
	t.Setenv("OV_SHIP", ship)
	t.Setenv("OV_MIRROR", control)
	shipping := Auth{Bearer: Secret{Env: "OV_SHIP"}}
	build := func(key Secret) (http.Handler, error) {
		return (RelayOptions{MirrorKey: key}).Handler(q, &ingest.Server{Write: q.Write}, shipping)
	}
	if _, err := build(shipping.Bearer); err == nil {
		t.Fatal("accepted ingest credential for control")
	}
	h, err := build(Secret{Env: "OV_MIRROR"})
	if err != nil {
		t.Fatal(err)
	}
	call := func(route string, request mirror.Request, code int, tokens ...string) mirror.State {
		data, _ := json.Marshal(request)
		r := httptest.NewRequest("POST", route, bytes.NewReader(data))
		for _, token := range tokens {
			r.Header.Add("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		if rec.Code != code || strings.Contains(rec.Body.String(), control) || strings.Contains(rec.Body.String(), ship) {
			t.Fatalf("response %d, expected %d", rec.Code, code)
		}
		var out mirror.State
		if code == 200 && json.Unmarshal(rec.Body.Bytes(), &out) != nil {
			t.Fatal("missing state")
		}
		return out
	}
	call(mirror.Path, req, 403)
	call(mirror.Path, req, 403, ship)
	call(mirror.Path, req, 403, control, control)
	call(mirror.Path+"?authKey="+control, req, 403)
	call("/insert/jsonline", req, 401, control)
	wrong := req
	wrong.Targets[0] = "other"
	call(mirror.Path, wrong, 409, control)
	wrong = req
	wrong.HoldMillis = 301000
	call(mirror.Path, wrong, 409, control)
	start := call(mirror.Path, req, 200, control)
	q.mu.Lock()
	q.targets[1].cfg.MaxDiskBytes = 1
	q.mu.Unlock()
	if err := q.Write(t.Context(), logdata.Tenant{}, []logdata.Row{testRow("refused", "host")}); !errors.Is(err, ErrFull) {
		t.Fatal("missing backpressure", err)
	}
	req.ID, req.Action, req.HoldMillis = start.ID, "release", 0
	call(mirror.Path, req, 409, control)
}

type mirrorTransport func(*http.Request) (*http.Response, error)

func (fn mirrorTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }
