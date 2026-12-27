package cluster

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

type deleteStub struct {
	mu    sync.Mutex
	tasks []deletion.Task
	calls []deleteRequest
	hops  []int
	err   error
}

func (d *deleteStub) record(ctx context.Context, method string, task deletion.Task) {
	d.calls = append(d.calls, deleteRequest{Method: method, Task: task})
	hops, _ := ctx.Value(hopKey{}).(int)
	d.hops = append(d.hops, hops)
}

func (d *deleteStub) Submit(ctx context.Context, task deletion.Task) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.record(ctx, submitTask, task)
	if d.err == nil {
		d.tasks = append(d.tasks, task)
	}
	return d.err
}

func (d *deleteStub) Active(ctx context.Context, tenant logdata.Tenant) ([]deletion.Task, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.record(ctx, activeTasks, deletion.Task{Tenant: tenant})
	return slices.Clone(d.tasks), d.err
}

func (d *deleteStub) Stop(ctx context.Context, tenant logdata.Tenant, id int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.record(ctx, stopTask, deletion.Task{Tenant: tenant, ID: id})
	if d.err == nil {
		d.tasks = slices.DeleteFunc(d.tasks, func(task deletion.Task) bool {
			return task.Tenant == tenant && task.ID == id
		})
	}
	return d.err
}

func (d *deleteStub) check(t *testing.T, hops int, want ...deleteRequest) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if !slices.Equal(d.calls, want) || slices.ContainsFunc(d.hops, func(h int) bool { return h != hops }) {
		t.Fatalf("calls %v at hops %v, want %v at hop %d", d.calls, d.hops, want, hops)
	}
}

func syntheticDelete() deletion.Task {
	return deletion.Task{ID: 1780000000000000123, Tenant: tenant, Filter: "_time:5m host:=worker"}
}

func TestDeleteQueueCascade(t *testing.T) {
	task := syntheticDelete()
	first, last := task, task
	first.ID--
	last.ID++
	last.Filter = "name:=日本語"
	a, b := &deleteStub{tasks: []deletion.Task{last, first}}, &deleteStub{tasks: []deletion.Task{last}}
	inner := connect(t, start(t, &Server{Deletes: a}), start(t, &Server{Deletes: b}))
	edge := connect(t, start(t, &Server{Deletes: inner}))
	ctx := t.Context()
	if err := edge.Submit(ctx, task); err != nil {
		t.Fatal(err)
	}
	if got, err := edge.Active(ctx, tenant); err != nil || !slices.Equal(got, []deletion.Task{first, task, last}) {
		t.Fatalf("merged tasks %v, error %v", got, err)
	}
	for range 2 {
		if err := edge.Stop(ctx, tenant, task.ID); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := edge.Active(ctx, tenant); err != nil || !slices.Equal(got, []deletion.Task{first, last}) {
		t.Fatalf("remaining tasks %v, error %v", got, err)
	}
	// The last allowed hop reaches the intermediary but cannot be forwarded.
	if err := edge.Submit(context.WithValue(ctx, hopKey{}, maxHops-1), task); err == nil {
		t.Fatal("accepted excessive hop count")
	}
	list := deleteRequest{activeTasks, deletion.Task{Tenant: tenant}}
	stop := deleteRequest{stopTask, deletion.Task{ID: task.ID, Tenant: tenant}}
	for _, d := range []*deleteStub{a, b} {
		d.check(t, 2, deleteRequest{submitTask, task}, list, stop, stop, list)
	}
}

func TestDeleteQueueMixedNodes(t *testing.T) {
	task := syntheticDelete()
	var syncCalls atomic.Int64
	old := start(t, &Server{Delete: func(context.Context, logdata.Tenant, string, time.Time) (int64, error) {
		syncCalls.Add(1)
		return 0, nil
	}})
	offline := start(t, &Server{})
	offline.Close()
	failed := start(t, &Server{Deletes: &deleteStub{err: errors.New("journal unavailable")}})
	for name, peer := range map[string]*httptest.Server{"unsupported": old, "offline": offline, "error": failed} {
		t.Run(name, func(t *testing.T) {
			d := &deleteStub{}
			client := connect(t, peer, start(t, &Server{Deletes: d}))
			if err := client.Submit(t.Context(), task); err == nil {
				t.Fatal("accepted partial submission")
			}
			if got, err := client.Active(t.Context(), tenant); err == nil || got != nil {
				t.Fatalf("returned partial list %v, %v", got, err)
			}
			if err := client.Stop(t.Context(), tenant, task.ID); err == nil {
				t.Fatal("accepted partial stop")
			}
			d.check(t, 1, deleteRequest{submitTask, task},
				deleteRequest{activeTasks, deletion.Task{Tenant: tenant}},
				deleteRequest{stopTask, deletion.Task{ID: task.ID, Tenant: tenant}})
		})
	}
	if syncCalls.Load() != 0 {
		t.Fatal("fell back to synchronous deletion")
	}
}

func TestDeleteQueueNoReplay(t *testing.T) {
	task := syntheticDelete()
	for _, scenario := range []string{"lost", "retryable", "old end", "wrong ID", "wrong operation"} {
		t.Run(scenario, func(t *testing.T) {
			var attempts atomic.Int64
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				attempts.Add(1)
				w.Header().Set(versionHeader, wireVersion)
				w.Header().Set("Content-Type", mime)
				ack := deleteEnd{Request: deleteRequest{submitTask, task}}
				switch scenario {
				case "lost":
					panic(http.ErrAbortHandler)
				case "retryable":
					w.Header().Set("X-Open-VLogs-Retryable", "1")
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				case "old end":
					_ = writeJSON(w, msgEnd, completion{})
					return
				case "wrong ID":
					ack.Request.Task.ID++
				case "wrong operation":
					ack.Request.Method = stopTask
				}
				_ = writeJSON(w, msgDeleteEnd, ack)
			}))
			defer peer.Close()
			d := &deleteStub{}
			inner := connect(t, start(t, &Server{Deletes: d}), peer)
			edge := connect(t, start(t, &Server{Deletes: inner}))
			if err := edge.Submit(t.Context(), task); err == nil || attempts.Load() != 1 {
				t.Fatalf("attempts %d, error %v", attempts.Load(), err)
			}
			d.check(t, 2, deleteRequest{submitTask, task})
		})
	}
}

func TestDeleteQueueInvalidActive(t *testing.T) {
	task := syntheticDelete()
	conflict := task
	conflict.Filter = "*"
	c := connect(t, start(t, &Server{Deletes: &deleteStub{tasks: []deletion.Task{task}}}),
		start(t, &Server{Deletes: &deleteStub{tasks: []deletion.Task{conflict}}}))
	if got, err := c.Active(t.Context(), tenant); err == nil || got != nil {
		t.Fatalf("accepted conflicting filters %v, %v", got, err)
	}

	for _, scenario := range []string{"tenant", "ID", "filter", "missing tenant", "duplicate ID", "truncated", "wrong count", "trailing", "old completion", "missing count", "oversized"} {
		t.Run(scenario, func(t *testing.T) {
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(versionHeader, wireVersion)
				w.Header().Set("Content-Type", mime)
				// Tenant 0:0 must be explicitly encoded too.
				item := deletion.Task{ID: task.ID, Filter: task.Filter}
				end := deleteEnd{Request: deleteRequest{Method: activeTasks}, Count: 1}
				switch scenario {
				case "tenant":
					item.Tenant = tenant
				case "ID":
					item.ID = 0
				case "filter":
					item.Filter = " "
				case "oversized":
					item.Filter = strings.Repeat("x", maxDeleteFilter+1)
				case "wrong count":
					end.Count++
				case "old completion":
					_ = writeJSON(w, msgEnd, completion{})
					return
				case "missing count":
					_ = writeJSON(w, msgDeleteEnd, map[string]any{"Request": end.Request})
					return
				}
				raw, _ := json.Marshal(item)
				switch scenario {
				case "missing tenant":
					raw = bytes.Replace(raw, []byte(`"tenant":{"account_id":0,"project_id":0},`), nil, 1)
				case "duplicate ID":
					raw = bytes.Replace(raw, []byte(`"id":`), []byte(`"id":1,"id":`), 1)
				}
				_ = writeFrame(w, msgDeleteTask, raw)
				if scenario == "truncated" {
					return
				}
				_ = writeJSON(w, msgDeleteEnd, end)
				if scenario == "trailing" {
					_ = writeJSON(w, msgDeleteEnd, end)
				}
			}))
			defer peer.Close()
			if got, err := connect(t, peer).Active(t.Context(), logdata.Tenant{}); err == nil || got != nil {
				t.Fatalf("malformed list %v, %v", got, err)
			}
		})
	}
}

type slowDelete struct {
	deleteStub
	canceled chan error
}

func (d *slowDelete) Submit(ctx context.Context, task deletion.Task) error {
	if err := d.deleteStub.Submit(ctx, task); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		d.canceled <- ctx.Err()
		return ctx.Err()
	case <-time.After(3 * time.Second):
		return errors.New("missing cancellation")
	}
}

func TestDeleteQueueTimeout(t *testing.T) {
	slow := &slowDelete{canceled: make(chan error, 1)}
	inner := connect(t, start(t, &Server{Deletes: slow}))
	edge := connect(t, start(t, &Server{Deletes: inner}))
	edge.timeout = 200 * time.Millisecond
	task := syntheticDelete()
	if err := edge.Submit(t.Context(), task); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline not enforced: %v", err)
	}
	select {
	case err := <-slow.canceled:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout did not cancel the downstream request")
	}
	slow.check(t, 2, deleteRequest{submitTask, task})
	// The downstream HTTP handler may observe cancellation just before
	// its caller frees the slot. Synchronize on the sole available slot.
	select {
	case inner.nodes[0].slots <- struct{}{}:
		<-inner.nodes[0].slots
	case <-time.After(time.Second):
		t.Fatal("downstream slot was not released")
	}
	for _, client := range []*Client{edge, inner} {
		if n := client.Nodes()[0]; n.Active != 0 || n.Requests != 1 || n.Rerouted != 0 {
			t.Fatalf("timeout left unexpected node state %+v", n)
		}
	}
}

func TestDeleteQueueAdmission(t *testing.T) {
	d := &deleteStub{}
	mux := http.NewServeMux()
	(&Server{Deletes: d, VictoriaDelete: func(http.ResponseWriter, *http.Request) {
		t.Fatal("queue RPC dispatched to multipart handler")
	}}).Register(mux)
	task := syntheticDelete()
	raw, _ := json.Marshal(deleteRequest{submitTask, task})
	for _, scenario := range []string{"legacy", "multipart", "wrong path", "missing tenant", "empty filter", "trailing", "oversized", "zero ID"} {
		t.Run(scenario, func(t *testing.T) {
			data := raw
			kind := msgDeleteRequest
			path := submitTask
			want := http.StatusBadRequest
			switch scenario {
			case "legacy":
				kind = msgRequest
			case "multipart":
				want = http.StatusUpgradeRequired
			case "wrong path":
				path = stopTask
			case "missing tenant":
				data = bytes.Replace(data, []byte(`"tenant":{"account_id":4,"project_id":14},`), nil, 1)
			case "empty filter":
				data = bytes.Replace(data, []byte(task.Filter), nil, 1)
			case "oversized":
				data = bytes.Repeat([]byte("a"), maxDeleteFrame+1)
				want = http.StatusRequestEntityTooLarge
			case "zero ID":
				data, _ = json.Marshal(deleteRequest{submitTask, deletion.Task{Tenant: tenant, Filter: "*"}})
			}
			var body bytes.Buffer
			if err := writeFrame(&body, kind, data); err != nil {
				t.Fatal(err)
			}
			if scenario == "trailing" {
				body.WriteByte(0)
			}
			r := httptest.NewRequest(http.MethodPost, rpcRoot+path, &body)
			if scenario == "multipart" {
				r.Header.Set("Content-Type", "multipart/form-data; boundary=test")
			} else {
				r.Header.Set("Content-Type", mime)
				r.Header.Set(versionHeader, wireVersion)
				r.Header.Set(hopHeader, "1")
			}
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != want {
				t.Fatalf("HTTP %d, want %d", w.Code, want)
			}
		})
	}
	d.check(t, 1)
}

func TestDeleteQueueProfile(t *testing.T) {
	d := &deleteStub{}
	mux := http.NewServeMux()
	(&Server{Deletes: d}).Register(mux)
	key := "Bearer " + rand.Text()
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != key {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer peer.Close()
	task := deletion.Task{ID: 1<<63 - 1, Filter: strings.Repeat("<", maxDeleteFilter)}
	if err := connect(t, peer).Submit(t.Context(), task); err == nil {
		t.Fatal("anonymous submission accepted")
	}
	var calls atomic.Int64
	client, err := New(Config{Nodes: []string{peer.URL}, Profiles: []Profile{{Authorization: func() (string, error) {
		calls.Add(1)
		return key, nil
	}}}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if err := client.Submit(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	if got, err := client.Active(t.Context(), task.Tenant); err != nil || !slices.Equal(got, []deletion.Task{task}) {
		t.Fatalf("bad round trip at filter size limit: %v", err)
	}
	if err := client.Stop(t.Context(), task.Tenant, task.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := client.Active(t.Context(), task.Tenant); err != nil || got == nil || len(got) != 0 || calls.Load() != 4 {
		t.Fatalf("expected empty list, got %v, err %v, auth calls %d", got, err, calls.Load())
	}
}
