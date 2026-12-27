package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

const (
	hecEvent   = "/services/collector/event"
	hecPoll    = "/services/collector/ack"
	hecGUID    = "90d171c4-7975-4b1b-8a03-652416bc968d"
	hecChannel = "X-Splunk-Request-Channel"
	hecOne     = `{"event":"accepted"}`
)

func ackReceiver(t *testing.T, capacity int, write Sink) *jsonReceiver {
	t.Helper()
	a, err := NewSplunkACK(write, capacity, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return newJSONReceiver(&Server{SplunkACK: a, MaxConcurrent: 8})
}

func ackID(t *testing.T, w *httptest.ResponseRecorder) uint64 {
	t.Helper()
	var reply struct {
		Code int    `json:"code"`
		ID   uint64 `json:"ackId"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || w.Code != 200 || reply.Code != 0 || reply.ID == 0 || reply.ID >= 1<<53 {
		t.Fatalf("invalid HEC receipt, HTTP %d: %.256s", w.Code, w.Body.String())
	}
	return reply.ID
}

func pollACK(t *testing.T, h *jsonReceiver, path string, headers map[string]string, ids []uint64) map[uint64]bool {
	t.Helper()
	data, err := json.Marshal(map[string][]uint64{"acks": ids})
	if err != nil {
		t.Fatal(err)
	}
	w := h.request(t, http.MethodPost, path, string(data), headers)
	var reply struct {
		Acks map[uint64]bool `json:"acks"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil || w.Code != 200 || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("poll HTTP %d: %.256s", w.Code, w.Body.String())
	}
	for _, id := range ids {
		if _, found := reply.Acks[id]; !found {
			t.Fatalf("no result for %d", id)
		}
	}
	return reply.Acks
}

func TestSplunkACKAfterCommit(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("failure=%t", fail), func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			h := ackReceiver(t, 1, func(ctx context.Context, _ logdata.Tenant, rows []logdata.Row) error {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				if fail {
					return errors.New("synthetic storage failure")
				}
				return nil
			})
			headers := map[string]string{hecChannel: hecGUID}
			// Probe the reserved ID before the writer returns. Only a fully
			// committed request can become visible, even with the right owner.
			id := h.server.SplunkACK.next + 1
			done := make(chan *httptest.ResponseRecorder, 1)
			go func() { done <- h.request(t, "POST", hecEvent, hecOne, headers) }()
			select {
			case <-started:
			case <-done:
				t.Fatal("request ended before storage")
			case <-time.After(3 * time.Second):
				t.Fatal("writer never started")
			}
			poll := func() bool { return pollACK(t, h, hecPoll, headers, []uint64{id})[id] }
			if poll() {
				t.Fatal("confirmed while write was still blocked")
			}
			busy := h.request(t, "POST", hecEvent, hecOne, headers)
			if busy.Code != 503 || busy.Header().Get("Retry-After") == "" || !strings.Contains(busy.Body.String(), `"code":9`) {
				t.Fatalf("busy response %d %s", busy.Code, busy.Body)
			}
			unblock()
			w := <-done
			if fail {
				if w.Code != 503 || strings.Contains(w.Body.String(), "ackId") || poll() {
					t.Fatalf("acknowledged failed write: %d %s", w.Code, w.Body)
				}
			} else if ackID(t, w) != id || !poll() || poll() {
				t.Fatal("expected exactly one positive poll after success")
			}
			if len(h.rows) != 0 || h.server.SplunkACK.inFlight != 0 || len(h.server.SplunkACK.ready) != 0 {
				t.Fatal("leaked a reservation or used the normal writer")
			}
		})
	}
}

func TestSplunkACKOwnership(t *testing.T) {
	tenant := logdata.Tenant{Account: 28, Project: 4}
	rows := 0
	h := ackReceiver(t, 4, func(_ context.Context, got logdata.Tenant, rs []logdata.Row) error {
		if got != tenant {
			t.Fatal("unexpected tenant")
		}
		rows += len(rs)
		return nil
	})
	h.server.SplunkTenant = tenant
	headers := map[string]string{hecChannel: hecGUID, "Authorization": "Splunk synthetic-a", "Content-Encoding": "gzip"}
	event := ackID(t, h.request(t, "POST", hecEvent+"/1.0", hecOne+hecOne, headers))
	raw := ackID(t, h.request(t, "POST", "/insert/splunk/services/collector/raw?channel="+strings.ToUpper(hecGUID), "raw\n", map[string]string{"Authorization": headers["Authorization"]}))
	if event == raw || rows != 3 {
		t.Fatal("IDs should be per request")
	}
	ids := []uint64{event, raw, event, 0}
	for k, v := range map[string]string{
		"Authorization": "Splunk synthetic-b", hecChannel: "812a90f9-48ee-42a8-b5b7-cabbc03df223",
		"AccountID": "8", "ProjectID": "9",
	} {
		other := maps.Clone(headers)
		other[k] = v
		if got := pollACK(t, h, hecPoll, other, ids); got[event] || got[raw] {
			t.Fatalf("leaked ACK across %s", k)
		}
	}
	want := map[uint64]bool{event: true, raw: true, 0: false}
	if got := pollACK(t, h, "/insert/splunk"+hecPoll, headers, ids); !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := pollACK(t, h, hecPoll, headers, ids); got[event] || got[raw] || got[0] {
		t.Fatal("replayed ACK")
	}
}

func TestSplunkACKBoundaries(t *testing.T) {
	write := func(context.Context, logdata.Tenant, []logdata.Row) error { return nil }
	for _, tc := range []struct {
		sink  Sink
		count int
		ttl   time.Duration
	}{{nil, 0, 0}, {write, -1, 0}, {write, 1_000_001, 0}, {write, 2, -1}} {
		if _, err := NewSplunkACK(tc.sink, tc.count, tc.ttl); err == nil {
			t.Fatal("accepted invalid config")
		}
	}
	h := ackReceiver(t, 1, write)
	now := time.Unix(100, 0)
	h.server.SplunkACK.now = func() time.Time { return now }
	headers := map[string]string{hecChannel: hecGUID}
	send := func() *httptest.ResponseRecorder { return h.request(t, "POST", hecEvent, hecOne, headers) }
	id := ackID(t, send())
	now = now.Add(10*time.Minute - time.Nanosecond)
	if send().Code != 503 {
		t.Fatal("evicted a live receipt")
	}
	now = now.Add(time.Nanosecond)
	next := ackID(t, send())
	if id == next {
		t.Fatal("reused ID")
	}
	for _, bad := range []string{
		`{}`, `{"acks":[]}`, `{"acks":[null]}`, `{"acks":[1.1]}`, `{"acks":[-1]}`, `{"acks":["1"]}`,
		`{"acks":[1],"acks":[2]}`, `{"ack":[1]}`, `{"acks":[1],"other":false}`, `{"acks":[18446744073709551616]}`,
		`{"acks":[` + strings.Repeat("1,", 1024) + `1]}`, strings.Repeat(" ", 65536) + `{"acks":[1]}`,
		`{"acks":[` + strconv.FormatUint(next, 10) + `]}{}`,
	} {
		if w := h.request(t, "POST", hecPoll, bad, headers); w.Code != 400 {
			t.Fatalf("accepted invalid poll %.100s: HTTP %d", bad, w.Code)
		}
	}
	if got := pollACK(t, h, hecPoll, headers, []uint64{id, next}); got[id] || !got[next] {
		t.Fatal("expiration or malformed poll consumed wrong entry")
	}
}

func TestSplunkACKInvalid(t *testing.T) {
	writes := 0
	h := ackReceiver(t, 1, func(context.Context, logdata.Tenant, []logdata.Row) error { writes++; return nil })
	headers := map[string]string{hecChannel: hecGUID}
	for _, tc := range []struct {
		path, body string
		headers    map[string]string
		code       int
	}{
		{hecEvent, hecOne, nil, 10}, {hecPoll, `{"acks":[1]}`, nil, 10},
		{hecEvent, hecOne, map[string]string{hecChannel: "invalid"}, 11},
		{hecPoll + "?channel=" + hecGUID, `{"acks":[1]}`, headers, 11},
		{hecEvent + "?channel=" + hecGUID + "&channel=" + hecGUID, hecOne, nil, 11},
		{hecEvent + "?debug=1", hecOne, headers, 6}, {hecEvent, "", headers, 6},
		{hecEvent, hecOne + "{", headers, 6}, {hecEvent, hecOne + `{"time":"bad","event":"invalid"}`, headers, 6},
	} {
		w := h.request(t, "POST", tc.path, tc.body, tc.headers)
		if w.Code != 400 || !strings.Contains(w.Body.String(), fmt.Sprintf(`"code":%d`, tc.code)) || strings.Contains(w.Body.String(), "ackId") {
			t.Fatalf("invalid request %s HTTP %d: %s", tc.path, w.Code, w.Body)
		}
	}
	if writes != 0 || h.server.SplunkACK.inFlight != 0 || len(h.server.SplunkACK.ready) != 0 {
		t.Fatal("invalid request wrote or reserved a receipt")
	}
	if w := h.request(t, "GET", hecPoll, "", headers); w.Code != 405 {
		t.Fatal("polling must use POST")
	}
	// Unconfigured servers keep the original success body, even with GUIDs.
	normal := newJSONReceiver(&Server{})
	if w := normal.request(t, "POST", hecEvent, hecOne, headers); w.Code != 200 || w.Body.String() != `{"text":"Success","code":0}` {
		t.Fatal("changed default response")
	}
	if w := normal.request(t, "POST", hecPoll, `{"acks":[1]}`, headers); w.Code != 404 {
		t.Fatal("registered poll route without opt-in")
	}
}

func TestSplunkACKFinalBatchFailure(t *testing.T) {
	count := 0
	h := ackReceiver(t, 1, func(_ context.Context, _ logdata.Tenant, rows []logdata.Row) error {
		count += len(rows)
		if count > 1024 {
			return errors.New("last write failed")
		}
		return nil
	})
	headers := map[string]string{hecChannel: hecGUID}
	w := h.request(t, "POST", hecEvent, strings.Repeat(hecOne, 1025), headers)
	m := h.server.Metrics()["splunk"]
	if w.Code != 503 || count != 1025 || m.Ingested != 1024 || m.Failures != 1 || strings.Contains(w.Body.String(), "ackId") || len(h.server.SplunkACK.ready) != 0 || h.server.SplunkACK.inFlight != 0 {
		t.Fatalf("HTTP %d after %d rows; metrics %+v", w.Code, count, m)
	}
}

func TestSplunkACKDefaultReference(t *testing.T) {
	base, client := testoracle.Start(t)
	call := func(path, body string) (int, string) {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set(hecChannel, hecGUID)
		r.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		reply, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, strings.TrimSpace(string(reply))
	}
	normal := newJSONReceiver(&Server{})
	for _, prefix := range []string{"", "/insert/splunk"} {
		w := normal.request(t, "POST", prefix+hecEvent, hecOne, map[string]string{hecChannel: hecGUID})
		if code, body := call(prefix+hecEvent, hecOne); code != w.Code || body != w.Body.String() {
			t.Fatalf("default reference HTTP %d %q, local %d %q", code, body, w.Code, w.Body)
		}
		if code, body := call(prefix+hecPoll, `{"acks":[1]}`); code/100 == 2 {
			t.Fatalf("reference enabled ACK unexpectedly: %d %.128s", code, body)
		}
	}
}

func TestSplunkACKPinnedTenantAndConcurrentClaims(t *testing.T) {
	tenant := logdata.Tenant{Account: 77, Project: 42}
	h := ackReceiver(t, 2, func(_ context.Context, got logdata.Tenant, _ []logdata.Row) error {
		if got != tenant {
			t.Fatalf("write policy tenant %v became %v", tenant, got)
		}
		return nil
	})
	h.server.SplunkTenant = logdata.Tenant{Account: 7, Project: 8}
	request := func(owner logdata.Tenant, path, body string) *httptest.ResponseRecorder {
		ctx := WithWritePolicy(t.Context(), owner, nil)
		r := httptest.NewRequestWithContext(ctx, "POST", path, strings.NewReader(body))
		r.Header.Set(hecChannel, hecGUID)
		w := httptest.NewRecorder()
		h.mux.ServeHTTP(w, r)
		return w
	}
	id := ackID(t, request(tenant, hecEvent, hecOne))
	poll := fmt.Sprintf(`{"acks":[%d]}`, id)
	if w := request(h.server.SplunkTenant, hecPoll, poll); w.Code != 200 || !strings.Contains(w.Body.String(), ":false") {
		t.Fatal("the default tenant claimed a pinned receipt")
	}
	const readers = 6
	claims := make(chan *httptest.ResponseRecorder, readers)
	for range readers {
		go func() { claims <- request(tenant, hecPoll, poll) }()
	}
	confirmed := 0
	for range readers {
		w := <-claims
		if w.Code != 200 {
			t.Fatalf("concurrent poll HTTP %d", w.Code)
		}
		if strings.Contains(w.Body.String(), ":true") {
			confirmed++
		}
	}
	if confirmed != 1 {
		t.Fatalf("got %d positive polls for one receipt", confirmed)
	}
}
