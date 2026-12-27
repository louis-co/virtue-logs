package search

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestDelayedTailHandoff(t *testing.T) {
	f := setup(t)
	var clock atomic.Int64
	move := func(seconds int) { clock.Store(fixed.Add(time.Duration(seconds) * time.Second).UnixNano()) }
	move(0)
	f.srv.Now = func() time.Time { return time.Unix(0, clock.Load()) }
	for _, age := range []int{51, 50, 45, 35, 30, 20, 5} {
		stamp := fixed.Add(-time.Duration(age) * time.Second).UnixNano()
		f.write(t, customer, "delayed"+strconv.Itoa(age), stamp)
		f.write(t, logdata.Tenant{Account: 7, Project: 10}, "delayed-foreign", stamp)
	}
	ts := httptest.NewServer(f.mux)
	defer ts.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	args := url.Values{"query": {"_msg:delayed* | fields _time,_msg"}, "refresh_interval": {"10ms"}, "offset": {"30s"}, "start_offset": {"20s"}}
	req, err := http.NewRequestWithContext(ctx, "GET", ts.URL+"/select/logsql/tail?"+args.Encode(), nil)
	if err != nil {
		t.Fatal(err)
	}
	customer.SetHeaders(req.Header)
	res, err := ts.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("tail status %d", res.StatusCode)
	}
	dec := json.NewDecoder(res.Body)
	expect := func(names ...string) {
		t.Helper()
		for _, name := range names {
			var row map[string]string
			if err := dec.Decode(&row); err != nil || row["_msg"] != name || len(row) != 2 {
				t.Fatalf("expected %q, got %v: %v", name, row, err)
			}
		}
	}
	expect("delayed50", "delayed45", "delayed35", "delayed30")
	// A late arrival already eligible for delivery must precede pending
	// younger rows. An equal timestamp is not a duplicate identifier.
	f.write(t, customer, "delayed-late", fixed.Add(-time.Minute).UnixNano())
	expect("delayed-late")
	f.write(t, customer, "delayed-twin", fixed.Add(-20*time.Second).UnixNano())
	move(10)
	expect("delayed20", "delayed-twin")
	move(25)
	expect("delayed5")
}

func TestTailRejectsWrappedWindow(t *testing.T) {
	f := setup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	v := url.Values{"query": {"*"}, "offset": {"2000000h"}, "start_offset": {"2000000h"}}
	r := httptest.NewRequestWithContext(ctx, http.MethodGet, "/select/logsql/tail?"+v.Encode(), nil)
	customer.SetHeaders(r.Header)
	res := httptest.NewRecorder()
	f.mux.ServeHTTP(res, r)
	if res.Code != http.StatusBadRequest || !strings.Contains(res.Body.String(), "tail window") {
		t.Fatalf("got %d: %s", res.Code, res.Body.String())
	}
}

func clockBuffer(t *testing.T, query string, delay time.Duration, policy ...string) *tailBuffer {
	t.Helper()
	p, err := Compile(t.Context(), nil, Request{Tenant: customer, Now: fixed, liveClock: func() time.Time { return fixed }, Query: query, Policy: policy, filterTime: fixed.Add(-delay)})
	if err != nil {
		t.Fatal(err)
	}
	return &tailBuffer{plan: p}
}

func clockRow(msg string, age time.Duration) logdata.Row {
	stamp := fixed.Add(-age).UnixNano()
	return logdata.Row{Time: stamp, Fields: map[string]string{"_msg": msg, "_time": logdata.FormatTime(stamp)}}
}

func checkTick(t *testing.T, b *tailBuffer, elapsed, delay time.Duration, names ...string) []logdata.Row {
	t.Helper()
	var out []logdata.Row
	err := b.deliver(fixed.Add(elapsed), delay, math.MinInt64, func(rows []logdata.Row) error {
		out = append(out, rows...)
		return nil
	})
	if err != nil || len(out) != len(names) {
		t.Fatalf("tick at %s wanted %v, got %v, error %v", elapsed, names, out, err)
	}
	for i, name := range names {
		if out[i].Fields["_msg"] != name {
			t.Fatalf("tick at %s wanted %v, got %v", elapsed, names, out)
		}
	}
	if len(b.queued) == 0 && b.used != 0 {
		t.Fatalf("drained queue retained %d bytes", b.used)
	}
	return out
}

func TestTailClockAtDelivery(t *testing.T) {
	const s = time.Second
	b := clockBuffer(t, "_time:11s _msg:delayed* | filter _time:[now-10s,now] | math (now()-_time)/1s age | fields _time,_msg,age", 30*s)
	if err := b.add([]logdata.Row{clockRow("delayed36", 36*s), clockRow("delayed5", 5*s)}); err != nil {
		t.Fatal(err)
	}
	rows := checkTick(t, b, 0, 30*s, "delayed36")
	if rows[0].Fields["age"] != "36" {
		t.Fatal(rows)
	}
	if err := b.add([]logdata.Row{clockRow("delayed4", 4*s)}); err != nil {
		t.Fatal(err)
	}
	rows = checkTick(t, b, 27*s, 30*s, "delayed5", "delayed4")
	if rows[0].Fields["age"] != "32" || rows[1].Fields["age"] != "31" {
		t.Fatal(rows)
	}
	checkTick(t, b, 28*s, 30*s)

	// A policy is evaluated at wall-clock delivery, even for a late
	// arrival which passed both the delay and the policy at insertion.
	b = clockBuffer(t, "* | math (now()-_time)/1s age", 2*s, "_time:3s")
	if err := b.add([]logdata.Row{clockRow("expired", 2500*time.Millisecond), clockRow("visible", 1500*time.Millisecond)}); err != nil {
		t.Fatal(err)
	}
	rows = checkTick(t, b, s, 2*s, "visible")
	if rows[0].Fields["age"] != "2.5" {
		t.Fatal(rows)
	}
	checkTick(t, b, 10*s, 2*s)
	if len(b.queued) != 0 {
		t.Fatal("expired row retained beyond overlap")
	}

	b = clockBuffer(t, "*", 30*s, "_time:10s")
	if err := b.add([]logdata.Row{clockRow("expired", 33*s)}); err != nil {
		t.Fatal(err)
	}
	checkTick(t, b, 0, 30*s)
}

func TestTailOverlapAndSourceTime(t *testing.T) {
	const s = time.Second
	for _, query := range []string{"_time:5s offset 1s", "_time:>1s", "* | filter _time:>1s", "not _time:1s", "_time:>1s or _msg:=different"} {
		t.Run(query, func(t *testing.T) {
			b := clockBuffer(t, query, 2*s)
			if err := b.add([]logdata.Row{clockRow("soon", s)}); err != nil {
				t.Fatal(err)
			}
			checkTick(t, b, 1500*time.Millisecond, 2*s)
			checkTick(t, b, 3*s, 2*s, "soon")
			checkTick(t, b, 4*s, 2*s)
		})
	}
	b := clockBuffer(t, "* | time_add -20s", 30*s)
	if err := b.add([]logdata.Row{clockRow("source", 14*s)}); err != nil {
		t.Fatal(err)
	}
	checkTick(t, b, 0, 30*s)
	rows := checkTick(t, b, 16*s, 30*s, "source")
	if rows[0].Time != fixed.Add(-34*s).UnixNano() {
		t.Fatal(rows)
	}
	b = clockBuffer(t, "options(time_offset=20s) *", 15*s)
	b.plan.Request.Start, b.plan.Request.End = fixed.Add(-48*s).UnixNano(), fixed.Add(-31*s).UnixNano()
	if err := b.add([]logdata.Row{clockRow("inside", 52*s), clockRow("outside", 38*s), clockRow("end", 51*s)}); err != nil {
		t.Fatal(err)
	}
	checkTick(t, b, 0, 15*s, "inside")
	b = clockBuffer(t, "options(time_offset=3s) _time:10s", 0)
	if err := b.add([]logdata.Row{clockRow("shifted", s)}); err != nil {
		t.Fatal(err)
	}
	checkTick(t, b, 0, 0)
	checkTick(t, b, 3*s, 0, "shifted")
}

func TestTailQueueBudgetAndStaticRestrictions(t *testing.T) {
	const s = time.Second
	b := clockBuffer(t, "_time:10s _msg:allowed*", 30*s, "not _msg:allowedPrivate")
	rows := make([]logdata.Row, 10001)
	for i := range rows {
		rows[i] = clockRow("allowedPrivate", 2*s)
	}
	if err := b.add(rows); err != nil {
		t.Fatal(err)
	}
	if len(b.queued) != 0 || b.used != 0 {
		t.Fatal("retained rows rejected by policy")
	}
	for i := range rows {
		rows[i].Fields["_msg"] = "different"
	}
	if err := b.add(rows); err != nil {
		t.Fatal(err)
	}
	if len(b.queued) != 0 {
		t.Fatal("retained rows rejected by static conjunction")
	}
	for i := range rows {
		rows[i].Fields["_msg"] = "allowed"
	}
	if err := b.add(rows); err != nil {
		t.Fatal(err)
	}
	if err := b.add([]logdata.Row{clockRow("allowed-early", 35*s)}); err != nil {
		t.Fatal(err)
	}
	checkTick(t, b, 0, 30*s, "allowed-early")
	err := b.deliver(fixed.Add(29*s), 30*s, math.MinInt64, func([]logdata.Row) error { t.Fatal("wrote oversized batch"); return nil })
	if err == nil || !strings.Contains(err.Error(), "too many matching") {
		t.Fatalf("expected tick limit, got %v", err)
	}
	b = clockBuffer(t, "*", 30*s)
	b.plan.env.MaxBytes = estimate(rows[0])
	if err := b.add(rows[:2]); err == nil || len(b.queued) != 1 {
		t.Fatalf("missing byte limit %v", err)
	}
}
