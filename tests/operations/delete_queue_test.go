package operations_test

import (
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

func (e engine) deleteQueue(t *testing.T) {
	t.Run("Cutoff", e.deleteCutoff)
	if !e.reference {
		t.Run("Restart", e.deleteRestart)
		t.Run("PartialSubmission", e.deletePartialSubmission)
	}
}

func (e engine) deleteCutoff(t *testing.T) {
	s := e.start(t, t.TempDir(), "-delete.enable", "-futureRetention=1d")
	now := time.Now().UTC()
	past := id(now.Add(-time.Hour), "cutoff", "past", 1)
	future := id(now.Add(time.Hour), "cutoff", "future", 2)
	rows := []event{past, future}
	for _, tenant := range []string{primary, other} {
		s.insert(t, tenant, rows...)
	}
	s.post(t, "force_flush")
	verifyEvents(t, s.query(t, primary, "*"), rows, false)

	// Prove the future-only filter actually selects the protected event.
	futureRange := "_time:[" + now.Add(30*time.Minute).Format(time.RFC3339) + "," + now.Add(2*time.Hour).Format(time.RFC3339) + ")"
	verifyEvents(t, s.query(t, primary, futureRange), []event{future}, false)
	for _, filter := range []string{"*", futureRange} {
		before := time.Now()
		task := s.runDelete(t, filter)
		deleteTime(t, task.ID, before)
		poll(t, "deletion of "+filter, func() bool { return len(s.active(t)) == 0 })
		verifyEvents(t, s.query(t, primary, "*"), []event{future}, e.reference)
		verifyEvents(t, s.query(t, other, "*"), rows, false)
		s.stopDelete(t, primary, task.ID)
		s.stopDelete(t, primary, task.ID)
	}
}

func (e engine) deleteRestart(t *testing.T) {
	dir := t.TempDir()
	s := e.start(t, dir, "-delete.enable")
	now := time.Now().Add(-time.Hour)
	rows := []event{id(now, "queue", "erase", 1), id(now.Add(time.Second), "queue", "cancel", 2)}
	for _, tenant := range []string{primary, other} {
		s.insert(t, tenant, rows...)
	}
	s.post(t, "force_flush")
	s.stop(t)

	// Exercise a real failed execution, without exhausting the test host's disk.
	const pressure = "-storage.minFreeDiskSpaceBytes=4611686018427387904"
	s = e.start(t, dir, "-delete.enable", pressure)
	poll(t, "read-only storage", func() bool { return s.metric(t).sum("vl_storage_is_read_only") == 1 })
	before := time.Now()
	erase := s.runDelete(t, "kind:erase")
	at := deleteTime(t, erase.ID, before)
	cancel := s.runDelete(t, "kind:cancel")
	s.waitDeleteFailure(t, erase.ID)
	s.waitDeleteFailure(t, cancel.ID)
	if tasks := s.active(t); len(tasks) != 2 {
		t.Fatalf("expected both tasks to remain queued, got %+v", tasks)
	}
	r := s.call(t, "GET", "/delete/active_tasks", other, "", nil, 200)
	if tasks := decode[[]activeTask](t, r); tasks == nil || len(tasks) != 0 {
		t.Fatal("another tenant must see an empty queue")
	}
	s.stopDelete(t, other, erase.ID)
	s.stopDelete(t, primary, cancel.ID)
	s.stopDelete(t, primary, cancel.ID)
	checkPending := func(s *service) {
		t.Helper()
		tasks := s.active(t)
		if len(tasks) != 1 || tasks[0].ID != erase.ID || tasks[0].Filter != "kind:erase" ||
			!tasks[0].Start.Equal(at) || !slices.Equal(tasks[0].Tenants, []tenantID{{7, 9}}) {
			t.Fatalf("expected only the original erase task, got %+v", tasks)
		}
		verifyEvents(t, s.query(t, primary, "*"), rows, false)
	}
	checkPending(s)
	s.stop(t)
	// Keep the guard for one restart so we can inspect the recovered task
	// before the worker can finish it.
	s = e.start(t, dir, "-delete.enable", pressure)
	s.waitDeleteFailure(t, erase.ID)
	checkPending(s)
	s.stop(t)
	s = e.start(t, dir, "-delete.enable")
	poll(t, "recovered deletion", func() bool { return len(s.active(t)) == 0 })
	verifyEvents(t, s.query(t, primary, "*"), rows[1:], false)
	verifyEvents(t, s.query(t, other, "*"), rows, false)
}

func (e engine) deletePartialSubmission(t *testing.T) {
	leftDir, rightDir, frontDir := t.TempDir(), t.TempDir(), t.TempDir()
	left := e.start(t, leftDir, "-delete.enable", "-internaldelete.enable")
	right := e.start(t, rightDir, "-delete.enable", "-internaldelete.enable")
	leftAddr := strings.TrimPrefix(left.base, "http://")
	rightAddr := strings.TrimPrefix(right.base, "http://")
	nodes := "-storageNode=" + leftAddr + "," + rightAddr
	front := e.start(t, frontDir, "-delete.enable", nodes)
	at := time.Now().Add(-time.Hour)
	rows := []event{id(at, "left", "erase", 1), id(at, "right", "erase", 2)}
	for i, s := range []*service{left, right} {
		s.insert(t, primary, rows[i])
		s.post(t, "force_flush")
	}
	verifyEvents(t, front.query(t, primary, "*"), rows, false)
	right.stop(t)

	// A failed submission may already have committed on the reachable shard.
	req, err := http.NewRequestWithContext(t.Context(), "POST", front.base+"/delete/run_task?filter=kind:erase", nil)
	if err != nil {
		t.Fatal(err)
	}
	account, project, _ := strings.Cut(primary, ":")
	req.Header.Set("AccountID", account)
	req.Header.Set("ProjectID", project)
	before := time.Now()
	res, err := front.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 502 {
		t.Fatalf("partial deletion returned HTTP %d, want 502", res.StatusCode)
	}
	deleteTime(t, res.Header.Get("X-Open-VLogs-Delete-Task-ID"), before)
	front.call(t, "GET", "/delete/active_tasks", primary, "", nil, 502)
	poll(t, "reachable shard to complete", func() bool { return len(left.active(t)) == 0 })
	verifyEvents(t, left.query(t, primary, "*"), nil, false)

	// A backfill older than the cutoff would disappear on replay. Bring
	// the missing peer back at its original address, then restart both
	// the accepting shard and router to exercise their recovery paths.
	backfill := id(at, "left", "erase", 3)
	left.insert(t, primary, backfill)
	left.post(t, "force_flush")
	e.start(t, rightDir, "-delete.enable", "-internaldelete.enable", "-httpListenAddr="+rightAddr)
	check := func(front *service) {
		t.Helper()
		if tasks := front.active(t); len(tasks) != 0 {
			t.Fatalf("unexpected replay after recovery: %+v", tasks)
		}
		verifyEvents(t, front.query(t, primary, "*"), []event{backfill, rows[1]}, false)
	}
	check(front)
	front.stop(t)
	left.stop(t)
	e.start(t, leftDir, "-delete.enable", "-internaldelete.enable", "-httpListenAddr="+leftAddr)
	check(e.start(t, frontDir, "-delete.enable", nodes))
}

// Synchronize with the worker so a merely admitted job cannot pass for a
// failed attempt. No delay or assumed worker scheduling is needed.
func (s *service) waitDeleteFailure(t *testing.T, id string) {
	t.Helper()
	poll(t, "read-only deletion attempt "+id, func() bool {
		s.logs.mu.Lock()
		defer s.logs.mu.Unlock()
		return strings.Contains(s.logs.buf.String(), "delete task "+id+" failed; retrying")
	})
}

func deleteTime(t *testing.T, id string, before time.Time) time.Time {
	t.Helper()
	ns, err := strconv.ParseInt(id, 10, 64)
	at := time.Unix(0, ns)
	if err != nil || strconv.FormatInt(ns, 10) != id || at.Before(before) || at.After(time.Now()) {
		t.Fatalf("task_id %q is not a decimal Unix nanosecond timestamp within submission", id)
	}
	return at
}

func (s *service) stopDelete(t *testing.T, tenant, id string) {
	t.Helper()
	r := s.call(t, "POST", "/delete/stop_task?task_id="+url.QueryEscape(id), tenant, "", nil, 200)
	if decode[struct{ Status string }](t, r).Status != "ok" {
		t.Fatal("missing stop acknowledgement")
	}
}
