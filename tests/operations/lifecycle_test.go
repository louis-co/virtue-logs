package operations_test

import (
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const day = 24 * time.Hour
const snapshot = "partition/snapshot/"

// Match visible fields and precise instants, independently of each engine's
// stream identifier. Empty deletion markers are accounted for separately.
func verifyEvents(t *testing.T, got, want []event, allowMarkers bool) int {
	t.Helper()
	expected := map[string]event{}
	for _, row := range want {
		expected[row["_msg"]] = row
	}
	if len(expected) != len(want) {
		t.Fatal("fixture IDs must be distinct")
	}
	markers := 0
	for _, r := range got {
		if r["_msg"] == "" {
			if !allowMarkers || len(r) != 3 {
				t.Fatal("unexpected empty event")
			}
			markers++
			continue
		}
		saved := expected[r["_msg"]]
		if saved == nil || r["_stream"] != `{app="`+saved["app"]+`"}` {
			t.Fatal("unexpected record, duplicate or stream")
		}
		at, err := time.Parse(time.RFC3339Nano, r["_time"])
		if err != nil {
			t.Fatal("invalid timestamp")
		}
		row := maps.Clone(r)
		row["_time"] = at.UTC().Format(time.RFC3339Nano)
		delete(row, "_stream")
		delete(row, "_stream_id")
		if !maps.Equal(row, saved) {
			t.Fatal("event contents changed")
		}
		delete(expected, row["_msg"])
	}
	if len(expected) != 0 {
		t.Fatalf("missing %d expected events", len(expected))
	}
	return markers
}

func (s *service) list(t *testing.T, route string) []string {
	t.Helper()
	got := decode[[]string](t, s.post(t, route))
	if got == nil {
		t.Fatalf("expected a JSON array at %s", route)
	}
	slices.Sort(got)
	return got
}

func (s *service) checkList(t *testing.T, route string, want []string) {
	t.Helper()
	if got := s.list(t, route); !slices.Equal(got, want) {
		t.Fatalf("%s list differs, have %d entries, expected %d", route, len(got), len(want))
	}
}

func (e engine) lifecycle(t *testing.T) {
	dir := t.TempDir()
	args := []string{"-retentionPeriod=7d", "-futureRetention=1d", "-delete.enable", "-snapshotsMaxAge=2h", "-inmemoryDataFlushInterval=30s"}
	if !e.reference {
		args = append(args, "-pprof")
	}
	s := e.start(t, dir, args...)
	s.status(t)
	s.checkList(t, "partition/list", nil)
	s.checkList(t, snapshot+"list", nil)
	start := time.Now().UTC().Truncate(day).Add(-4*day + 12*time.Hour)
	var days []string
	for d := range 4 {
		days = append(days, start.Add(time.Duration(d)*day).Format("20060102"))
	}
	var all []event
	for batch := range 3 {
		var rows []event
		if batch == 0 {
			// Remove a whole stream as well as individual billing rows.
			rows = append(rows, id(start.Add(time.Minute), "ephemeral", "erase", 99))
		}
		for d := range days {
			for k, kind := range []string{"erase", "cancel", "keep"} {
				i := d*10 + batch
				ts := start.Add(time.Duration(d)*day + time.Duration(i*3+k+1))
				rows = append(rows, id(ts, "billing", kind, i))
			}
		}
		for _, tenant := range []string{primary, other} {
			s.insert(t, tenant, rows...)
		}
		all = append(all, rows...)
		s.post(t, "force_flush")
		verifyEvents(t, s.query(t, primary, "*"), all, false)
	}
	s.checkList(t, "partition/list", days)
	s.checkTenants(t, start)
	m := s.metric(t)
	before := s.storage(m, "vl_storage_parts")
	if before < 3 || s.storage(m, "vl_storage_rows") != len(all)*2 || m.sum("vl_storage_is_read_only") != 0 {
		t.Fatal("invalid initial part, row or read-only metric", before, s.storage(m, "vl_storage_rows"))
	}
	merges := s.storage(m, "vl_merges_total")
	s.post(t, "force_merge?partition_prefix="+days[0])
	poll(t, "background merge", func() bool {
		m = s.metric(t)
		return s.storage(m, "vl_merges_total") > merges && s.storage(m, "vl_active_merges") == 0 && s.storage(m, "vl_storage_parts") < before
	})
	verifyEvents(t, s.query(t, primary, "*"), all, false)
	t.Logf("forced flush and merge preserved %d events across four days and two tenants, %d to %d parts", len(all)*2, before, s.storage(m, "vl_storage_parts"))
	s.post(t, "partition/detach?name="+days[0])
	s.checkList(t, "partition/list", days[1:])
	visible := slices.DeleteFunc(slices.Clone(all), func(r event) bool { return strings.HasPrefix(r["_time"], start.Format("2006-01-02")) })
	for _, tenant := range []string{primary, other} {
		verifyEvents(t, s.query(t, tenant, "*"), visible, false)
	}
	s.post(t, "partition/attach?name="+days[0])
	s.checkList(t, "partition/list", days)
	verifyEvents(t, s.query(t, primary, "*"), all, false)
	s.post(t, "partition/detach?name="+days[1])
	s.stop(t)
	s = e.start(t, dir, args...)
	s.checkList(t, "partition/list", days)
	verifyEvents(t, s.query(t, primary, "*"), all, false)
	s.checkSnapshotsAndLogging(t, days, start, all)
	remaining, markers := s.deleteTasks(t, all)
	verifyEvents(t, s.query(t, other, "*"), all, false)
	s.stop(t)
	if s.logs.streamLines("watch-after") != 0 {
		t.Fatal("new-stream logging did not stop")
	}
	s = e.start(t, dir, args...)
	verifyEvents(t, s.query(t, other, "*"), all, false)
	if n := verifyEvents(t, s.query(t, primary, "*"), remaining, e.reference); n != markers {
		t.Fatalf("markers before restart %d, after %d", markers, n)
	}
	if len(s.query(t, primary, "kind:erase")) != 0 || len(s.active(t)) != 0 {
		t.Error("deletion result did not survive restart")
	}
	s.checkList(t, snapshot+"list", nil)
}

func (s *service) checkTenants(t *testing.T, start time.Time) {
	r := s.call(t, "POST", "/select/tenant_ids", "", "application/x-www-form-urlencoded",
		[]byte(url.Values{"start": {start.Format(time.RFC3339Nano)}, "end": {start.Add(4 * day).Format(time.RFC3339Nano)}}.Encode()), 200)
	ids := decode[[]tenantID](t, r)
	if len(ids) != 2 || !slices.Contains(ids, tenantID{7, 9}) || !slices.Contains(ids, tenantID{7, 10}) {
		t.Fatal("unexpected tenant inventory")
	}
}

func (s *service) checkSnapshotsAndLogging(t *testing.T, days []string, start time.Time, all []event) {
	var created []string
	for _, prefix := range []string{days[0], days[0][:6], days[0][:4], ""} {
		route := snapshot + "create"
		if prefix != "" {
			route += "?partition_prefix=" + prefix
		}
		paths := s.list(t, route)
		expected := slices.DeleteFunc(slices.Clone(days), func(day string) bool { return !strings.HasPrefix(day, prefix) })
		if len(paths) != len(expected) {
			t.Fatal("wrong number of snapshots for prefix", prefix)
		}
		for _, p := range paths {
			rel, err := filepath.Rel(s.root, p)
			actual, resolveErr := filepath.EvalSymlinks(p)
			canonicalRoot, rootErr := filepath.EvalSymlinks(s.root)
			real, relErr := filepath.Rel(canonicalRoot, actual)
			if err != nil || resolveErr != nil || rootErr != nil || relErr != nil || !filepath.IsLocal(rel) || !filepath.IsLocal(real) || real == "." || slices.Contains(created, p) {
				t.Fatal("refusing a non-local or repeated snapshot path")
			}
			found := false
			for i, date := range expected {
				if slices.Contains(strings.Split(rel, string(filepath.Separator)), date) {
					expected = slices.Delete(expected, i, i+1)
					found = true
					break
				}
			}
			if !found {
				t.Fatal("unexpected snapshot date")
			}
			created = append(created, p)
		}
	}
	daySnapshot := created[0]
	slices.Sort(created)
	s.checkList(t, snapshot+"list", created)
	s.checkList(t, snapshot+"delete_stale", nil)
	s.checkList(t, snapshot+"delete_stale?max_age=1d", nil)
	drop := len(created) - 1
	if created[drop] == daySnapshot {
		drop = 0
	}
	reply := s.call(t, "POST", "/internal/"+snapshot+"delete?path="+url.QueryEscape(created[drop]), "", "", nil, 204)
	if len(reply.data) != 0 {
		t.Fatal("expected empty deletion response")
	}
	created = slices.Delete(created, drop, drop+1)
	s.checkList(t, snapshot+"list", created)
	s.post(t, "log_new_streams?seconds=2")
	end := time.Now().Add(2250 * time.Millisecond)
	s.insert(t, "8:11", id(start, "watch-during", "watch", 1), id(start.Add(time.Second), "watch-during", "watch", 2))
	s.post(t, "force_flush")
	poll(t, "temporary logging of one new stream", func() bool { return s.logs.streamLines("watch-during") == 1 })
	// A copied snapshot of the earliest day opens in a fresh process of
	// the same engine. It excludes the two rows added after the snapshot.
	restore := t.TempDir()
	if err := os.CopyFS(filepath.Join(restore, "data", "partitions", days[0]), os.DirFS(daySnapshot)); err != nil {
		t.Fatal("copy synthetic snapshot", err)
	}
	restored := s.engine.start(t, restore, "-retentionPeriod=7d")
	dayRows := slices.DeleteFunc(slices.Clone(all), func(r event) bool { return !strings.HasPrefix(r["_time"], start.Format("2006-01-02")) })
	for _, tenant := range []string{primary, other} {
		verifyEvents(t, restored.query(t, tenant, "*"), dayRows, false)
	}
	verifyEvents(t, restored.query(t, "8:11", "*"), nil, false)
	restored.stop(t)
	t.Logf("restored %d events into a fresh process, no post-snapshot rows", len(dayRows)*2)
	poll(t, "snapshot gauge", func() bool { return s.metric(t).sum("vl_snapshots") == len(created) })
	time.Sleep(time.Until(end))
	s.insert(t, "8:11", id(start.Add(2*time.Second), "watch-after", "watch", 3))
	s.post(t, "force_flush")
	if s.logs.streamLines("watch-during") != 1 || s.logs.streamLines("watch-after") != 0 {
		t.Fatal("missing, duplicate or unbounded stream diagnostics")
	}
	hasBody := s.logs.streamLines("synthetic-watch-") != 0
	if !s.reference && hasBody {
		t.Fatal("stream logging exposed event text")
	}
	t.Logf("one diagnostic inside the logging window, none after, event text included=%t", hasBody)
	s.checkList(t, snapshot+"delete_stale?max_age=1s", created)
	s.checkList(t, snapshot+"list", nil)
	for _, p := range created {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatal("stale snapshot still present")
		}
	}
	poll(t, "empty snapshot gauge", func() bool { return s.metric(t).sum("vl_snapshots") == 0 })
	t.Logf("created %d snapshots with day, month, year and all prefixes, removed one directly and %d by age", len(created)+1, len(created))
}

type tenantID struct {
	Account uint32 `json:"account_id"`
	Project uint32 `json:"project_id"`
}
type activeTask struct {
	ID      string     `json:"task_id"`
	Tenants []tenantID `json:"tenant_ids"`
	Filter  string     `json:"filter"`
	Start   time.Time  `json:"start_time"`
}

func (s *service) active(t *testing.T) []activeTask {
	t.Helper()
	r := s.call(t, "GET", "/delete/active_tasks", primary, "", nil, 200)
	tasks := decode[[]activeTask](t, r)
	if tasks == nil {
		t.Fatal("active tasks must be a JSON array")
	}
	return tasks
}
func (s *service) runDelete(t *testing.T, filter string) activeTask {
	t.Helper()
	res := s.call(t, "POST", "/delete/run_task?filter="+url.QueryEscape(filter), primary, "", nil, 200)
	task := decode[activeTask](t, res)
	if task.ID == "" {
		t.Fatal("missing deletion task ID")
	}
	return task
}

func (s *service) deleteTasks(t *testing.T, all []event) ([]event, int) {
	if len(s.active(t)) != 0 {
		t.Fatal("unexpected initial deletion task")
	}
	observed, stopped := 0, false
	for _, kind := range []string{"cancel", "erase"} {
		filter := "kind:" + kind
		selected := slices.DeleteFunc(slices.Clone(all), func(r event) bool { return r["kind"] != kind })
		if n := len(s.query(t, primary, filter)); n != len(selected) {
			t.Fatalf("unexpected deletion preview %d", n)
		}
		task := s.runDelete(t, filter)
		active := s.active(t)
		if len(active) > 0 {
			a := active[0]
			if len(active) != 1 || a.ID != task.ID || a.Filter != filter || a.Start.IsZero() || !slices.Equal(a.Tenants, []tenantID{{7, 9}}) {
				t.Fatal("bad deletion task status")
			}
			observed++
			if kind == "cancel" {
				// The task can finish between inspection and cancellation.
				reply := s.call(t, "POST", "/delete/stop_task?task_id="+url.QueryEscape(task.ID), primary, "", nil, 200, 404)
				if reply.code == 200 {
					stopped = true
					if decode[struct{ Status string }](t, reply).Status != "ok" {
						t.Fatal("missing task cancellation acknowledgement")
					}
				} else if len(s.active(t)) > 0 {
					t.Fatal("active task was not found")
				}
			}
		}
		poll(t, "delete task completion", func() bool { return len(s.active(t)) == 0 })
		verifyEvents(t, s.query(t, other, "*"), all, false)
	}
	if n := len(s.query(t, primary, "kind:erase")); n != 0 {
		t.Fatal("completed deletion retained matching rows", n)
	}
	// Cancellation does not restore already committed partitions. Keep the
	// exact surviving subset to check again after a process restart.
	survivors := s.query(t, primary, "kind:cancel")
	remaining := slices.DeleteFunc(slices.Clone(all), func(row event) bool {
		return row["kind"] == "erase" || row["kind"] == "cancel" && !slices.ContainsFunc(survivors, func(r event) bool { return r["_msg"] == row["_msg"] })
	})
	markers := verifyEvents(t, s.query(t, primary, "*"), remaining, s.reference)
	t.Logf("observed %d active tasks, stop acknowledged=%t, %d canceled candidates still visible, 0 matching completed filter, %d empty markers", observed, stopped, len(survivors), markers)
	return remaining, markers
}
