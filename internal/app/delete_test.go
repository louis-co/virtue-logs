package app

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func activeFor(t *testing.T, a *App, tenant logdata.Tenant) []task {
	t.Helper()
	w := request{path: "/delete/active_tasks", tenant: tenant}.call(t, a, 200)
	var tasks []task
	if err := json.Unmarshal(w.Body.Bytes(), &tasks); err != nil || tasks == nil {
		t.Fatalf("expected a list, got %q", w.Body.String())
	}
	return tasks
}

func waitForDeletes(t *testing.T, a *App, tenant logdata.Tenant) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for len(activeFor(t, a, tenant)) > 0 {
		if time.Now().After(deadline) {
			t.Fatal("deletion queue did not drain")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func submitFor(t *testing.T, a *App, tenant logdata.Tenant, filter string) int64 {
	t.Helper()
	before := time.Now().UnixNano()
	w := request{method: "POST", path: "/delete/run_task?filter=" + url.QueryEscape(filter), tenant: tenant}.call(t, a, 200)
	var reply task
	if err := json.Unmarshal(w.Body.Bytes(), &reply); err != nil {
		t.Fatal(err)
	}
	stamp, err := strconv.ParseInt(reply.ID, 10, 64)
	if err != nil || stamp < before || stamp > time.Now().UnixNano() || w.Header().Get("X-Open-VLogs-Delete-Task-ID") != reply.ID {
		t.Fatalf("invalid submission timestamp %q", reply.ID)
	}
	return stamp
}

func deleteNode(t *testing.T, root string, blocked, enabled bool) (*node, func()) {
	t.Helper()
	opts := store.Options{DisableBackground: true}
	if blocked {
		opts.MinFreeBytes = math.MaxInt64
	}
	db, err := store.Open(root, opts)
	if err != nil {
		t.Fatal(err)
	}
	a, err := New(Config{DB: db, EnableDelete: enabled, EnableRPCDelete: enabled})
	if err != nil {
		db.Close()
		t.Fatal(err)
	}
	srv := httptest.NewServer(a)
	closeNode := sync.OnceFunc(func() {
		srv.Close()
		if err := a.Close(); err != nil {
			t.Error(err)
		}
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(closeNode)
	return &node{a, srv}, closeNode
}

func TestDeleteValidationAndStop(t *testing.T) {
	root := t.TempDir()
	n, closeNode := deleteNode(t, root, true, true)
	a := n.app
	tenant := logdata.Tenant{Account: 7, Project: 9}
	for _, raw := range []string{"", "filter=", "filter=one&filter=two", "filter=level%3A%28", "filter=options%28time_offset%3D1d%29+*", "filter=*+%7C+count%28%29", "filter=" + strings.Repeat("a", 16385)} {
		request{path: "/delete/run_task?" + raw, method: "POST", tenant: tenant}.call(t, a, 400)
	}
	request{path: "/delete/stop_task", method: "POST", tenant: tenant}.call(t, a, 400)
	request{path: "/delete/run_task?filter=*", method: "POST", headers: map[string]string{"AccountID": "bad"}}.call(t, a, 400)
	if len(activeFor(t, a, tenant)) != 0 {
		t.Fatal("invalid request queued work")
	}
	filter := "service:orders"
	id := submitFor(t, a, tenant, filter)
	tasks := activeFor(t, a, tenant)
	if len(tasks) != 1 || tasks[0].Start.UnixNano() != id || tasks[0].ID != strconv.FormatInt(id, 10) || tasks[0].Filter != filter || !slices.Equal(tasks[0].Tenants, []logdata.Tenant{tenant}) {
		t.Fatalf("wrong task %+v", tasks)
	}
	stop := request{path: "/delete/stop_task?task_id=" + tasks[0].ID, method: http.MethodPost}
	stop.call(t, a, 200)
	if got := activeFor(t, a, logdata.Tenant{}); len(got) != 0 || len(activeFor(t, a, tenant)) != 1 {
		t.Fatal("another tenant saw or canceled this task")
	}
	stop.tenant = tenant
	for range 2 {
		w := stop.call(t, a, 200)
		var reply struct{ Status string }
		if json.Unmarshal(w.Body.Bytes(), &reply) != nil || reply.Status != "ok" {
			t.Fatal("missing cancellation acknowledgement")
		}
	}
	closeNode()
	n, _ = deleteNode(t, root, true, true)
	if len(activeFor(t, n.app, tenant)) != 0 {
		t.Fatal("stopped task returned after restart")
	}
}

func insertCutoffRows(t *testing.T, a *App, tenant logdata.Tenant, stamp int64) {
	t.Helper()
	var lines strings.Builder
	for _, delta := range []int64{-1, 0, 1} {
		fmt.Fprintf(&lines, `{"_time":%q,"_msg":"row%d","kind":"target"}`+"\n", logdata.FormatTime(stamp+delta), delta)
	}
	request{path: lineURL, tenant: tenant, method: "POST", body: lines.String()}.call(t, a, 200)
}

func checkCutoffRows(t *testing.T, a *App, tenant logdata.Tenant, want ...string) {
	t.Helper()
	w := request{path: queryURL + url.QueryEscape("kind:=target | sort by (_time) | fields _msg"), tenant: tenant}.call(t, a, 200)
	var got []string
	d := json.NewDecoder(w.Body)
	for d.More() {
		var row map[string]string
		if err := d.Decode(&row); err != nil {
			t.Fatal(err)
		}
		got = append(got, row["_msg"])
	}
	if !slices.Equal(got, want) {
		t.Fatalf("tenant %v got %q want %q", tenant, got, want)
	}
}

func TestDeleteClusterQueuesResumeOnlyUnfinishedShard(t *testing.T) {
	tenant := logdata.Tenant{Account: 7, Project: 9}
	other := logdata.Tenant{Account: 7, Project: 10}
	left, _ := deleteNode(t, t.TempDir(), false, true)
	root := t.TempDir()
	right, stopRight := deleteNode(t, root, true, true)
	front := frontend(t, Config{EnableDelete: true}, left, right)
	id := submitFor(t, front.app, tenant, "kind:=target")
	waitForDeletes(t, left.app, tenant)
	if tasks := activeFor(t, front.app, tenant); len(tasks) != 1 || tasks[0].Start.UnixNano() != id {
		t.Fatalf("missing pending task: %+v", tasks)
	}
	if len(activeFor(t, front.app, other)) != 0 {
		t.Fatal("unexpected foreign task")
	}
	stopRight()
	request{path: "/delete/active_tasks", tenant: tenant}.call(t, front.app, http.StatusBadGateway)
	// Write three late rows around T to both shards while the unfinished
	// shard's deletion endpoints are switched off. A completed shard must
	// never be asked to replay simply because its peer needed a restart.
	right, stopRight = deleteNode(t, root, false, false)
	for _, n := range []*node{left, right} {
		insertCutoffRows(t, n.app, tenant, id)
		insertCutoffRows(t, n.app, other, id)
	}
	stopRight()
	right, _ = deleteNode(t, root, false, true)
	fresh := frontend(t, Config{EnableDelete: true}, left, right)
	waitForDeletes(t, fresh.app, tenant)
	checkCutoffRows(t, left.app, tenant, "row-1", "row0", "row1")
	checkCutoffRows(t, right.app, tenant, "row1")
	for _, n := range []*node{left, right} {
		checkCutoffRows(t, n.app, other, "row-1", "row0", "row1")
	}
}

func TestPublicDeleteFailsClosedOnInvalidQueue(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(dir, store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := os.WriteFile(filepath.Join(dir, "delete-queue.bin"), []byte("damaged"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []Config{{DB: db, EnableDelete: true}, {DB: db, EnableRPCDelete: true}} {
		if a, err := New(cfg); err == nil {
			a.Close()
			t.Fatal("accepted damaged journal")
		}
	}
}
