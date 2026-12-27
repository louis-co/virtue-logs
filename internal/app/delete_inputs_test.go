package app

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestDeleteMembershipRestart(t *testing.T) {
	for _, damage := range []string{"none", "missing", "corrupt", "foreign"} {
		t.Run(damage, func(t *testing.T) {
			root := t.TempDir()
			n, stop := deleteNode(t, root, false, false)
			db := n.app.cfg.DB
			base := time.Now().UTC().Truncate(24 * time.Hour).Add(-48 * time.Hour)
			tenant := logdata.Tenant{Account: 3, Project: 8}
			insert := func(day int, kind, app string) {
				line := fmt.Sprintf(`{"_time":%q,"kind":%q,"app":%q,"_msg":%q}`, base.Add(time.Duration(day)*24*time.Hour).Format(time.RFC3339Nano), kind, app, kind)
				request{path: lineURL, method: "POST", tenant: tenant, body: line}.call(t, n.app, 200)
			}
			insert(0, "seed", "cart")
			insert(1, "keep", "cart")
			insert(1, "erase", "orders")
			if err := db.Flush(); err != nil {
				t.Fatal(err)
			}
			// Admit one task without starting the automatic worker. The
			// lookup only reads the first day. Temporarily moving the second
			// day makes the next rewrite fail even under a privileged test user.
			job := deletion.Task{ID: time.Now().UnixNano(), Tenant: tenant, Filter: "kind:=seed or not app:in(_time:" + base.Format("2006-01-02Z") + " kind:=seed | fields app)"}
			q, err := deletion.Open(db, validateDelete, func(context.Context, deletion.Task) error { return errors.New("unused") })
			if err != nil {
				t.Fatal(err)
			}
			if err := q.Submit(t.Context(), job); err != nil {
				t.Fatal(err)
			}
			subdir := filepath.Join(root, "partitions", base.Add(24*time.Hour).Format("20060102"))
			if err := os.Rename(subdir, subdir+".held"); err != nil {
				t.Fatal(err)
			}
			err = executeDelete(t.Context(), db, q, job)
			if restore := os.Rename(subdir+".held", subdir); restore != nil {
				t.Fatal(restore)
			}
			if err == nil {
				t.Fatal("expected interrupted second partition")
			}
			if ready, err := q.Prepared(job); err != nil || !ready {
				t.Fatalf("missing preparation: %v", err)
			}
			rows := request{path: queryURL + "*", tenant: tenant}.call(t, n.app, 200).Body.String()
			if strings.Contains(rows, "seed") || !strings.Contains(rows, "keep") || !strings.Contains(rows, "erase") {
				t.Fatalf("unexpected partial rewrite %s", rows)
			}
			path := filepath.Join(root, "delete-inputs-"+strconv.FormatInt(job.ID, 10)+".bin")
			fi, err := os.Lstat(path)
			if err != nil || fi.Mode() != 0600 {
				t.Fatalf("missing or non-private snapshot: %v", err)
			}
			if damage != "none" {
				switch damage {
				case "missing":
					err = db.RemoveDeleteInputs(job.ID)
				case "corrupt":
					err = os.WriteFile(path, []byte("damaged"), 0600)
				case "foreign":
					foreign := job
					foreign.Tenant.Project++
					err = os.WriteFile(path, encodeInputs(foreign, []predicate.Lookup{{Query: "foreign"}}), 0600)
				}
				if err != nil {
					t.Fatal(err)
				}
				if err := executeDelete(t.Context(), db, q, job); err == nil {
					t.Fatal("silently rebuilt invalid snapshot")
				}
				if got := (request{path: queryURL + "*", tenant: tenant}).call(t, n.app, 200).Body.String(); got != rows {
					t.Fatal("damaged input changed stored records")
				}
				return
			}
			stop()
			restarted, _ := deleteNode(t, root, false, true)
			waitForDeletes(t, restarted.app, tenant)
			rows = request{path: queryURL + "*", tenant: tenant}.call(t, restarted.app, 200).Body.String()
			if !strings.Contains(rows, "keep") || strings.Contains(rows, "erase") || strings.Contains(rows, "seed") {
				t.Fatalf("lookup changed after restart: %s", rows)
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("retained completed lookup: %v", err)
			}
		})
	}
}

func TestSavedInputEncoding(t *testing.T) {
	task := deletion.Task{ID: 31, Filter: "query"}
	items := []predicate.Lookup{{Query: "Q1", Values: []string{"*", "", "\\", "\"", "a,b", "x\x00y", "\xff"}}, {Query: "Q2", Values: []string{}}}
	data := encodeInputs(task, items)
	got, err := decodeInputs(task, data)
	if err != nil || !reflect.DeepEqual(got, items) {
		t.Fatalf("saved values %q, %v", got, err)
	}
	for n := 0; n < len(data); n++ {
		if _, err := decodeInputs(task, data[:n]); err == nil {
			t.Errorf("accepted %d bytes", n)
		}
	}
	for i := range data {
		changed := append([]byte(nil), data...)
		changed[i] ^= 1
		if _, err := decodeInputs(task, changed); err == nil {
			t.Fatalf("missed damaged byte %d", i)
		}
	}
	for _, raw := range [][]byte{{0}, {65}, {1, 200}, {1, 0, 2, 0}, {1, 0, 0, 0}} {
		b := append(inputHeader(task), raw...)
		b = binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
		if _, err := decodeInputs(task, b); err == nil {
			t.Errorf("accepted invalid payload %x", raw)
		}
	}
}

func TestDeleteShutdownReportsJournalFailure(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(dir, store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	a, err := New(Config{DB: db})
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = a.Close()
		}
	}()
	// Simulate a failed replacement without relying on chmod behavior.
	q, err := deletion.Open(db, validateDelete, func(context.Context, deletion.Task) error {
		return os.WriteFile(filepath.Join(dir, "delete-queue.bin"), []byte("changed"), 0600)
	})
	if err != nil {
		t.Fatal(err)
	}
	a.deletes = q
	a.wg.Go(func() { q.Run(a.ctx) })
	if err := q.Submit(t.Context(), deletion.Task{ID: time.Now().UnixNano(), Filter: "*"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(4 * time.Second)
	for q.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("expected completion write failure")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := q.Active(t.Context(), logdata.Tenant{}); err == nil {
		t.Fatal("reported an empty list before durable completion")
	}
	err = a.Close()
	closed = true
	if err == nil {
		t.Fatal("reported successful shutdown after a failed final sync")
	}
}

func TestDeleteLegacyInputs(t *testing.T) {
	root := t.TempDir()
	n, stop := deleteNode(t, root, false, false)
	tenant := logdata.Tenant{Account: 3, Project: 8}
	request{path: lineURL, method: "POST", tenant: tenant, body: `{"_msg":"survivor","app":"cart"}`}.call(t, n.app, 200)
	id := time.Now().UnixNano()
	// An OVQ1 job may have already deleted the source of its lookup.
	// Upgrading any one record must carry both unresolvable jobs forward.
	filters := []string{"not app:in(kind:=seed | fields app)", `_msg:="not | a query"`, "not app:in(kind:=other | fields app)"}
	b := binary.BigEndian.AppendUint16([]byte("OVQ1"), uint16(len(filters)))
	b = binary.BigEndian.AppendUint16(b, 0)
	for i, filter := range filters {
		b = binary.BigEndian.AppendUint64(b, uint64(id+int64(i)))
		b = binary.BigEndian.AppendUint32(b, tenant.Account)
		b = binary.BigEndian.AppendUint32(b, tenant.Project)
		b = binary.BigEndian.AppendUint16(b, uint16(len(filter)))
		b = append(b, filter...)
	}
	b = binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
	if _, err := n.app.cfg.DB.WriteDeleteQueue(nil, b); err != nil {
		t.Fatal(err)
	}
	stop()
	for i := range 2 {
		restarted, closeNode := deleteNode(t, root, false, true)
		q := restarted.app.deletes.(*deletion.Queue)
		deadline := time.Now().Add(4 * time.Second)
		for len(activeFor(t, restarted.app, tenant)) > 2 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		remaining := activeFor(t, restarted.app, tenant)
		if len(remaining) != 2 {
			t.Fatalf("round %d, expected both unresolved tasks, got %+v", i, remaining)
		}
		for _, index := range []int{0, 2} {
			task := deletion.Task{ID: id + int64(index), Tenant: tenant, Filter: filters[index]}
			if ready, err := q.Prepared(task); err != nil || !ready {
				t.Fatalf("missing hold on %d: %v", task.ID, err)
			}
			if i == 1 {
				request{path: "/delete/stop_task?task_id=" + strconv.FormatInt(task.ID, 10), method: "POST", tenant: tenant}.call(t, restarted.app, 200)
			}
		}
		if i == 1 {
			waitForDeletes(t, restarted.app, tenant)
		}
		if got := (request{path: queryURL + "*", tenant: tenant}).call(t, restarted.app, 200).Body.String(); !strings.Contains(got, "survivor") {
			t.Fatalf("re-evaluated legacy membership: %s", got)
		}
		closeNode()
	}
}

func TestDeleteInputsSavedBeforePreparation(t *testing.T) {
	root := t.TempDir()
	n, stop := deleteNode(t, root, false, false)
	tenant := logdata.Tenant{Account: 5}
	request{path: lineURL, method: "POST", tenant: tenant, body: `{"_msg":"survivor","app":"cart"}`}.call(t, n.app, 200)
	db := n.app.cfg.DB
	job := deletion.Task{ID: time.Now().UnixNano(), Tenant: tenant, Filter: "not app:in(kind:=seed | fields app)"}
	q, err := deletion.Open(db, validateDelete, func(context.Context, deletion.Task) error { return errors.New("unused") })
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Submit(t.Context(), job); err != nil {
		t.Fatal(err)
	}
	frozen := []predicate.Lookup{{Query: "kind:=seed | fields app", Values: []string{"cart"}}}
	if err := db.SaveDeleteInputs(job.ID, encodeInputs(job, frozen)); err != nil {
		t.Fatal(err)
	}
	stop()
	restarted, _ := deleteNode(t, root, false, true)
	waitForDeletes(t, restarted.app, tenant)
	if got := (request{path: queryURL + "*", tenant: tenant}).call(t, restarted.app, 200).Body.String(); !strings.Contains(got, "survivor") {
		t.Fatalf("discarded saved membership: %s", got)
	}
}

func TestDeleteMissingQueueKeepsMembership(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(dir, store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	job := deletion.Task{ID: 22, Filter: "app:in(* | fields app)"}
	data := encodeInputs(job, []predicate.Lookup{{Query: "* | fields app", Values: []string{"cart"}}})
	if err := db.SaveDeleteInputs(job.ID, data); err != nil {
		t.Fatal(err)
	}
	a, err := New(Config{DB: db, EnableDelete: true})
	if err == nil {
		_ = a.Close()
		t.Fatal("activated an empty queue after journal loss")
	}
	if got, err := db.LoadDeleteInputs(job.ID); err != nil || !reflect.DeepEqual(got, data) {
		t.Fatalf("discarded evidence: %v", err)
	}
}
