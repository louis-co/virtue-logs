package app

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
)

type task struct {
	ID      string           `json:"task_id"`
	Tenants []logdata.Tenant `json:"tenant_ids"`
	Filter  string           `json:"filter"`
	Start   time.Time        `json:"start_time"`
}

func validateDelete(t deletion.Task) error {
	if len(t.Filter) > deletion.MaxFilterBytes {
		return deletion.ErrInvalid
	}
	_, err := search.CompileDelete(context.Background(), nil, t.Tenant, t.Filter, time.Unix(0, t.ID))
	return err
}

// Each store owns its pending work. A stateless router must not replay a
// successful shard just because another shard missed the original request.
func (a *App) openDeletes() error {
	if a.cfg.Cluster != nil {
		a.deletes = a.cfg.Cluster
		return nil
	}
	if a.cfg.DB == nil {
		return errors.New("deletion requires a local database or storage nodes")
	}
	db := a.cfg.DB
	var q *deletion.Queue
	var err error
	q, err = deletion.Open(db, validateDelete, func(ctx context.Context, t deletion.Task) error {
		return executeDelete(ctx, db, q, t)
	})
	if err != nil {
		return err
	}
	q.RequireLegacyInputs(func(t deletion.Task) bool {
		_, inputs, err := search.ResolveDelete(context.Background(), nil, t.Tenant, t.Filter, time.Unix(0, t.ID), nil)
		return err != nil || len(inputs) != 0
	})
	active := make(map[int64]bool)
	for _, task := range q.Pending() {
		active[task.ID] = true
	}
	if err := db.SweepDeleteInputs(active); err != nil {
		return err
	}
	q.SetCleanup(func(task deletion.Task) error { return db.RemoveDeleteInputs(task.ID) })
	a.deletes = q
	return nil
}

func (a *App) deleteError(w http.ResponseWriter, err error) {
	switch {
	case a.cfg.Cluster != nil:
		// An error is not a rollback. Return no partial list and do not
		// retry a destructive request after an uncertain acknowledgement.
		http.Error(w, "not all storage nodes confirmed the deletion operation", http.StatusBadGateway)
	case errors.Is(err, deletion.ErrInvalid):
		http.Error(w, "invalid delete task", http.StatusBadRequest)
	case errors.Is(err, deletion.ErrFull):
		http.Error(w, "too many active delete tasks", http.StatusTooManyRequests)
	case errors.Is(err, deletion.ErrConflict):
		http.Error(w, "delete task ID already used", http.StatusConflict)
	default:
		http.Error(w, "cannot confirm deletion queue state", http.StatusServiceUnavailable)
	}
}

func deleteArg(w http.ResponseWriter, r *http.Request, name string) (logdata.Tenant, string, bool) {
	tenant, err := logdata.TenantFromHeader(r.Header)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return tenant, "", false
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
	if err := r.ParseForm(); err != nil || len(r.Form[name]) != 1 || strings.TrimSpace(r.Form.Get(name)) == "" {
		http.Error(w, "expected one nonempty "+name, http.StatusBadRequest)
		return tenant, "", false
	}
	return tenant, strings.TrimSpace(r.Form.Get(name)), true
}

func (a *App) runDelete(w http.ResponseWriter, r *http.Request) {
	tenant, filter, ok := deleteArg(w, r, "filter")
	if !ok {
		return
	}
	t := deletion.Task{ID: time.Now().UnixNano(), Tenant: tenant, Filter: filter}
	if err := validateDelete(t); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	id := strconv.FormatInt(t.ID, 10)
	// A partially acknowledged request can already be active on a peer.
	// The operator needs its ID even on a 502 to inspect or stop that task.
	w.Header().Set("X-Open-VLogs-Delete-Task-ID", id)
	if err := a.deletes.Submit(r.Context(), t); err != nil {
		a.deleteError(w, err)
		return
	}
	sendJSON(w, map[string]string{"task_id": id})
}

func (a *App) stopDelete(w http.ResponseWriter, r *http.Request) {
	tenant, raw, ok := deleteArg(w, r, "task_id")
	if !ok {
		return
	}
	// Unknown and completed IDs are idempotent no-ops. Old Open VLogs
	// generated opaque hexadecimal IDs, which cannot name a queued job.
	if id, err := strconv.ParseInt(raw, 10, 64); err == nil && id > 0 && strconv.FormatInt(id, 10) == raw {
		if err := a.deletes.Stop(r.Context(), tenant, id); err != nil {
			a.deleteError(w, err)
			return
		}
	}
	sendJSON(w, map[string]string{"status": "ok"})
}

func (a *App) activeDeletes(w http.ResponseWriter, r *http.Request) {
	tenant, err := logdata.TenantFromHeader(r.Header)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	active, err := a.deletes.Active(r.Context(), tenant)
	if err != nil {
		a.deleteError(w, err)
		return
	}
	tasks := make([]task, 0, len(active))
	for _, item := range active {
		tasks = append(tasks, task{ID: strconv.FormatInt(item.ID, 10), Tenants: []logdata.Tenant{item.Tenant}, Filter: item.Filter, Start: time.Unix(0, item.ID).UTC()})
	}
	sendJSON(w, tasks)
}
