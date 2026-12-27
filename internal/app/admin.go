package app

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/louis-co/open-vlogs/internal/logging"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func (a *App) adminRoutes() {
	for _, action := range []string{"force_flush", "force_merge", "log_new_streams", "partition/list", "partition/attach", "partition/detach", "partition/snapshot/create", "partition/snapshot/list", "partition/snapshot/delete", "partition/snapshot/delete_stale"} {
		if a.cfg.DB == nil && action != "force_flush" && action != "log_new_streams" {
			continue
		}
		a.mux.HandleFunc("POST /internal/"+action, func(w http.ResponseWriter, r *http.Request) {
			r.Body = http.MaxBytesReader(w, r.Body, 1<<20)
			if err := r.ParseForm(); err != nil {
				http.Error(w, "invalid operation parameters", 400)
				return
			}
			if err := a.operate(w, r, action); err != nil {
				http.Error(w, err.Error(), 400)
			}
		})
	}
	if a.cfg.EnableDelete {
		a.mux.HandleFunc("POST /delete/run_task", a.runDelete)
		a.mux.HandleFunc("POST /delete/stop_task", a.stopDelete)
		a.mux.HandleFunc("GET /delete/active_tasks", a.activeDeletes)
		a.mux.HandleFunc("POST /delete/active_tasks", a.activeDeletes)
	}
}

func (a *App) operate(w http.ResponseWriter, r *http.Request, action string) error {
	db := a.cfg.DB
	prefix := r.Form.Get("partition_prefix")
	switch action {
	case "force_flush":
		if a.cfg.Cluster != nil {
			return a.cfg.Cluster.Flush(r.Context())
		}
		return db.Flush()
	case "force_merge":
		if prefix != "" {
			layout := map[int]string{4: "2006", 6: "200601", 8: "20060102"}[len(prefix)]
			if _, err := time.Parse(layout, prefix); err != nil {
				return errors.New("invalid partition_prefix")
			}
		}
		a.wg.Go(func() {
			if err := db.Merge(a.ctx, prefix); err != nil && !errors.Is(err, context.Canceled) {
				logging.Errorf("merge failed: %v", err)
			}
		})
	case "log_new_streams":
		seconds, err := strconv.Atoi(r.Form.Get("seconds"))
		if err != nil || seconds < 0 || seconds > 86400*365 {
			return errors.New("invalid seconds")
		}
		a.tracking.Store(time.Now().Unix() + int64(seconds))
	case "partition/list":
		sendJSON(w, db.Status().Partitions)
	case "partition/attach":
		return db.Attach(r.Form.Get("name"))
	case "partition/detach":
		return db.Detach(r.Form.Get("name"))
	case "partition/snapshot/create":
		paths, err := db.Snapshot(prefix)
		if err != nil {
			return err
		}
		sendJSON(w, paths)
	case "partition/snapshot/list":
		paths, err := db.Snapshots()
		if err != nil {
			return err
		}
		sendJSON(w, paths)
	case "partition/snapshot/delete":
		if err := db.DeleteSnapshot(r.Form.Get("path")); err != nil {
			return err
		}
		w.WriteHeader(http.StatusNoContent)
	case "partition/snapshot/delete_stale":
		age := db.SnapshotsMaxAge()
		if r.Form.Has("max_age") {
			var err error
			age, err = ql.Duration(r.Form.Get("max_age"))
			if err != nil {
				return err
			}
		}
		paths, err := db.DeleteStaleSnapshots(age)
		if err != nil {
			return err
		}
		if age == 0 {
			// VictoriaLogs writes a literal empty list with the default text media type.
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			_, err = w.Write([]byte("[]"))
			return err
		}
		sendJSON(w, paths)
	}
	return nil
}
