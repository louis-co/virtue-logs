package cluster

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	submitTask  = "delete/submit_task"
	activeTasks = "delete/active_tasks"
	stopTask    = "delete/stop_task"

	// Match the journal limit and allow for JSON escaping plus the envelope.
	maxDeleteFilter = deletion.MaxFilterBytes
	maxDeleteFrame  = 6*maxDeleteFilter + 512
)

var _ deletion.Backend = (*Client)(nil)

// A request and its acknowledgement bind the operation to the exact tenant,
// ID (also the cutoff), and filter. Legacy msgEnd is never an acknowledgement.
type deleteRequest struct {
	Method string
	Task   deletion.Task
}

type deleteEnd struct {
	Request deleteRequest
	Count   int
}

func validDeleteTask(t deletion.Task) bool {
	return t.ID > 0 && len(t.Filter) <= maxDeleteFilter && strings.TrimSpace(t.Filter) != "" && utf8.ValidString(t.Filter)
}

func (q deleteRequest) valid() bool {
	switch q.Method {
	case submitTask:
		return validDeleteTask(q.Task)
	case activeTasks:
		return q.Task.ID == 0 && q.Task.Filter == ""
	case stopTask:
		return q.Task.ID > 0 && q.Task.Filter == ""
	}
	return false
}

// Require the native encoding. Unmarshal alone accepts duplicate keys,
// missing tenant fields (including for tenant 0:0) and invalid UTF-8.
func decodeDelete(data []byte, dst any) bool {
	if json.Unmarshal(data, dst) != nil {
		return false
	}
	canonical, err := json.Marshal(dst)
	return err == nil && bytes.Equal(data, canonical)
}

func (c *Client) Submit(ctx context.Context, task deletion.Task) error {
	_, err := c.deleteAll(ctx, deleteRequest{Method: submitTask, Task: task})
	return err
}

func (c *Client) Stop(ctx context.Context, tenant logdata.Tenant, id int64) error {
	_, err := c.deleteAll(ctx, deleteRequest{Method: stopTask, Task: deletion.Task{Tenant: tenant, ID: id}})
	return err
}

func (c *Client) deleteAll(ctx context.Context, q deleteRequest) ([]completion, error) {
	if len(c.nodes) == 0 || !q.valid() {
		return nil, unavailable()
	}
	// One attempt per peer. A missing acknowledgement may mean the task
	// is already durable, including behind a cascading frontend.
	return c.all(ctx, q.Method, request{deletes: &q})
}

func (c *Client) Active(ctx context.Context, tenant logdata.Tenant) ([]deletion.Task, error) {
	replies, err := c.deleteAll(ctx, deleteRequest{Method: activeTasks, Task: deletion.Task{Tenant: tenant}})
	if err != nil {
		return nil, err
	}
	tasks := []deletion.Task{}
	seen := make(map[int64]string)
	for _, reply := range replies {
		for _, task := range reply.tasks {
			if filter, ok := seen[task.ID]; ok {
				if task.Filter != filter {
					return nil, unavailable()
				}
				continue
			}
			seen[task.ID] = task.Filter
			tasks = append(tasks, task)
		}
	}
	slices.SortFunc(tasks, func(a, b deletion.Task) int { return cmp.Compare(a.ID, b.ID) })
	return tasks, nil
}

func (q deleteRequest) accepts(task deletion.Task) bool {
	return q.Method == activeTasks && task.Tenant == q.Task.Tenant && validDeleteTask(task)
}

func (s *Server) handleDeletes(ctx context.Context, w http.ResponseWriter, frames io.Writer, q deleteRequest) {
	var tasks []deletion.Task
	var err error
	switch q.Method {
	case submitTask:
		err = s.Deletes.Submit(ctx, q.Task)
	case activeTasks:
		tasks, err = s.Deletes.Active(ctx, q.Task.Tenant)
	case stopTask:
		err = s.Deletes.Stop(ctx, q.Task.Tenant, q.Task.ID)
	}
	if err != nil {
		http.Error(w, "storage operation failed", http.StatusBadGateway)
		return
	}
	// One bounded frame per task, with a total decoded payload budget.
	// A short or oversized list cannot produce a success marker.
	remaining := maxFrame
	for i, task := range tasks {
		var data []byte
		if q.accepts(task) {
			data, err = json.Marshal(task)
		}
		if err != nil || data == nil || len(data) > remaining {
			if i == 0 {
				http.Error(w, "invalid active delete task", http.StatusBadGateway)
			} else {
				_ = writeJSON(frames, msgError, completion{Error: "incomplete active delete tasks"})
			}
			return
		}
		if writeFrame(frames, msgDeleteTask, data) != nil {
			return
		}
		remaining -= len(data)
	}
	_ = writeJSON(frames, msgDeleteEnd, deleteEnd{Request: q, Count: len(tasks)})
}

func (s *stream) readDeletes(q deleteRequest) ([]deletion.Task, error) {
	var tasks []deletion.Task
	remaining := maxFrame
	for {
		kind, data, err := readBoundedFrame(s.rd, maxDeleteFrame)
		if err != nil {
			return nil, unavailable()
		}
		switch kind {
		case msgDeleteTask:
			var task deletion.Task
			if len(data) > remaining || !decodeDelete(data, &task) || !q.accepts(task) {
				return nil, unavailable()
			}
			remaining -= len(data)
			tasks = append(tasks, task)
		case msgDeleteEnd:
			var end deleteEnd
			if !decodeDelete(data, &end) || end.Request != q || end.Count != len(tasks) {
				return nil, unavailable()
			}
			if _, err := s.rd.ReadByte(); err != io.EOF {
				return nil, unavailable()
			}
			return tasks, nil
		default:
			return nil, unavailable()
		}
	}
}
