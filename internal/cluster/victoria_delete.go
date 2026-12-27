package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

const (
	vlDeleteBytes   = 4 << 10
	vlDeleteSkew    = 5 * time.Minute
	vlDeleteTimeout = 15 * time.Second
	vlDeleteStamp   = `([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z)`
)

var (
	vlDeleteType   = regexp.MustCompile(`^multipart/form-data; boundary=([0-9a-f]{60})$`)
	vlDeleteFilter = regexp.MustCompile(`^_time:\[` + vlDeleteStamp + `,` + vlDeleteStamp + `\) ([A-Za-z][A-Za-z0-9_]{0,63}):=([A-Za-z0-9_]{1,128})$`)
)

type vlDeleteTask struct {
	id           int64
	tenant       logdata.Tenant
	start, end   int64
	field, value string
}

func (q vlDeleteTask) matches(row logdata.Row) bool {
	return row.Fields[q.field] == q.value
}

// NewVictoriaDelete builds the opt-in local v2 handler. The caller must
// supply an administrator check independent of tenant headers and URL keys.
// Never delegate to the general LogsQL compiler or to another node.
func NewVictoriaDelete(db *store.DB, authorize func(*http.Request) bool) http.HandlerFunc {
	if db == nil || authorize == nil {
		return nil
	}
	slot := make(chan struct{}, 1)
	var latest int64 // protected by slot, including across failed rewrites
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if len(r.Header.Values("Authorization")) != 1 || r.Header.Get("Authorization") == "" || !authorize(r) {
			http.Error(w, "authenticated storage administrator required", http.StatusForbidden)
			return
		}
		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			http.Error(w, "storage busy", http.StatusTooManyRequests)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), vlDeleteTimeout)
		defer cancel()
		rc := http.NewResponseController(w)
		deadline, _ := ctx.Deadline()
		_ = rc.SetReadDeadline(deadline)
		_ = rc.SetWriteDeadline(deadline)
		if r.ContentLength > vlDeleteBytes {
			http.Error(w, "delete request too large", http.StatusRequestEntityTooLarge)
			return
		}
		q, ok := parseVLDelete(r)
		if !ok {
			http.Error(w, "expected bounded VictoriaLogs delete request", http.StatusBadRequest)
			return
		}
		if q.id <= latest {
			http.Error(w, "duplicate or out-of-order delete task", http.StatusConflict)
			return
		}
		if db.ReadOnly() {
			http.Error(w, "storage is read-only", http.StatusServiceUnavailable)
			return
		}
		if ctx.Err() != nil {
			http.Error(w, "delete canceled or timed out", http.StatusGatewayTimeout)
			return
		}
		// A failed call can already have published a partition. Consume
		// the ID before entering storage and never retry automatically.
		latest = q.id
		_, err := db.RunDeleteTask(ctx, store.DeleteTask{ID: q.id, Tenant: q.tenant, Start: q.start, End: q.end, Match: q.matches})
		switch {
		case ctx.Err() != nil:
			http.Error(w, "delete canceled or timed out", http.StatusGatewayTimeout)
		case errors.Is(err, store.ErrDeleteReplay):
			http.Error(w, "duplicate or out-of-order delete task", http.StatusConflict)
		case errors.Is(err, store.ErrLowSpace):
			http.Error(w, "storage is read-only", http.StatusServiceUnavailable)
		case err != nil:
			http.Error(w, "incomplete storage delete", http.StatusBadGateway)
		default:
			w.Header().Set("Content-Length", "0")
			w.WriteHeader(http.StatusOK)
		}
	}
}

func parseVLDelete(r *http.Request) (vlDeleteTask, bool) {
	var q vlDeleteTask
	if r.Method != http.MethodPost || r.URL.EscapedPath() != rpcRoot+"delete/run_task" ||
		r.URL.RawQuery != "" || r.URL.ForceQuery || r.ContentLength <= 0 || r.ContentLength > vlDeleteBytes ||
		len(r.TransferEncoding) != 0 || len(r.Trailer) != 0 {
		return q, false
	}
	for name, values := range r.Header {
		if len(values) != 1 {
			return q, false
		}
		switch name {
		case "Authorization", "Content-Type", "User-Agent", "Accept-Encoding":
		case "Content-Length":
			if values[0] != strconv.FormatInt(r.ContentLength, 10) {
				return q, false
			}
		default:
			return q, false
		}
	}
	ct := vlDeleteType.FindStringSubmatch(r.Header.Get("Content-Type"))
	if ct == nil {
		return q, false
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, vlDeleteBytes+1))
	if err != nil || int64(len(body)) != r.ContentLength {
		return q, false
	}
	// Accept only the exact WriteField envelope emitted by the release.
	// A permissive MIME parser ignores preambles, epilogues and some
	// duplicate parameters. Order varies because the sender uses a map.
	boundary := "--" + ct[1]
	raw, ok := strings.CutPrefix(string(body), boundary+"\r\n")
	if !ok {
		return q, false
	}
	raw, ok = strings.CutSuffix(raw, "\r\n"+boundary+"--\r\n")
	if !ok {
		return q, false
	}
	parts := strings.Split(raw, "\r\n"+boundary+"\r\n")
	if len(parts) != 5 {
		return q, false
	}
	form := make(map[string]string, len(parts))
	for _, part := range parts {
		part, ok = strings.CutPrefix(part, `Content-Disposition: form-data; name="`)
		if !ok {
			return q, false
		}
		name, value, found := strings.Cut(part, "\"\r\n\r\n")
		if !found || value == "" || form[name] != "" {
			return q, false
		}
		form[name] = value
	}
	if form["version"] != "v2" || form["timestamp"] != form["task_id"] {
		return q, false
	}
	q.id, err = strconv.ParseInt(form["task_id"], 10, 64)
	now := time.Now()
	if err != nil || strconv.FormatInt(q.id, 10) != form["task_id"] ||
		q.id < now.Add(-vlDeleteSkew).UnixNano() || q.id > now.Add(vlDeleteSkew).UnixNano() {
		return q, false
	}
	var ids [1]logdata.Tenant
	if json.Unmarshal([]byte(form["tenant_ids"]), &ids) != nil {
		return q, false
	}
	// Decoding alone loses duplicate keys, omitted IDs and extra tenants.
	canonical, _ := json.Marshal(ids)
	q.tenant = ids[0]
	if string(canonical) != form["tenant_ids"] || q.tenant.Account == 0 || q.tenant.Project == 0 {
		return q, false
	}
	m := vlDeleteFilter.FindStringSubmatch(form["filter"])
	if m == nil {
		return q, false
	}
	q.start, err = logdata.ParseTime(m[1], now)
	if err != nil || q.start <= 0 {
		return q, false
	}
	q.end, err = logdata.ParseTime(m[2], now)
	if err != nil || q.end <= q.start || q.end-q.start > int64(time.Hour) {
		return q, false
	}
	q.field, q.value = m[3], m[4]
	return q, true
}
