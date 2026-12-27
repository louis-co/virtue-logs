package cluster

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

// Reader is a storage node or another frontend. Only administrative clients
// may access RPCs, since filtering and access rules run on the public frontend.
type Reader interface {
	search.Source
	Subscribe(context.Context, logdata.Tenant) (store.Subscription, error)
}
type Server struct {
	Reader            Reader
	Write             ingest.Sink
	WriteStrict       ingest.Sink
	Flush             func(context.Context) error
	Delete            func(context.Context, logdata.Tenant, string, time.Time) (int64, error)
	Deletes           deletion.Backend
	ReadOnly          func() bool
	MaxConcurrent     int
	MaxInsertBytes    int64
	VictoriaInsert    http.HandlerFunc
	VictoriaDiscovery http.HandlerFunc
	VictoriaDelete    http.HandlerFunc
}

type hopKey struct{}

func (s *Server) Register(mux *http.ServeMux) {
	limit := s.MaxConcurrent
	if limit <= 0 {
		limit = 128
	}
	reads, writes, tails := make(chan struct{}, limit), make(chan struct{}, limit), make(chan struct{}, limit)
	methods := []string{"insert", "force_flush", "select/scan", "select/tail", "select/tenant_ids", "delete/run_task", "health"}
	if s.WriteStrict != nil {
		methods = append(methods, insertStrict)
	}
	if s.Deletes != nil {
		methods = append(methods, submitTask, activeTasks, stopTask)
	}
	for _, method := range methods {
		if strings.HasPrefix(method, "select/") && s.Reader == nil || method == "insert" && s.Write == nil || method == "force_flush" && s.Flush == nil || method == "delete/run_task" && s.Delete == nil {
			continue
		}
		insert := method == "insert" || method == insertStrict
		handler := func(w http.ResponseWriter, r *http.Request) {
			vl := s.VictoriaInsert != nil && (method == "insert" || method == "force_flush") &&
				(r.URL.Path == "/internal/insert" || r.URL.Query().Has("version"))
			// Only the two explicitly enabled multipart adapters share a
			// path with the native wire protocol. Never fall back from it.
			var multipart http.HandlerFunc
			if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data;") &&
				r.Header.Values(versionHeader) == nil && r.Header.Values(hopHeader) == nil {
				switch method {
				case "select/tenant_ids":
					multipart = s.VictoriaDiscovery
				case "delete/run_task":
					multipart = s.VictoriaDelete
				}
			}
			hops := 1
			if !vl && multipart == nil {
				w.Header().Set(versionHeader, wireVersion)
				if r.Header.Get(versionHeader) != wireVersion || r.Header.Get("Content-Type") != mime {
					http.Error(w, "incompatible Open VLogs RPC protocol", http.StatusUpgradeRequired)
					return
				}
				var err error
				hops, err = strconv.Atoi(r.Header.Get(hopHeader))
				if err != nil || hops < 1 || hops > maxHops {
					http.Error(w, "invalid cluster hop count", http.StatusLoopDetected)
					return
				}
			}
			if method != "health" {
				gate := reads
				if method == "select/tail" {
					gate = tails
				}
				if insert || method == "force_flush" {
					gate = writes
				}
				select {
				case gate <- struct{}{}:
					defer func() { <-gate }()
				default:
					if method != "delete/run_task" || multipart == nil {
						w.Header().Set("X-Open-VLogs-Retryable", "1")
					}
					http.Error(w, "storage busy", http.StatusTooManyRequests)
					return
				}
			}
			maxBytes := int64(32 << 20)
			if insert {
				maxBytes = s.MaxInsertBytes
				if maxBytes <= 0 {
					maxBytes = 64 << 20
				}
			}
			if r.ContentLength > maxBytes {
				http.Error(w, errOversized.Error(), http.StatusRequestEntityTooLarge)
				return
			}
			r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
			ctx := context.WithValue(r.Context(), hopKey{}, hops)
			if vl {
				if method == "insert" && s.ReadOnly != nil && s.ReadOnly() {
					http.Error(w, "storage is read-only", http.StatusServiceUnavailable)
					return
				}
				s.VictoriaInsert(w, r.WithContext(ctx))
				return
			}
			if multipart != nil {
				multipart(w, r.WithContext(ctx))
				return
			}
			s.handle(ctx, w, r, method, maxBytes)
		}
		mux.HandleFunc("POST "+rpcRoot+method, handler)
		if method == "insert" && s.VictoriaInsert != nil {
			mux.HandleFunc("POST /internal/insert", handler)
		}
	}
}

func (s *Server) handle(ctx context.Context, w http.ResponseWriter, r *http.Request, method string, maxBytes int64) {
	badRequest := func(err error, detail string) {
		var sizeError *http.MaxBytesError
		if errors.Is(err, errOversized) || errors.As(err, &sizeError) {
			http.Error(w, errOversized.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, detail, http.StatusBadRequest)
	}
	rd := bufio.NewReaderSize(r.Body, 32<<10)
	headerLimit := min(maxBytes, maxRequestHeader)
	var q request
	if method == insertStrict {
		headerLimit = min(headerLimit, 256) // tenant and row count only
	}
	if method == submitTask || method == activeTasks || method == stopTask {
		q.deletes = new(deleteRequest)
		headerLimit = min(headerLimit, maxDeleteFrame)
	}
	kind, raw, err := readBoundedFrame(rd, headerLimit)
	strict := strictRequest{Rows: -1}
	if method == insertStrict {
		if err != nil || kind != msgStrictRequest || json.Unmarshal(raw, &strict) != nil || strict.Rows < 0 || strict.Rows > maxRows {
			badRequest(err, "invalid strict insert header")
			return
		}
		q.Tenant = strict.Tenant
	} else if q.deletes != nil {
		if err != nil || kind != msgDeleteRequest || !decodeDelete(raw, q.deletes) || q.deletes.Method != method || !q.deletes.valid() {
			badRequest(err, "invalid delete task request")
			return
		}
	} else if err != nil || kind != msgRequest || json.Unmarshal(raw, &q) != nil || q.Scan.Stats != nil || q.Scan.Parallelism > maxRPCReaders || q.Scan.Parallelism < 0 {
		badRequest(err, "invalid request header")
		return
	}
	var rows []logdata.Row
	if method == "insert" || strict.Rows > 0 {
		k, data, e := readBoundedFrame(rd, maxBytes-int64(len(raw)))
		if e != nil || k != msgRows {
			badRequest(e, "expected an event batch")
			return
		}
		rows, err = decodeRows(data)
		if err != nil || method == insertStrict && len(rows) != strict.Rows || validateInsert(q.Tenant, rows) != nil {
			http.Error(w, "invalid event batch", 400)
			return
		}
	}
	if _, err := rd.ReadByte(); err != io.EOF {
		badRequest(err, "invalid request body")
		return
	}
	if (method == "insert" || method == insertStrict) && s.ReadOnly != nil && s.ReadOnly() {
		w.Header().Set("X-Open-VLogs-Retryable", "1")
		http.Error(w, "storage is read-only", 503)
		return
	}
	w.Header().Set("Content-Type", mime)
	var frames io.Writer = w
	if r.Header.Get(responseEncoding) == "identity" {
		frames = uncompressed{w}
		w.Header().Set(responseEncoding, "identity")
	}
	if q.deletes != nil {
		s.handleDeletes(ctx, w, frames, *q.deletes)
		return
	}
	var out completion
	q.Scan.Stats = &out.Stats
	// Send a single frame only after the backend starts returning data.
	// Before that point a storage failure can still produce an HTTP 502.
	wrote := false
	visit := func(rows []logdata.Row) error {
		if len(rows) == 0 {
			return nil
		}
		wrote = true
		return writeRows(frames, rows)
	}
	switch method {
	case insertStrict:
		err = s.WriteStrict(ctx, q.Tenant, rows)
		if err == nil {
			_ = writeJSON(frames, msgStrictEnd, len(rows))
			return
		}
	case "insert":
		err = s.Write(ctx, q.Tenant, rows)
		if err == nil {
			out.Stored = int64(len(rows))
		}
	case "force_flush":
		err = s.Flush(ctx)
	case "select/tenant_ids":
		out.Tenants, err = s.Reader.Tenants(ctx, q.Scan.Start, q.Scan.End)
	case "select/scan":
		var ok bool
		if ctx, ok = search.BeginDurableRead(ctx, s.Reader, w, r); !ok {
			return
		}
		if search.DurableRead(ctx) {
			q.Scan.AllowPartial = false
		}
		if s.counts(ctx, w, r, frames, q) {
			return
		}
		err = s.Reader.Scan(ctx, q.Tenant, q.Scan, visit)
	case "select/tail":
		var tail store.Subscription
		tail, err = s.Reader.Subscribe(ctx, q.Tenant)
		if err == nil {
			defer tail.Close()
			err = tail.History(ctx, q.Scan, visit)
			if err == nil {
				wrote = true
				err = writeJSON(frames, msgLive, out)
				if err == nil {
					err = push(ctx, w, frames, tail)
				}
			}
		}
	case "delete/run_task":
		if q.Filter == "" || q.Now == 0 {
			http.Error(w, "filter and time required", 400)
			return
		}
		out.Deleted, err = s.Delete(ctx, q.Tenant, q.Filter, time.Unix(0, q.Now).UTC())
	}
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		if !wrote {
			if errors.Is(err, store.ErrLowSpace) && method == "insert" {
				w.Header().Set("X-Open-VLogs-Retryable", "1")
			}
			http.Error(w, "storage operation failed", http.StatusBadGateway)
			return
		}
		_ = writeJSON(frames, msgError, completion{Error: "incomplete storage operation"})
		return
	}
	if writeJSON(frames, msgEnd, out) != nil && !wrote {
		http.Error(w, "response exceeds RPC limit", 502)
	}
}
func push(ctx context.Context, w http.ResponseWriter, frames io.Writer, tail store.Subscription) error {
	rc := http.NewResponseController(w)
	if err := rc.Flush(); err != nil {
		return err
	}
	ping := time.NewTicker(10 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ping.C:
			if err := writeFrame(frames, msgHeartbeat, nil); err != nil {
				return err
			}
		case batch, ok := <-tail.Updates():
			if !ok {
				return tail.Err()
			}
			if err := writeRows(frames, batch); err != nil {
				return err
			}
		}
		if err := rc.Flush(); err != nil {
			return err
		}
	}
}

// DeleteLocal resolves relative times at the same instant on every shard.
func DeleteLocal(db *store.DB) func(context.Context, logdata.Tenant, string, time.Time) (int64, error) {
	return func(ctx context.Context, t logdata.Tenant, filter string, now time.Time) (int64, error) {
		if db.ReadOnly() {
			return 0, store.ErrLowSpace
		}
		match, err := search.CompileDelete(ctx, db, t, filter, now)
		if err != nil {
			return 0, err
		}
		return db.Delete(ctx, t, match)
	}
}
