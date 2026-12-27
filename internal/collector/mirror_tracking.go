package collector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptrace"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

const labelConflictMarker = "stream-label-conflict"

// BindIngest must run before serving any input. A tracked relay also
// checks incoming labels before protocol decoders can discard them.
func (q *Queue) BindIngest(s *ingest.Server) {
	s.Write = q.Write
	if q.mirrorDir != "" {
		s.RejectStreamConflict = func() {
			q.writers.Lock()
			defer q.writers.Unlock()
			if !q.closed {
				q.rejectConflictLocked(1)
			}
		}
	}
}

// Called with writers held. A matching inventory after this refusal
// cannot prove the producers' schema survived. Terminate any active hold
// and keep the reason on disk through restarts, without recording content.
func (q *Queue) rejectConflictLocked(count int) {
	q.mu.Lock()
	q.uncertain, q.labelConflict = true, true
	q.refused += uint64(count)
	q.releaseLocked()
	stored := q.conflictStored
	q.mu.Unlock()
	if stored {
		return
	}
	path := filepath.Join(q.mirrorDir, labelConflictMarker)
	err := writeSync(path)
	if err == nil || os.IsExist(err) {
		err = syncDir(q.mirrorDir)
	}
	q.mu.Lock()
	q.conflictStored = err == nil
	q.mu.Unlock()
}

// A timed-out POST may still be executing after its retry has been accepted.
// A successful drain alone can therefore never certify a mirror after a lost
// acknowledgement. Store one durable in-flight marker per sending worker.
// A kill during a send leaves a marker behind and prevents the next process
// from silently signing off. Delivery continues with its usual at-least-once
// semantics. No request bodies, URLs or credentials go into these markers.
func (q *Queue) openMirrorTracking(enable, fresh bool) error {
	dir := filepath.Join(q.dir, ".ovagent-mirror-v1")
	info, err := os.Lstat(dir)
	if !enable {
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return errors.New("this queue uses mirror control, restore mirrorAuthKey and the original receivers")
	}
	pair, pairErr := q.mirrorTargets()
	if pairErr != nil {
		return pairErr
	}
	identity := "targets-" + pair[0] + "-" + pair[1]
	if os.IsNotExist(err) {
		// A drained ordinary spool cannot exclude a remote POST that is
		// still executing. It cannot be upgraded in place.
		entries, err := os.ReadDir(q.dir)
		if err != nil {
			return err
		}
		if !fresh || len(entries) != 1 || entries[0].Name() != ".ovagent.lock" {
			return errors.New("mirror control requires a fresh queue and quiescent receivers, see docs/mirror.md")
		}
		if err := os.Mkdir(dir, 0700); err != nil {
			return err
		}
		if err := writeSync(filepath.Join(dir, identity)); err != nil {
			return err
		}
		if err := syncDir(dir); err != nil {
			return err
		}
		if err := syncDir(q.dir); err != nil {
			return err
		}
	} else if err != nil {
		return err
	} else if !info.IsDir() {
		return errors.New("invalid mirror tracking directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	matched := false
	for _, e := range entries {
		if e.Name() == identity && e.Type().IsRegular() {
			matched = true
		} else {
			q.uncertain = true
			if e.Name() == labelConflictMarker {
				q.labelConflict, q.conflictStored = true, true
			}
		}
	}
	if !matched {
		return errors.New("this mirror queue is bound to its two original receivers")
	}
	q.mirrorDir = dir
	return nil
}

func (q *Queue) sendTracked(ctx context.Context, t *target, tenant logdata.Tenant, data []byte, marker string) (response, error) {
	q.mu.Lock()
	uncertain := q.uncertain && (!q.labelConflict || q.conflictStored)
	q.mu.Unlock()
	if uncertain {
		return t.send(ctx, tenant, data), nil
	}
	if err := writeSync(marker); err != nil {
		// The name belongs exclusively to this worker. Existing attempts
		// from a previous process were checked before workers started.
		_ = os.Remove(marker)
		return response{}, err
	}
	if err := syncDir(q.mirrorDir); err != nil {
		_ = os.Remove(marker)
		return response{}, err
	}
	// A refusal to connect cannot have reached the server. Once connected,
	// an error (including a gateway timeout) cannot prove non-delivery.
	var connected atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
	reply := t.send(httptrace.WithClientTrace(ctx, trace), tenant, data)
	clean := reply.status == 0 && !connected.Load() || reply.status == http.StatusOK && !reply.nonstandard && reply.skipped == 0
	if clean && os.Remove(marker) == nil && syncDir(q.mirrorDir) == nil {
		return reply, nil
	}
	q.mu.Lock()
	q.uncertain = true
	q.releaseLocked()
	q.mu.Unlock()
	return reply, nil
}
