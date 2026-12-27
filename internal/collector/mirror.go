package collector

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/mirror"
)

// deliveryHold is protected by Queue.mu. Each target's pending slice starts
// with already-claimed packets, then unclaimed packets in publish order.
// Removing any prefix claim decrements through; packets added during the
// hold can never be coalesced into a send from before it.
type deliveryHold struct {
	id       string
	expires  time.Time
	timer    *time.Timer
	through  map[*target]int
	buffered uint64
}

func (q *Queue) mirrorTargets() ([2]string, error) {
	var bases [2]string
	if q.shard || len(q.targets) != 2 {
		return bases, errors.New("mirror control requires exactly two replicated destinations")
	}
	for i, t := range q.targets {
		u, err := url.Parse(t.cfg.URL)
		if err != nil || t.cfg.Format != "native" || t.cfg.DropInvalid || t.cfg.optional() || u.RawQuery != "version=v1" || len(t.cfg.Headers) > 0 || u.RawPath != "" {
			return bases, errors.New("mirror control requires two native v1 destinations without custom headers, query options or dropping")
		}
		var ok bool
		u.Path, ok = strings.CutSuffix(u.Path, "/insert/multitenant/native")
		if !ok {
			u.Path, ok = strings.CutSuffix(u.Path, "/insert/native")
			if !ok {
				return bases, errors.New("mirror destinations must use /insert/native or /insert/multitenant/native")
			}
		}
		u.RawQuery = ""
		bases[i] = u.String()
	}
	return mirror.Targets(bases[0], bases[1])
}

func (q *Queue) releaseLocked() {
	if q.hold != nil {
		q.hold.timer.Stop()
		// A long coalescing window must not prolong a canceled check.
		for _, t := range q.targets {
			for i := range t.pending {
				t.pending[i].readyAt = time.Time{}
			}
		}
		q.hold = nil
		q.notify()
	}
}

func (q *Queue) mirrorStep(req mirror.Request, targets [2]string) (mirror.State, error) {
	var state mirror.State
	if req.Version != mirror.Version || req.Targets != targets {
		return state, errors.New("relay version or receiver pair does not match")
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return state, ErrClosed
	}
	if h := q.hold; h != nil && !time.Now().Before(h.expires) {
		q.releaseLocked()
	}
	switch req.Action {
	case "begin":
		if req.ID != "" || req.HoldMillis < 1000 || req.HoldMillis > mirror.MaxHold.Milliseconds() {
			return state, errors.New("invalid mirror duration or identifier")
		}
		if q.hold != nil {
			return state, errors.New("another mirror check is active")
		}
		if q.labelConflict {
			return state, errors.New("verified relay refused conflicting stream labels, inspect the producer schema")
		}
		if q.uncertain {
			return state, errors.New("unresolved remote delivery outcome, inspect mirror spool")
		}
		if !q.ready() {
			return state, errors.New("relay not ready")
		}
		d := time.Duration(req.HoldMillis) * time.Millisecond
		h := &deliveryHold{id: rand.Text(), expires: time.Now().Add(d), through: make(map[*target]int)}
		for _, t := range q.targets {
			h.through[t] = len(t.pending)
		}
		q.hold = h
		h.timer = time.AfterFunc(d, func() {
			q.mu.Lock()
			defer q.mu.Unlock()
			if q.hold == h {
				q.releaseLocked()
			}
		})
		q.notify()
	case "status", "release":
		if q.hold == nil || req.ID != q.hold.id || req.HoldMillis != 0 {
			return state, errors.New("mirror check expired or no longer active")
		}
	default:
		return state, errors.New("invalid mirror action")
	}
	h := q.hold
	state = mirror.State{Version: mirror.Version, Targets: targets, ID: h.id, Healthy: !q.uncertain && q.ready(), Buffered: h.buffered}
	for t, n := range h.through {
		state.Pending += n
		if t.droppedRows > 0 {
			state.Healthy = false
		}
	}
	if req.Action == "release" {
		q.releaseLocked()
		state.Released = true
	}
	return state, nil
}

// The mirror API always authenticates its own control credential. It never
// accepts query-string secrets or a normal shipping credential.
func (q *Queue) mirrorHandler(o RelayOptions, auth Auth) (http.HandlerFunc, error) {
	targets, err := q.mirrorTargets()
	if err != nil {
		return nil, err
	}
	other := []Secret{auth.Bearer, auth.Password, o.MetricsKey, o.ProfileKey, o.FlagsKey}
	for _, t := range q.targets {
		other = append(other, t.cfg.Bearer, t.cfg.Password, t.cfg.ProxyPassword, t.cfg.OAuth2.ClientSecret)
	}
	expected := func() string {
		token, err := o.MirrorKey.read()
		if err != nil || token == "" || strings.ContainsAny(token, " \r\n\t") {
			return ""
		}
		// Check references again on each request, including after rotation.
		for _, key := range other {
			if !key.configured() {
				continue
			}
			secret, err := key.read()
			if err != nil || token == secret {
				return ""
			}
		}
		return "Bearer " + token
	}
	if expected() == "" {
		return nil, errors.New("mirrorAuthKey must be a separate credential")
	}
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		token, values := expected(), r.Header.Values("Authorization")
		if r.Method != "POST" || r.URL.ForceQuery || r.URL.EscapedPath() != mirror.Path || r.URL.RawQuery != "" || token == "" || len(values) != 1 || subtle.ConstantTimeCompare([]byte(token), []byte(values[0])) != 1 {
			http.Error(w, "access denied", http.StatusForbidden)
			return
		}
		var req mirror.Request
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 2048))
		dec.DisallowUnknownFields()
		if dec.Decode(&req) != nil || dec.Decode(new(any)) != io.EOF {
			http.Error(w, "invalid mirror request", http.StatusBadRequest)
			return
		}
		state, err := q.mirrorStep(req, targets)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(state)
	}, nil
}
