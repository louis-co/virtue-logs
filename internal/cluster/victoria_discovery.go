package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/louis-co/open-vlogs/internal/store"
)

const vlDiscoveryRequest = 4 << 10

// Discovery shares both the native tenant_ids path and the VictoriaLogs
// read budget. Only the authenticated local adapter may supply this handler.
func newVictoriaDiscovery(db *store.DB, authorize func(*http.Request) bool, slots chan struct{}) http.HandlerFunc {
	if db == nil || authorize == nil || slots == nil {
		return nil
	}
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if len(r.Header.Values("Authorization")) != 1 || r.Header.Get("Authorization") == "" || !authorize(r) {
			http.Error(w, "authenticated storage administrator required", http.StatusForbidden)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "storage busy", http.StatusTooManyRequests)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), vlReadTimeout)
		defer cancel()
		rc := http.NewResponseController(w)
		deadline, _ := ctx.Deadline()
		_ = rc.SetReadDeadline(deadline)
		_ = rc.SetWriteDeadline(deadline)
		r.Body = http.MaxBytesReader(w, r.Body, vlDiscoveryRequest)
		start, end, err := parseVLDiscovery(r)
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) || r.ContentLength > vlDiscoveryRequest {
				http.Error(w, "tenant discovery request too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "expected bounded VictoriaLogs tenant discovery", http.StatusBadRequest)
			}
			return
		}
		ids, err := db.TenantsLimited(ctx, start, end, vlReadRows)
		switch {
		case ctx.Err() != nil:
			http.Error(w, "tenant discovery canceled or timed out", http.StatusGatewayTimeout)
			return
		case errors.Is(err, store.ErrTooManyTenants), len(ids) > vlReadRows:
			http.Error(w, errVLReadLimit.Error(), http.StatusUnprocessableEntity)
			return
		case err != nil:
			http.Error(w, "incomplete tenant discovery", http.StatusBadGateway)
			return
		}
		data, err := json.Marshal(ids)
		if err != nil || len(data) > vlReadBytes {
			http.Error(w, errVLReadLimit.Error(), http.StatusUnprocessableEntity)
			return
		}
		if ctx.Err() != nil {
			http.Error(w, "tenant discovery canceled or timed out", http.StatusGatewayTimeout)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
	}
}

// The release sends exactly two unversioned decimal nanosecond parts.
// Never discard tenant overrides, policy options or ambiguous duplicate parts.
func parseVLDiscovery(r *http.Request) (int64, int64, error) {
	if r.ContentLength > vlDiscoveryRequest {
		return 0, 0, errVLReadForm
	}
	form, err := parseVLReadForm(r)
	if err != nil {
		return 0, 0, err
	}
	start, err := strconv.ParseInt(form["start"], 10, 64)
	if err != nil || start <= 0 || strconv.FormatInt(start, 10) != form["start"] {
		return 0, 0, errVLReadForm
	}
	end, err := strconv.ParseInt(form["end"], 10, 64)
	if err != nil || len(form) != 2 || strconv.FormatInt(end, 10) != form["end"] {
		return 0, 0, errVLReadForm
	}
	// Wire end is inclusive. MaxInt64 also represents an absent upper
	// bound. Reject it before converting to the store's half-open range.
	if end < start || end == math.MaxInt64 || end-start >= int64(31*24*time.Hour) {
		return 0, 0, errVLReadForm
	}
	return start, end + 1, nil
}
