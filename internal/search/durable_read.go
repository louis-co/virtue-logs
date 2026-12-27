package search

import (
	"context"
	"net/http"
	"slices"

	"github.com/louis-co/open-vlogs/internal/store"
)

// A migration inventory covers the data read by this particular scan. A
// separate health probe can reach a different backend or outlive a restart.
const RequireDurableRead = "X-Open-VLogs-Require-Durable-Read"
const DurabilityHeader = "X-Open-VLogs-Durability"

type durableReadKey struct{}

// DurableRead applies to the complete query, including nested lookups and
// count reductions. Ordinary interactive reads retain their existing policy.
func DurableRead(ctx context.Context) bool {
	return ctx.Value(durableReadKey{}) != nil
}

func ConfirmedSync(h http.Header) bool {
	return slices.Equal(h.Values(DurabilityHeader), []string{"sync"})
}

// BeginDurableRead is shared by the public query and private scan handlers.
// A forwarding source may participate only when it requires the same receipt
// from every child. The header is meaningful only for a complete response,
// including the terminal frame or trailers.
func BeginDurableRead(ctx context.Context, src Source, w http.ResponseWriter, r *http.Request) (context.Context, bool) {
	want := r.Header.Values(RequireDurableRead)
	if len(want) == 0 {
		return ctx, true
	}
	if !slices.Equal(want, []string{"sync"}) {
		http.Error(w, "expected a single sync read requirement", http.StatusBadRequest)
		return ctx, false
	}
	ok := false
	switch s := src.(type) {
	case *store.DB:
		ok = s != nil && !s.Buffered()
	case interface{ SupportsDurableReads() bool }:
		ok = s.SupportsDurableReads()
	}
	if !ok || len(w.Header().Values(DurabilityHeader)) > 0 && !ConfirmedSync(w.Header()) {
		http.Error(w, "cannot confirm synced storage for this read", http.StatusPreconditionFailed)
		return ctx, false
	}
	w.Header().Set(DurabilityHeader, "sync")
	return context.WithValue(ctx, durableReadKey{}, true), true
}
