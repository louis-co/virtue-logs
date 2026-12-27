package search

import (
	"net/url"
	"strings"
	"testing"
	"unsafe"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestFacetOwnsDuplicateKeys(t *testing.T) {
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: 1024}}
	stage := p.facetStage(distSpec{keepConst: true})
	// Use different source strings holding the same first two characters,
	// as returned by an extraction from a much larger message.
	original := []string{"kx" + strings.Repeat("a", 1<<20), "kx" + strings.Repeat("b", 1<<20)}
	for _, s := range original {
		if _, err := stage.Apply([]ql.Row{{Fields: map[string]string{s[:1]: s[1:2]}}}); err != nil {
			t.Fatal(err)
		}
	}
	out, err := stage.Finish()
	if err != nil || len(out) != 1 || out[0].Fields["hits"] != "2" || out[0].Fields["field_name"] != "k" || out[0].Fields["field_value"] != "x" {
		t.Fatal(out, err)
	}
	for _, s := range original {
		if unsafe.StringData(out[0].Fields["field_name"]) == unsafe.StringData(s) || unsafe.StringData(out[0].Fields["field_value"]) == unsafe.StringData(s[1:]) {
			t.Fatal("a tiny facet pinned a source message")
		}
	}
}

func TestUnionTransfersOwnership(t *testing.T) {
	p := Plan{env: ql.Env{Context: t.Context(), MaxBytes: 1024}}
	stage, err := p.combineStage("union", "rows({key:orig})")
	if err != nil {
		t.Fatal(err)
	}
	out, err := stage.Finish()
	if err != nil || len(out) != 1 || out[0].Fields["key"] != "orig" {
		t.Fatal(out, err)
	}
	out[0].Fields["key"] = strings.Repeat("x", 1<<20)
	if rows, err := stage.Finish(); err != nil || rows != nil {
		t.Fatal("plan retained transformed union rows")
	}
}

func TestHitsLocalMemoryRejection(t *testing.T) {
	f := setup(t)
	f.srv.MaxMemory = 1024
	pool := ql.NewMemoryPool(1 << 20)
	f.srv.SharedMemory = pool
	v := url.Values{"query": {"*"}, "step": {"1s"}}
	w := f.request(t, "hits", v)
	if w.Code != 422 || f.srv.Totals.MemoryRejected.Load() != 1 || pool.Rejected() != 0 || pool.Used() != 0 {
		t.Fatalf("local rejection HTTP %d %.140s, local rejected %d, shared rejected %d used %d", w.Code, w.Body, f.srv.Totals.MemoryRejected.Load(), pool.Rejected(), pool.Used())
	}
	v.Set("step", "1ns")
	if w = f.request(t, "hits", v); w.Code != 400 || f.srv.Totals.MemoryRejected.Load() != 1 || !strings.Contains(w.Body.String(), "too many hit buckets") {
		t.Fatalf("absolute bucket check HTTP %d %.140s", w.Code, w.Body)
	}
}
