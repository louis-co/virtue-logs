package main

import "testing"

func TestDeletionMarkerModes(t *testing.T) {
	const flag = "-allow-deletion-markers"
	get := func(string) string { return "" }
	base := []string{"-source=http://127.0.0.1:1", "-destination=http://127.0.0.1:2"}
	window := []string{"-source-tenant=7:9", "-start=2026-06-01T00:00:00Z", "-end=2026-06-01T01:00:00Z"}
	opts := func(args ...string) []string { return append(append(append([]string{}, base...), window...), args...) }
	c, err := parse(opts(), get, nil)
	if err != nil || c.AllowDeletionMarkers {
		t.Fatalf("strict default changed: %v", err)
	}
	for _, mode := range [][]string{nil, {"-verify"}, {"-write"}, {"-write", "-resume"}, {"-reconcile"}, {"-reconcile", "-write", "-stage-limit=4096"}} {
		c, err := parse(append(opts(flag), mode...), get, nil)
		if err != nil || !c.AllowDeletionMarkers {
			t.Errorf("mode %v: %v", mode, err)
		}
	}
	for _, args := range [][]string{
		opts(flag, "-require-source-scope", "-reconcile"),
		opts(flag, "-check-mirror=http://127.0.0.1:3"),
		opts(flag, "-rebalance"),
		opts(flag, "-map-stream-id=000000000000000000000000000000000000000000000001"),
		append(base, "-replay-queries=manifest.json", flag),
	} {
		if _, err := parse(args, get, nil); err == nil {
			t.Errorf("unexpectedly accepted %v", args)
		}
	}
}
