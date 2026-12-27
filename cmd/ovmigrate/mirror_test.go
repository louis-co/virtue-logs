package main

import (
	"io"
	"testing"
	"time"
)

func TestMirrorFlags(t *testing.T) {
	get := func(string) string { return "" }
	base := []string{"-source=http://localhost:1", "-destination=http://localhost:2", "-start=100ns", "-end=200ns"}
	relay := "-check-mirror=http://localhost:3"
	opts, err := parse(append(base, relay), get, io.Discard)
	if err != nil || opts.live.RelayURL != "http://localhost:3" || opts.live.Hold != 45*time.Second || opts.verify || opts.Write || opts.Reconcile {
		t.Fatal("bad mirror defaults", err)
	}
	for _, bad := range [][]string{{"-check-mirror="}, {"-mirror-hold=3s"}, {relay, "-verify"}, {relay, "-write"}, {relay, "-resume"}, {relay, "-reconcile"}, {relay, "-require-source-scope"}, {relay, "-rebalance"}} {
		if _, err := parse(append(base, bad...), get, io.Discard); err == nil {
			t.Errorf("unexpectedly accepted %v", bad)
		}
	}
}
