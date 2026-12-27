package main

import (
	"testing"
	"time"
)

func TestHECAckFlags(t *testing.T) {
	o, err := parseOptions()
	if err != nil || o.config.SplunkEnableACK || o.config.SplunkAckMaxPending != 100000 || o.config.SplunkAckTTL != 10*time.Minute {
		t.Fatal("invalid defaults", err)
	}
	o, err = parseOptions("-splunk.enableACK", "-splunk.ackMaxPending=200", "-splunk.ackTTL=90s")
	if err != nil || !o.config.SplunkEnableACK || o.config.SplunkAckMaxPending != 200 || o.config.SplunkAckTTL != 90*time.Second {
		t.Fatal("invalid settings", err)
	}
}
