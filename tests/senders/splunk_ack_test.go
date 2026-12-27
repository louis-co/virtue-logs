package senders

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSplunkACKProcessRestart(t *testing.T) {
	bin := os.Getenv("OPEN_VLOGS_TEST_SERVER")
	if bin == "" {
		t.Skip("set OPEN_VLOGS_TEST_SERVER to a local Open VLogs binary")
	}
	dir := t.TempDir()
	run := func() (string, *process) {
		origin, _, p := startReceiver(t, dir, bin, "-splunk.enableACK", "-inmemoryDataFlushInterval=1h")
		return origin, p
	}
	origin, p := run()
	post := func(path, data string, result any) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", origin+"/services/collector/"+path, strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Splunk-Request-Channel", "91567d54-4378-4e44-9621-ee2859931421")
		resp, err := local.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != 200 {
			t.Fatalf("HTTP %d from %s", resp.StatusCode, path)
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(result); err != nil {
			t.Fatal(err)
		}
	}
	var ack struct {
		ID uint64 `json:"ackId"`
	}
	post("event", `{"event":"confirmed before shutdown"}`, &ack)
	if ack.ID == 0 {
		t.Fatal("missing receipt")
	}
	// Kill only this disposable subprocess. No orderly flush may hide a
	// missing WAL commit between the HEC response and the restart.
	if err := p.cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	p.stop()
	origin, _ = run()
	var poll struct {
		Acks map[uint64]bool `json:"acks"`
	}
	post("ack", fmt.Sprintf(`{"acks":[%d]}`, ack.ID), &poll)
	if v, ok := poll.Acks[ack.ID]; !ok || v {
		t.Fatal("unexpected confirmation after restart")
	}
	got := rows(t, origin, "")
	if len(got) != 1 || got[0]["_msg"] != "confirmed before shutdown" {
		t.Fatalf("row not recovered: %v", got)
	}
}

// A successful HEC event status alone is not enough. An actual collector
// must recognize the issued numeric ID and request its status on the same
// channel using the same tenant and credentials.
func TestReleasedVectorSplunkACK(t *testing.T) {
	bin, vector := os.Getenv("OPEN_VLOGS_TEST_SERVER"), os.Getenv("OPEN_VLOGS_TEST_VECTOR")
	if bin == "" || vector == "" {
		t.Skip("set OPEN_VLOGS_TEST_SERVER and OPEN_VLOGS_TEST_VECTOR")
	}
	const project = "87"
	origin, _ := server(t, bin, "-splunk.enableACK", "-splunk.ackMaxPending=8", "-splunk.ackTTL=1m")
	s := sender{"vector-splunk", "VECTOR", "vector-splunk-ack.yaml", "/services/collector/event", ""}
	g := &relay{target: origin, path: s.path, pin: project, retry: os.Getenv("OPEN_VLOGS_TEST_RETRY") == "1"}
	proxy := httptest.NewServer(g)
	t.Cleanup(proxy.Close)
	client := s.launch(t, vector, proxy.URL, project)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("collector output:\n%s\n%s", client.log(), g.summary())
		}
	})
	const poll = "/services/collector/ack"
	var history []exchange
	for deadline := time.Now().Add(16 * time.Second); time.Now().Before(deadline); {
		client.check(t)
		g.mu.Lock()
		history = slices.Clone(g.history)
		g.mu.Unlock()
		if slices.ContainsFunc(history, func(x exchange) bool { return x.path == poll }) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	var receipt struct {
		ID uint64 `json:"ackId"`
	}
	var query struct {
		IDs []uint64 `json:"acks"`
	}
	var result struct {
		Acks map[uint64]bool `json:"acks"`
	}
	var send, check exchange
	for _, x := range history {
		switch {
		case x.path == s.path && x.status == 200:
			send = x
		case x.path == poll:
			check = x
		}
	}
	if err := json.Unmarshal(send.reply, &receipt); err != nil || receipt.ID == 0 {
		t.Fatalf("no valid receipt: %v", err)
	}
	if check.encoding != "gzip" {
		t.Fatalf("expected a gzip poll, got %q", check.encoding)
	}
	zr, err := gzip.NewReader(bytes.NewReader(check.data))
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	if err := json.NewDecoder(io.LimitReader(zr, 64<<10)).Decode(&query); err != nil || !slices.Equal(query.IDs, []uint64{receipt.ID}) {
		t.Fatalf("collector did not poll for the receipt: %v", err)
	}
	if check.method != "POST" || check.status != 200 || check.tenant != "71:"+project || json.Unmarshal(check.reply, &result) != nil || !result.Acks[receipt.ID] {
		t.Fatal("receipt not confirmed")
	}
	for _, name := range []string{"X-Splunk-Request-Channel", "Authorization"} {
		if send.headers.Get(name) == "" || send.headers.Get(name) != check.headers.Get(name) {
			t.Fatalf("missing or changed %s", name)
		}
	}
	stored := rows(t, origin, project)
	s.validate(t, stored)
	g.validate(t, s, project, stored)
	if len(rows(t, origin, "")) != 0 {
		t.Fatal("events leaked to default tenant")
	}
	t.Log(g.summary())
}
