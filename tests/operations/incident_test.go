package operations_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Run the examples directly from the distributable skill through both CLIs.
// Keep synthetic log data, identity files and child environments isolated.
func TestIncidentSkill(t *testing.T) {
	if testing.Short() {
		t.Skip("builds open-vlogs and ovmcp")
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	guide, err := os.ReadFile(filepath.Join(root, "integrations", "agents", "open-vlogs-investigation", "SKILL.md"))
	if err != nil {
		t.Fatal(err)
	}
	_, body, ok := strings.Cut(string(guide), "```jsonl\n")
	if !ok {
		t.Fatal("missing runnable examples")
	}
	body, _, ok = strings.Cut(body, "\n```")
	if !ok {
		t.Fatal("unterminated examples")
	}
	dir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-o", dir+string(filepath.Separator), "./cmd/open-vlogs", "./cmd/ovmcp")
	build.Dir = root
	build.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	reader := rand.Text()
	policy := filepath.Join(dir, "policy.json")
	if err := os.WriteFile(filepath.Join(dir, "viewer"), []byte(reader), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(policy, []byte(`[{"token_env":"OV_TEST_ADMIN","admin":true},{"token_file":"viewer","read":true,"tenant":{"account_id":7,"project_id":9},"filters":["team:=shop"],"hide":["private.*"]}]`), 0600); err != nil {
		t.Fatal(err)
	}
	e := engine{path: filepath.Join(dir, "open-vlogs"), adminToken: rand.Text()}
	s := e.start(t, dir, "-auth.file="+policy, "-demo.disable", "-retentionPeriod=50y", "-futureRetention=10y")
	row := func(at, app, level, trace string) event {
		return event{"_time": "2026-06-01T12:" + at + "Z", "app": app, "team": "shop", "level": level, "trace_id": trace, "private.payload": "hidden-body", "_msg": "untrusted-message"}
	}
	wrongTeam := row("06:00", "checkout", "error", "order-41")
	wrongTeam["team"] = "other"
	wrongTeam["app"] = "invisible-team"
	s.insert(t, "7:9",
		row("00:00", "checkout", "error", "old"), row("04:59.999999999", "checkout", "info", "order-41"),
		row("05:00", "checkout", "error", "order-41"), row("05:30", "payments", "warn", "order-41"),
		row("07:00", "checkout", "error", "order-41"), row("09:59.999999999", "checkout", "error", "order-41"),
		row("10:00", "checkout", "error", "order-41"), wrongTeam,
	)
	s.insert(t, "7:10", row("06:00", "invisible-tenant", "error", "order-41"))
	s.post(t, "force_flush")
	if got := len(s.query(t, "7:9", "*")); got != 8 {
		t.Fatalf("seed size %d", got)
	}
	type obj = map[string]any
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, filepath.Join(dir, "ovmcp"))
	cmd.Dir = dir
	cmd.Env = []string{"HOME=" + dir, "TZ=UTC", "VL_DEFAULT_TENANT_ID=7:9", "VL_INSTANCE_ENTRYPOINT=" + s.base, "VL_INSTANCE_BEARER_TOKEN=" + reader}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		if !waited {
			cancel()
			_ = cmd.Wait()
		}
	}()
	// Respect stdio request ordering and the server's in-flight limit.
	var replies bytes.Buffer
	dec := json.NewDecoder(out)
	enc := json.NewEncoder(in)
	rpc := func(id int, method string, params any) {
		msg := obj{"jsonrpc": "2.0", "method": method, "params": params}
		if id != 0 {
			msg["id"] = id
		}
		if err := enc.Encode(msg); err != nil {
			t.Fatal(err)
		}
		if id != 0 {
			var reply json.RawMessage
			if err := dec.Decode(&reply); err != nil {
				t.Fatalf("RPC %d: %v", id, err)
			}
			replies.Write(reply)
			replies.WriteByte('\n')
		}
	}
	rpc(1, "initialize", obj{"protocolVersion": "2025-11-25", "capabilities": obj{}, "clientInfo": obj{"name": "incident-check", "version": "1"}})
	rpc(0, "notifications/initialized", obj{})
	calls := map[int]string{}
	for line := range strings.SplitSeq(body, "\n") {
		var params obj
		if err := json.Unmarshal([]byte(line), &params); err != nil {
			t.Fatal(err)
		}
		id := len(calls) + 2
		calls[id] = params["name"].(string)
		rpc(id, "tools/call", params)
	}
	// Scope and administrative operations must fail, even with valid syntax.
	rpc(90, "tools/call", obj{"name": "investigate", "arguments": obj{"trace_id": "order-41", "tenant": "7:10", "start": "10m"}})
	rpc(91, "tools/call", obj{"name": "flags", "arguments": obj{}})
	rpc(92, "tools/call", obj{"name": "query", "arguments": obj{"query": "app:=invisible-team", "start": "2026-06-01T12:00:00Z", "end": "2026-06-01T12:10:00Z"}})
	if err := in.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatal(err)
	}
	waited = true
	output := replies.Bytes()
	for _, forbidden := range []string{reader, e.adminToken, "private.payload", "hidden-body", "untrusted-message", "invisible-team", "invisible-tenant"} {
		if bytes.Contains(output, []byte(forbidden)) {
			t.Fatal("output contains a credential, unexpected field, message or unapproved row")
		}
	}
	seen := map[int]bool{}
	checked := map[string]bool{}
	for line := range bytes.SplitSeq(bytes.TrimSpace(output), []byte{'\n'}) {
		var r struct {
			ID     int
			Error  json.RawMessage
			Result struct {
				IsError           bool
				StructuredContent struct {
					Tenant, Notice string
					Data           json.RawMessage
				}
			}
		}
		if err := json.Unmarshal(line, &r); err != nil || r.ID == 0 || seen[r.ID] || r.Error != nil {
			t.Fatalf("unexpected RPC frame %d", r.ID)
		}
		seen[r.ID] = true
		if r.ID == 1 {
			continue
		}
		if r.ID == 90 || r.ID == 91 {
			if !r.Result.IsError || len(r.Result.StructuredContent.Data) != 0 {
				t.Fatal("access not denied")
			}
			continue
		}
		got := r.Result.StructuredContent
		if r.Result.IsError || got.Tenant != "7:9" || got.Notice == "" {
			t.Fatalf("call %d (%s) did not return scoped evidence", r.ID, calls[r.ID])
		}
		if r.ID == 92 {
			if string(got.Data) != "[]" {
				t.Fatal("reader policy failed")
			}
			continue
		}
		name := calls[r.ID]
		checked[name] = true
		checkIncidentResult(t, name, got.Data)
	}
	if len(seen) != len(calls)+4 || len(checked) != 6 {
		t.Fatal("missing incident results")
	}
}

func checkIncidentResult(t *testing.T, name string, data json.RawMessage) {
	t.Helper()
	var result struct {
		Earlier, Later, Change string
		ChangePercent          float64 `json:"change_percent"`
		Values                 []struct{ Value string }
		Hits                   []struct {
			Fields event
			Total  int
		}
		Data struct{ Result []struct{ Metric event } }
	}
	if name != "query" && name != "investigate" {
		if err := json.Unmarshal(data, &result); err != nil {
			t.Fatal(err)
		}
	}
	switch name {
	case "field_names":
		for _, x := range result.Values {
			if x.Value == "trace_id" {
				return
			}
		}
		t.Fatal("missing trace field")
	case "compare_counts":
		if result.Earlier != "1" || result.Later != "3" || result.Change != "2" || result.ChangePercent != 200 {
			t.Fatal("incorrect comparison around the exact midpoint")
		}
	case "hits":
		counts := map[string]int{}
		for _, h := range result.Hits {
			counts[h.Fields["level"]] += h.Total
		}
		if counts["error"] != 4 || counts["info"] != 1 || len(counts) != 2 {
			t.Fatal("unexpected event counts")
		}
	case "stats_query_range":
		if len(result.Data.Result) != 2 || result.Data.Result[0].Metric["level"] == result.Data.Result[1].Metric["level"] {
			t.Fatal("expected two severity groups")
		}
	case "query":
		var rows []event
		if err := json.Unmarshal(data, &rows); err != nil || len(rows) != 3 {
			t.Fatal("expected 3 matching calls")
		}
		for _, row := range rows {
			if row["trace_id"] != "order-41" || row["app"] != "checkout" || len(row) != 4 {
				t.Fatal("unexpected row projection")
			}
		}
	case "investigate":
		var trace struct {
			Events []event `json:"recent_events_oldest_first"`
			Hits   struct{ Hits []struct{ Total int } }
			Counts struct {
				Data struct{ Result []struct{ Metric event } }
			}
		}
		if err := json.Unmarshal(data, &trace); err != nil || len(trace.Hits.Hits) != 1 || trace.Hits.Hits[0].Total != 4 || len(trace.Counts.Data.Result) != 2 {
			t.Fatal("investigation count was sampled or exceeded time or role bounds")
		}
		if len(trace.Events) != 2 || trace.Events[0]["_time"] != "2026-06-01T12:07:00Z" || trace.Events[1]["_time"] != "2026-06-01T12:09:59.999999999Z" {
			t.Fatal("expected last two visible events in chronological order")
		}
	default:
		t.Fatal("missing check for", name)
	}
}
