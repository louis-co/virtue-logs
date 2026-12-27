package logmcp

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const pingJSON = `{"jsonrpc":"2.0","id":12,"method":"ping"}`
const notification = `{"jsonrpc":"2.0","method":"notifications/initialized"}`

func TestStdio(t *testing.T) {
	s := newTestServer(t, nil)
	var out bytes.Buffer
	in := strings.Join([]string{
		`{"jsonrpc":"2.0","id":"hello","method":"initialize","params":{"protocolVersion":"2025-11-25","clientInfo":{"name":"test","version":"1.0"},"capabilities":{}}}`,
		notification,
		pingJSON,
		`{"jsonrpc":"2.0","id":42,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":"42","method":"prompts/list"}`,
		`{"jsonrpc":"2.0","id":43,"method":"prompts/get","params":{"name":"documentation","arguments":{"query":"statistics"}}}`,
		`{"jsonrpc":"2.0","id":44,"method":"prompts/get","params":{"name":"investigate","arguments":{"trace_id":"a"}}}`,
		`{"jsonrpc":"2.0","id":45,"method":"tools/call","params":{"name":"documentation","arguments":{"query":"facets"}}}`,
		`{"jsonrpc":"2.0","id":46,"method":"tools/call","params":{"name":"query","arguments":{"query":"*","start":"60d"}}}`,
	}, "\n")
	if err := s.ServeStdio(t.Context(), strings.NewReader(in), &out); err != nil {
		t.Fatal(err)
	}
	byID := map[string]object{}
	for line := range strings.SplitSeq(strings.TrimSpace(out.String()), "\n") {
		var resp struct {
			ID     json.RawMessage
			Result object
			Error  *rpcError
		}
		if err := json.Unmarshal([]byte(line), &resp); err != nil || resp.Result == nil || resp.Error != nil {
			t.Fatalf("unexpected response %s", line)
		}
		byID[string(resp.ID)] = resp.Result
	}
	if len(byID) != 8 || byID[`"hello"`]["protocolVersion"] != "2025-11-25" || len(byID["12"]) != 0 {
		t.Fatalf("incorrect initialization or ping")
	}
	if len(byID["42"]["tools"].([]any)) != 15 || len(byID[`"42"`]["prompts"].([]any)) != 2 {
		t.Error("wrong advertised capabilities")
	}
	if byID["45"]["isError"] != false || byID["45"]["structuredContent"] == nil || byID["46"]["isError"] != true {
		t.Error("missing tool results")
	}
}

func TestInvalidFrames(t *testing.T) {
	s := newTestServer(t, nil)
	for _, tc := range []struct {
		line string
		code int
	}{
		{"{", -32700},
		{string([]byte{0xff}), -32700},
		{`[]`, -32600},
		{`{"id":42,"method":"ping"}`, -32600},
		{`{"jsonrpc":"2.0","id":null,"method":"ping"}`, -32600},
		{`{"jsonrpc":"2.0","id":1.25,"method":"ping"}`, -32600},
		{`{"jsonrpc":"2.0","id":1,"method":"ping","params":null}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"ping","params":{"_meta":42}}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"initialize"}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"server/discover"}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/list","params":{"cursor":"invalid"}}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"delete"}}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"prompts/get","params":{"name":"investigate","arguments":{"user":"test"}}}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"prompts/get","params":{"name":"documentation","arguments":false}}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"prompts/get","params":{"name":"documentation","arguments":{}}}`, -32602},
		{`{"jsonrpc":"2.0","id":1,"method":"logs/write"}`, -32601},
		{strings.Repeat("x", maxRPCBytes+3), -32600},
	} {
		var out bytes.Buffer
		err := s.ServeStdio(t.Context(), strings.NewReader(tc.line+"\n"+pingJSON+"\n"), &out)
		if err != nil {
			t.Fatal(err)
		}
		d := json.NewDecoder(&out)
		var bad, ok response
		if err := d.Decode(&bad); err != nil {
			t.Fatal(err)
		}
		if err := d.Decode(&ok); err != nil {
			t.Fatal(err)
		}
		// Tool replies can overtake or follow the next synchronous ping.
		if string(bad.ID) == "12" {
			bad, ok = ok, bad
		}
		if bad.Error == nil || bad.Error.Code != tc.code {
			t.Errorf("expected %d, got %v", tc.code, bad.Error)
		}
		if string(ok.ID) != "12" || ok.Error != nil {
			t.Error("expected recovery on next frame")
		}
	}
}

func TestStdioCancel(t *testing.T) {
	started, stopped := make(chan struct{}), make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
		close(stopped)
	}))
	defer backend.Close()
	service := newTestServer(t, configEnv{"VL_INSTANCE_ENTRYPOINT": backend.URL})
	input, writer := io.Pipe()
	defer input.Close()
	defer writer.Close()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	var out bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- service.ServeStdio(ctx, input, &out) }()
	_, _ = fmt.Fprintln(writer, `{"jsonrpc":"2.0","id":"work","method":"tools/call","params":{"name":"query","arguments":{"query":"*","start":"1m"}}}`)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not start")
	}
	_, _ = fmt.Fprintln(writer, `{"jsonrpc":"2.0","id":"work","method":"ping"}`)
	_, _ = fmt.Fprintln(writer, `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"work"}}`)
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream did not stop")
	}
	_, _ = fmt.Fprintln(writer, pingJSON)
	_ = writer.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Count(out.String(), "\n") != 2 || !strings.Contains(out.String(), "Duplicate active") || !strings.Contains(out.String(), `"id":12`) {
		t.Errorf("cancellation must suppress result, got %q", out.String())
	}
}

func modernFrame(method, name, version string) string {
	b, _ := json.Marshal(object{"jsonrpc": "2.0", "method": method, "id": 42, "params": object{
		"_meta": object{metaVersion: version, metaClient: object{}},
		"name":  name, "arguments": object{"query": "facets"},
	}})
	return string(b)
}

func TestModernProtocol(t *testing.T) {
	s := newTestServer(t, nil)
	for _, method := range []string{"server/discover", "tools/list", "prompts/list", "tools/call", "prompts/get"} {
		r, bad := parseRequest([]byte(modernFrame(method, "documentation", modernVersion)))
		if bad != nil {
			t.Fatal(bad.Error)
		}
		res := s.dispatch(t.Context(), r)
		result, ok := res.Result.(object)
		if !ok || result["resultType"] != "complete" || result["_meta"].(object)[metaServer] == nil {
			t.Errorf("%s missing metadata", method)
		}
		if method == "server/discover" && result["supportedVersions"] == nil {
			t.Error("missing versions")
		}
	}
	r, _ := parseRequest([]byte(modernFrame("server/discover", "", "2099-01-01")))
	if res := s.dispatch(t.Context(), r); res.Error == nil || res.Error.Code != -32022 || res.Error.Data == nil {
		t.Error("expected version negotiation")
	}
}

func TestStreamableHTTP(t *testing.T) {
	auth := rand.Text()
	s := newTestServer(t, configEnv{"MCP_SERVER_MODE": "http", "MCP_AUTH_TOKEN": auth})
	handler := s.HTTPHandler()
	run := func(method, path, body string, headers map[string]string, want int) string {
		t.Helper()
		r := httptest.NewRequest(method, "http://127.0.0.1:8081"+path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer "+auth)
		r.Header.Set("Content-Type", "application/json; charset=utf-8")
		r.Header.Set("Accept", "application/json, text/event-stream")
		for k, v := range headers {
			switch k {
			case "Host":
				r.Host = v
			case "duplicate":
				r.Header.Add("Authorization", "Bearer "+auth)
			default:
				r.Header.Set(k, v)
			}
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		out := w.Body.String()
		if w.Code != want {
			t.Errorf("%s %s expected %d got %d", method, path, want, w.Code)
		}
		if strings.Contains(out, auth) || w.Header().Get("Cache-Control") != "no-store" {
			t.Error("response confidentiality failure")
		}
		return out
	}
	noAuth := map[string]string{"Authorization": ""}
	for _, path := range []string{"/health/readiness", "/health/liveness"} {
		run("GET", path, "", noAuth, 200)
	}
	for _, path := range []string{"/", "/metrics", "/mcp"} {
		run("GET", path, "", noAuth, 401)
	}
	run("POST", "/mcp", pingJSON, map[string]string{"duplicate": "true"}, 401)
	run("POST", "/mcp", pingJSON, map[string]string{"Origin": "https://attacker.test"}, 403)
	run("POST", "/mcp", pingJSON, map[string]string{"Host": "arbitrary.test:8081"}, 403)
	run("POST", "/mcp", pingJSON, map[string]string{"Origin": "http://127.0.0.1:8081"}, 200)
	run("POST", "/mcp", pingJSON, map[string]string{"Accept": "text/event-stream"}, 406)
	run("POST", "/mcp", pingJSON, map[string]string{"Content-Type": "text/plain"}, 415)
	run("POST", "/mcp", strings.Repeat("b", maxRPCBytes+1), nil, 413)
	run("POST", "/mcp", "{", nil, 400)
	run("POST", "/mcp", pingJSON, map[string]string{"MCP-Protocol-Version": "2099-01-01"}, 400)
	if run("POST", "/mcp", notification, nil, 202) != "" {
		t.Error("expected empty 202")
	}
	run("GET", "/mcp", "", nil, 405)
	run("DELETE", "/mcp", "", nil, 405)
	run("POST", "/metrics", "", nil, 405)
	run("GET", "/anything", "", nil, 404)
	if !strings.Contains(run("GET", "/", "", nil, 200), "investigate") {
		t.Error("missing tool catalogue")
	}
	if !strings.Contains(run("GET", "/metrics", "", nil, 200), "ovmcp_requests_total") {
		t.Error("missing metrics")
	}
	raw := modernFrame("tools/call", "documentation", modernVersion)
	headers := map[string]string{"Mcp-Method": "tools/call", "Mcp-Name": "=?base64?" + base64.StdEncoding.EncodeToString([]byte("documentation")) + "?=", "MCP-Protocol-Version": modernVersion}
	if !strings.Contains(run("POST", "/mcp", raw, headers, 200), "structuredContent") {
		t.Error("missing result")
	}
	for k, v := range map[string]string{"Mcp-Name": "query", "Mcp-Method": "tools/list", "MCP-Protocol-Version": "2025-11-25"} {
		orig := headers[k]
		headers[k] = v
		if !strings.Contains(run("POST", "/mcp", raw, headers, 400), "-32020") {
			t.Error("header mismatch not detected")
		}
		headers[k] = orig
	}
	headers["Mcp-Name"] = "=?base64?bad?="
	run("POST", "/mcp", raw, headers, 400)
	run("POST", "/mcp", raw, nil, 400)
}

func FuzzRPC(f *testing.F) {
	f.Add(pingJSON)
	f.Add(modernFrame("tools/call", "documentation", modernVersion))
	f.Add(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"investigate","arguments":{"start":"5m","request_id":"a"}}}`)
	s := newTestServer(f, nil)
	f.Fuzz(func(t *testing.T, text string) {
		r, err := parseRequest([]byte(text))
		if err != nil {
			return
		}
		if r.method == "tools/call" {
			if tool := s.tool(str(r.params["name"])); tool != nil {
				args, bad := parseArguments(tool.Schema, r.params["arguments"])
				if bad == nil && tool.Name != "documentation" && tool.Name != "flags" {
					_, _ = s.selectArgs(tool.Name, args)
				}
			}
			return
		}
		_ = s.dispatch(t.Context(), r)
	})
}
