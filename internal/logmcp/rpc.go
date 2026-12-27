package logmcp

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/buildinfo"
)

const (
	modernVersion = "2026-07-28"
	metaVersion   = "io.modelcontextprotocol/protocolVersion"
	metaClient    = "io.modelcontextprotocol/clientCapabilities"
	metaServer    = "io.modelcontextprotocol/serverInfo"
)

var legacyVersions = []string{"2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"}
var versions = append([]string{modernVersion}, legacyVersions...)

type request struct {
	id          json.RawMessage
	key, method string
	params      map[string]json.RawMessage
	meta        map[string]json.RawMessage
}
type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}
type response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func rpcFailure(id json.RawMessage, code int, msg string) *response {
	return &response{JSONRPC: "2.0", ID: id, Error: &rpcError{Code: code, Message: msg}}
}
func str(v json.RawMessage) string {
	var s string
	_ = json.Unmarshal(v, &s)
	return s
}

// Keep numeric and string request IDs distinct, even beyond JavaScript's
// exact integer range. Notifications omit the id member entirely.
func requestKey(id json.RawMessage) (string, bool) {
	if len(id) == 0 || len(id) > 512 {
		return "", false
	}
	if id[0] == '"' {
		return "s:" + str(id), true
	}
	n, err := strconv.ParseInt(string(id), 10, 64)
	if err != nil {
		return "", false
	}
	return "i:" + strconv.FormatInt(n, 10), true
}

func parseRequest(line []byte) (request, *response) {
	if !utf8.Valid(line) || !json.Valid(line) {
		return request{}, rpcFailure(nil, -32700, "Parse error")
	}
	m, err := decodeObject(line)
	if err != nil || str(m["jsonrpc"]) != "2.0" || str(m["method"]) == "" {
		return request{}, rpcFailure(nil, -32600, "Invalid request")
	}
	r := request{id: m["id"], method: str(m["method"])}
	if r.id != nil {
		var ok bool
		if r.key, ok = requestKey(r.id); !ok {
			return request{}, rpcFailure(nil, -32600, "Invalid request id")
		}
	}
	if raw, ok := m["params"]; ok {
		r.params, err = decodeObject(raw)
		if err != nil {
			return request{}, rpcFailure(r.id, -32602, "Expected object params")
		}
	}
	if raw, ok := r.params["_meta"]; ok {
		r.meta, err = decodeObject(raw)
		if err != nil {
			return request{}, rpcFailure(r.id, -32602, "Expected object metadata")
		}
	}
	return r, nil
}

func (r request) modern() bool {
	return r.method == "server/discover" || r.meta[metaVersion] != nil || r.meta[metaClient] != nil
}

func unsupported(id json.RawMessage, requested string) *response {
	res := rpcFailure(id, -32022, "Unsupported protocol version")
	res.Error.Data = object{"supported": versions, "requested": requested}
	return res
}

func (s *Server) dispatch(ctx context.Context, r request) *response {
	s.requests.Add(1)
	if r.id == nil {
		return nil
	}
	if r.modern() {
		v := str(r.meta[metaVersion])
		if v == "" || len(r.meta[metaClient]) == 0 || r.meta[metaClient][0] != '{' {
			return rpcFailure(r.id, -32602, "Missing protocol version or client capabilities")
		}
		if v != modernVersion {
			return unsupported(r.id, v)
		}
	}
	serverInfo := object{"name": "ovmcp", "version": buildinfo.Version}
	capabilities := object{"tools": object{"listChanged": false}, "prompts": object{"listChanged": false}}
	var result object
	switch r.method {
	case "initialize":
		v := str(r.params["protocolVersion"])
		if v == "" {
			return rpcFailure(r.id, -32602, "Missing protocolVersion")
		}
		if !slices.Contains(legacyVersions, v) {
			v = legacyVersions[0]
		}
		result = object{"protocolVersion": v, "serverInfo": serverInfo, "capabilities": capabilities, "instructions": instructions}
	case "server/discover":
		result = object{"supportedVersions": versions, "capabilities": capabilities, "instructions": instructions}
	case "ping":
		result = object{}
	case "tools/list", "prompts/list":
		if cursor := r.params["cursor"]; cursor != nil && !bytes.Equal(cursor, []byte(`""`)) {
			return rpcFailure(r.id, -32602, "Invalid cursor")
		}
		if r.method == "tools/list" {
			result = object{"tools": s.tools}
		} else {
			result = object{"prompts": s.prompts()}
		}
	case "tools/call":
		t := s.tool(str(r.params["name"]))
		if t == nil {
			return rpcFailure(r.id, -32602, "Unknown or disabled tool")
		}
		v := s.runTool(ctx, t, r.params["arguments"])
		result = object{"content": v.Content, "isError": v.IsError}
		if v.Structured != nil {
			result["structuredContent"] = v.Structured
		}
		if v.IsError {
			s.failures.Add(1)
		}
	case "prompts/get":
		var args map[string]string
		if err := json.Unmarshal(r.params["arguments"], &args); err != nil {
			return rpcFailure(r.id, -32602, "Expected string prompt arguments")
		}
		var err error
		result, err = s.prompt(str(r.params["name"]), args)
		if err != nil {
			return rpcFailure(r.id, -32602, err.Error())
		}
	default:
		return rpcFailure(r.id, -32601, "Method not found")
	}
	if r.modern() {
		result["_meta"] = object{metaServer: serverInfo}
		result["resultType"] = "complete"
	}
	return &response{JSONRPC: "2.0", ID: r.id, Result: result}
}
