package app

import (
	"bufio"
	"compress/gzip"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestMountedServer(t *testing.T) {
	a := database(t, Config{HTTP: HTTPOptions{PathPrefix: "/prod/logs/", CSP: "default-src 'self'", FrameOptions: "DENY", HSTS: "max-age=31536000"}})
	for _, p := range []string{"/health", "/prod/logs-2/health", "/prod/logs-other/", "/select/vmui/", "/metrics"} {
		request{path: p}.call(t, a, 404)
	}
	r := request{path: "/prod/logs"}.call(t, a, 307)
	if r.Header().Get("Location") != "/prod/logs/" {
		t.Fatal(r.Header())
	}
	r = request{path: "/prod/logs/"}.call(t, a, 307)
	if r.Header().Get("Location") != "/prod/logs/select/vmui/" {
		t.Fatal(r.Header())
	}
	r = request{path: "/prod/logs/select/vmui"}.call(t, a, 307)
	if r.Header().Get("Location") != "/prod/logs/select/vmui/" {
		t.Fatal(r.Header())
	}
	r = request{path: "/prod/logs/select/vmui/", headers: map[string]string{"Accept-Encoding": "br,gzip;q=0.4"}}.call(t, a, 200)
	for k, v := range map[string]string{"Content-Security-Policy": "default-src 'self'", "X-Frame-Options": "DENY", "Strict-Transport-Security": "max-age=31536000", "Content-Encoding": "gzip", "X-Server-Hostname": "", "Content-Length": ""} {
		if r.Header().Get(k) != v {
			t.Errorf("%s: want %s, got %s", k, v, r.Header().Get(k))
		}
	}
	dec, err := gzip.NewReader(r.Body)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(dec)
	if err != nil || !strings.Contains(string(body), "Log explorer") {
		t.Fatal(err)
	}
	dec.Close()
	r = request{path: "/prod/logs/select/vmui/mark.svg", headers: map[string]string{"Accept-Encoding": "gzip", "Range": "bytes=0-5"}}.call(t, a, 206)
	if r.Body.Len() != 6 || r.Header().Get("Content-Encoding") != "" {
		t.Fatalf("range %#v", r.Header())
	}
	request{path: "/prod/logs/insert/jsonline", method: "POST", body: "{\"_msg\":\"mounted\"}"}.call(t, a, 200)
	if !strings.Contains(get(t, a, "/prod/logs"+queryURL+"*"), "mounted") {
		t.Fatal("failed to read mounted data")
	}
	for _, bad := range []string{"foo", "/a//b", "/a/../b", "//", "/x?query", "/f%20s", "/a\\b", "//absolute"} {
		if _, err := (HTTPOptions{PathPrefix: bad}).Prefix(); err == nil {
			t.Errorf("bad prefix %q accepted", bad)
		}
	}
}
func TestHTTPGzipPreference(t *testing.T) {
	for header, accepted := range map[string]bool{"": false, "identity": false, "GZIP": true, "br, *": true, "gzip;q=0, *": false, "*;q=0,gzip": true, "gzip; q=0.0": false, "gzip;q=-1": false, "br, gzip; q=.8": true, "gzip;q=NaN": false, "xgzip": false} {
		if acceptGzip([]string{header}) != accepted {
			t.Error(header)
		}
	}
	a := database(t, Config{HTTP: HTTPOptions{DisableCompression: true}})
	r := request{path: "/metrics", headers: map[string]string{"Accept-Encoding": "gzip"}}.call(t, a, 200)
	if r.Header().Get("Content-Encoding") != "" {
		t.Fatal(r.Header())
	}
}
func TestOnlyAllowCrossOriginQueryAPIs(t *testing.T) {
	a := database(t, Config{HTTP: HTTPOptions{CORSOrigin: "https://logs.example"}})
	h := map[string]string{"Origin": "https://logs.example", "Sec-Fetch-Site": "cross-site"}
	for _, method := range []string{"OPTIONS", "POST", "GET"} {
		code := 200
		if method == "OPTIONS" {
			code = 204
		}
		w := request{path: queryURL + "*", method: method, headers: h}.call(t, a, code)
		if w.Header().Get("Access-Control-Allow-Origin") != h["Origin"] {
			t.Fatalf("CORS: %s, %v", method, w.Header())
		}
	}
	for _, p := range []string{"/insert/jsonline", "/internal/force_flush", "/select/logsql/../../internal/force_flush", "/select/vmalert/"} {
		w := request{path: p, method: "POST", headers: h}.call(t, a, 403)
		if w.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Fatal(p)
		}
	}
	h["Origin"] = "https://other.example"
	request{path: queryURL + "*", method: "POST", headers: h}.call(t, a, 403)
}
func TestProtectedProfiler(t *testing.T) {
	a := database(t, Config{})
	request{path: "/debug/pprof/"}.call(t, a, 404)
	b := database(t, Config{HTTP: HTTPOptions{Profiling: true}, Access: &Access{users: []Identity{{token: "reader", Read: true}, {token: "operator", Admin: true}}}})
	request{path: "/debug/pprof/"}.call(t, b, 401)
	request{path: "/debug/pprof/", auth: "reader"}.call(t, b, 403)
	request{path: "/debug/pprof/", auth: "operator"}.call(t, b, 200)
}
func TestStreamingGzipAndDrain(t *testing.T) {
	a := database(t, Config{})
	server := httptest.NewServer(a)
	defer server.Close()
	client := server.Client()
	client.Timeout = 4 * time.Second
	resp, err := client.Get(server.URL + "/select/logsql/tail?query=*&offset=0s&refresh_interval=20ms")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if !resp.Uncompressed {
		t.Fatal("client did not receive gzip")
	}
	a.BeginDrain()
	for _, p := range []string{"/health", "/ready", "/-/ready", "/ping", "/insert/ready"} {
		request{path: p}.call(t, a, 503)
	}
	request{method: "POST", path: lineURL, body: "{\"_msg\":\"during-drain\"}"}.call(t, a, 200)
	rd := bufio.NewReader(resp.Body)
	line, err := rd.ReadString('\n')
	if err != nil || !strings.Contains(line, "during-drain") {
		t.Fatalf("%s %v", line, err)
	}
	a.StopTails()
	if _, err = rd.ReadByte(); err != io.EOF {
		t.Fatalf("stream end: %v", err)
	}
}

func TestSplunkStartupProbe(t *testing.T) {
	a := database(t, Config{HTTP: HTTPOptions{PathPrefix: "/logs"}, Access: &Access{Username: "tester", Password: "test-only"}})
	for _, base := range []string{"/logs/services/collector", "/logs/insert/splunk/services/collector"} {
		for _, suffix := range []string{"", "/event", "/event/1.0"} {
			p := base + suffix
			resp := request{method: "OPTIONS", path: p, body: "discarded"}.call(t, a, 200)
			if resp.Body.Len() != 0 || resp.Header().Get("Allow") != "POST, OPTIONS" {
				t.Fatal(resp.Header())
			}
			request{method: "POST", path: p, body: "{}"}.call(t, a, 401)
		}
		request{method: "OPTIONS", path: base + "/ack"}.call(t, a, 204)
	}
	if a.cfg.DB.Status().Rows != 0 {
		t.Fatal("probe wrote data")
	}
	b := database(t, Config{DisableInsert: true})
	request{method: "OPTIONS", path: "/services/collector/event/1.0"}.call(t, b, 204)
}
