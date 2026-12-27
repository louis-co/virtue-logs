package main

import (
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestVictoriaWriteRole(t *testing.T) {
	const destination = "-insert.victoriaLogs=http://127.0.0.1:9428"
	for _, args := range [][]string{
		{}, {"-select.disablePublic"}, {"-select.disablePublic", "-internalselect.disable"},
		{"-select.disable", "-storageNode=127.0.0.1:9428"},
		{"-select.disable", "-readBridge.openVLogs=http://127.0.0.1:9428"},
		{"-select.disable", "-readBridge.victoriaLogs=http://127.0.0.1:9428"},
		{"-select.disable", "-delete.enable"}, {"-select.disable", "-internaldelete.enable"},
		{"-select.disable", "-demo"}, {"-select.disable", "-rule=example.yaml"},
		{"-select.disable", "-vmalert.proxyURL=http://127.0.0.1:9428"},
		{"-select.disable", "-insert.disable"}, {"-select.disable", "-insert.disablePublic", "-internalinsert.disable"},
		{"-select.disable", "-splunk.enableACK"},
	} {
		if _, err := parseOptions(append(args, destination)...); err == nil {
			t.Errorf("accepted %v", args)
		}
	}
	o, err := parseOptions(destination, "-select.disable", "-internalinsert.disable")
	if err != nil {
		t.Fatal(err)
	}
	c, err := o.nodes.open()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if a, err := app.New(app.Config{Cluster: c}); err == nil {
		a.Close()
		t.Fatal("embedded frontend accepted mixed role")
	}
	o.config.Cluster = c
	o.access.Username, o.access.Password = "", ""
	a, err := app.New(o.config)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	for _, path := range []string{"/select/logsql/query?query=*", "/select/logsql/tail?query=*", "/select/tenant_ids", "/delete/run_task",
		"/internal/rpc/select/scan", "/internal/rpc/select/tail", "/internal/rpc/select/tenant_ids", "/internal/rpc/delete/run_task",
		"/internal/rpc/insert?version=v1", "/internal/rpc/force_flush?version=v1"} {
		w := httptest.NewRecorder()
		a.ServeHTTP(w, httptest.NewRequest("POST", path, nil))
		if w.Code != 404 && w.Code != 405 {
			t.Errorf("%s returned %d", path, w.Code)
		}
	}
}

// Expose only the two private methods to the frontend. Query the released
// database through a separate loopback client to check actual storage.
func TestVictoriaWriteReference(t *testing.T) {
	vl, client := testoracle.Start(t)
	target, err := url.Parse(vl)
	if err != nil {
		t.Fatal(err)
	}
	id := logdata.Tenant{Account: 4294967295, Project: 123}
	other := logdata.Tenant{Account: id.Account, Project: 124}
	ts := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456789).UnixNano()
	stamp := func(offset int64) string { return logdata.FormatTime(ts + offset) }
	for i, plain := range []bool{false, true} {
		t.Run(fmt.Sprintf("plain=%t", plain), func(t *testing.T) {
			token := rand.Text()
			t.Setenv("OV_TEST_VICTORIA_WRITE", token)
			var inserts, flushes atomic.Int32
			proxy := httputil.NewSingleHostReverseProxy(target)
			proxy.Transport = client.Transport
			edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.RawQuery != "version=v1" || r.Header.Get("Authorization") != "Bearer "+token ||
					r.Header.Get("Content-Type") != "application/octet-stream" || r.Header.Get("AccountID") != "" ||
					r.Header.Get("ProjectID") != "" || r.Header.Get("X-Open-VLogs-RPC") != "" {
					t.Error("unexpected storage request metadata")
					http.Error(w, "refused", 403)
					return
				}
				switch r.URL.Path {
				case "/internal/rpc/insert":
					inserts.Add(1)
					if r.ContentLength <= 0 || r.Header.Get("Content-Encoding") != map[bool]string{false: "zstd"}[plain] {
						t.Error("wrong insert encoding")
					}
				case "/internal/rpc/force_flush":
					flushes.Add(1)
					if r.ContentLength != 0 || r.Header.Get("Content-Encoding") != "" {
						t.Error("expected empty flush")
					}
				default:
					t.Error("unexpected public route", r.URL.Path)
					http.NotFound(w, r)
					return
				}
				r.Header.Del("Authorization")
				proxy.ServeHTTP(w, r)
			}))
			t.Cleanup(edge.Close)
			args := []string{"-insert.victoriaLogs=" + edge.URL, "-select.disable", "-storageNode.bearerTokenEnv=OV_TEST_VICTORIA_WRITE",
				fmt.Sprintf("-insert.disableCompression=%t", plain)}
			base := startTestBridge(t, client, args...)
			post := func(base, path string, tenant logdata.Tenant, data string, want int) {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, strings.NewReader(data))
				if err != nil {
					t.Fatal(err)
				}
				tenant.SetHeaders(req.Header)
				req.Header.Set("Content-Type", "application/stream+json")
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				b, _ := io.ReadAll(io.LimitReader(res.Body, 256))
				if res.StatusCode != want {
					t.Fatalf("%s returned %d, want %d: %s", path, res.StatusCode, want, b)
				}
			}
			const path = "/insert/jsonline?_stream_fields=service,zone"
			offset := int64(i * 10)
			row := func(n int64) string {
				return fmt.Sprintf(`{"_msg":"ship ✓","_time":%q,"zone":"z","service":"日本語","nested":{"id":123}}`+"\n", stamp(n))
			}
			post(base, path, id, row(offset)+row(offset)+row(offset+1), 200)
			// A private-only Open VLogs relay can still take ordinary Open
			// VLogs RPC inserts. Its public insert API must remain closed.
			relay := startTestBridge(t, client, append(args, "-insert.disablePublic")...)
			post(relay, path, id, row(offset), 404)
			upstream, err := cluster.New(cluster.Config{Nodes: []string{relay}})
			if err != nil {
				t.Fatal(err)
			}
			defer upstream.Close()
			r := logdata.Row{Time: ts + offset, Fields: map[string]string{
				"_time": stamp(offset), "_msg": "relay", "_stream": "{}", "_stream_id": logdata.StreamID(other, "{}"),
			}}
			if err := upstream.Write(t.Context(), other, []logdata.Row{r}); err != nil {
				t.Fatal(err)
			}
			if err := upstream.Flush(t.Context()); err != nil {
				t.Fatal(err)
			}
			post(base, "/internal/force_flush", logdata.Tenant{}, "", 200)
			if inserts.Load() != 2 || flushes.Load() != 2 {
				t.Fatal(inserts.Load(), flushes.Load())
			}
			for tenant, expected := range map[logdata.Tenant][]string{id: {stamp(offset), stamp(offset), stamp(offset + 1)}, other: {stamp(offset)}, {}: nil} {
				q := url.Values{"query": {"* | sort by (_time)"}, "start": {stamp(offset)}, "end": {stamp(offset + 2)}}
				req, err := http.NewRequestWithContext(t.Context(), "GET", vl+"/select/logsql/query?"+q.Encode(), nil)
				if err != nil {
					t.Fatal(err)
				}
				tenant.SetHeaders(req.Header)
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				if res.StatusCode != 200 || res.Header.Get("VL-Partial-Response") != "false" {
					t.Fatal(res.Status)
				}
				d := json.NewDecoder(res.Body)
				for _, want := range expected {
					var got map[string]string
					if err := d.Decode(&got); err != nil || got["_time"] != want ||
						!strings.HasPrefix(got["_stream_id"], fmt.Sprintf("%08x%08x", tenant.Account, tenant.Project)) {
						t.Fatal(tenant, want, got, err)
					}
					if tenant == id {
						if got["_msg"] != "ship ✓" || got["_stream"] != `{service="日本語",zone="z"}` ||
							got["nested.id"] != "123" || got["service"] != "日本語" || got["zone"] != "z" {
							t.Fatal(got)
						}
					} else if got["_msg"] != "relay" || got["_stream"] != "{}" {
						t.Fatal(got)
					}
				}
				if err := d.Decode(new(any)); err != io.EOF {
					t.Fatal("unexpected extra row or malformed response", tenant, err)
				}
			}
		})
	}
}

// The public native route remains available on this storage process. A
// refused private write must fail at the frontend without falling back.
func TestVictoriaWriteReferenceNoFallback(t *testing.T) {
	vl, client := testoracle.StartWithFlags(t, "-internalinsert.disable")
	base := startTestBridge(t, client, "-select.disable", "-insert.victoriaLogs="+vl)
	res, err := client.Post(base+"/insert/jsonline", "application/stream+json", strings.NewReader(`{"_msg":"private-only"}`))
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusServiceUnavailable || res.Header.Get("X-Open-VLogs-Ingested") != "0" {
		t.Fatal(res.Status, res.Header.Get("X-Open-VLogs-Ingested"))
	}
	res, err = client.Post(base+"/internal/force_flush", "application/octet-stream", nil)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 200 {
		t.Fatal(res.Status)
	}
	res, err = client.Get(vl + "/select/logsql/query?query=*")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if b, err := io.ReadAll(res.Body); err != nil || len(b) != 0 || res.StatusCode != 200 {
		t.Fatal("unexpected rows or query failure", res.Status, string(b), err)
	}
}
