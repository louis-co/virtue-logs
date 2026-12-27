package migrate

import (
	"context"
	"crypto/rand"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

type environment map[string]string

func (e environment) get(s string) string { return e[s] }

func TestMalformedRecords(t *testing.T) {
	w := interval{1, 100}
	raw := `{"_time":"1970-01-01T00:00:00.000000001Z","_msg":"a","_stream":"{}"}`
	if _, err := readRecord([]byte(raw), w, logdata.Tenant{}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		string([]byte{0xff}), "true", "{}", "[]", raw + "{}", raw[:len(raw)-2], strings.Replace(raw, "_time", "timestamp", 1),
		strings.Replace(raw, "_msg", "message", 1), strings.Replace(raw, "_stream", "stream", 1),
		strings.Replace(raw, "000000001", "000000101", 1), strings.Replace(raw, "000000001", "0000000011", 1),
		strings.Replace(raw, "000000001", "000000000", 1), strings.Replace(raw, "1970", "3000", 1),
		strings.Replace(raw, "{}", `{bad}`, 1),
		strings.Replace(raw, "{}", `{app=\"\"}`, 1),
		strings.Replace(raw, `"a"`, `"a","_msg":"b"`, 1),
		strings.Replace(raw, `"a"`, `"a","app":"a","app":"b"`, 1),
		strings.Replace(raw, `"a"`, `"a","x":"b","x":"c","x":"d"`, 1),
		strings.Replace(raw, `"a"`, `"a","":"invalid"`, 1), strings.Replace(raw, `"a"`, "null", 1), strings.Replace(raw, `"a"`, "123", 1),
	} {
		if _, err := readRecord([]byte(bad), w, logdata.Tenant{}); err == nil {
			t.Errorf("unexpectedly accepted %q", bad)
		}
	}
}

func TestCredentialsAndTLS(t *testing.T) {
	c := testConfig(t)
	user, password, reader, writer := rand.Text(), rand.Text(), rand.Text(), rand.Text()
	var native, lookup bool
	backend := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c.DestinationTenant.SetHeaders(w.Header())
		if r.URL.Path == "/insert/native" {
			native = true
			if r.Header.Get("Authorization") != "Bearer "+writer {
				t.Error("incorrect writer credential")
			}
			if r.Header.Get(ingest.NativeExactHeader) != c.DestinationTenant.String() {
				t.Error("preflight did not require durable exact writes")
			}
			w.Header().Set(ingest.NativeExactHeader, c.DestinationTenant.String())
			w.Header().Set(ingest.NativeExactDurabilityHeader, "sync")
			w.Header().Set("X-Open-VLogs-Ingested", "0")
			w.Header().Set("X-Open-VLogs-Skipped", "0")
			w.Header().Set(ingest.NativePreserveHeader, "1")
			return
		}
		lookup = true
		if r.Header.Get("Authorization") != "Bearer "+reader {
			t.Error("incorrect read credential")
		}
		if err := r.ParseForm(); err != nil || r.Form.Get("allow_partial_response") != "0" || r.Form.Get("start") != logdata.FormatTime(c.Start.UnixNano()) {
			t.Error("invalid selection")
		}
		w.Header().Set("Content-Type", "application/stream+json")
		if r.Form.Get("query") != "*" {
			fmt.Fprintln(w, `{"ovmigrate_count":"0"}`)
		}
	}))
	defer backend.Close()
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: backend.Certificate().Raw})
	capath := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(capath, cert, 0600); err != nil {
		t.Fatal(err)
	}
	env := environment{destinationEnv + "CA_FILE": capath, destinationEnv + "BEARER_TOKEN": reader, destinationEnv + "WRITE_BEARER_TOKEN": writer}
	e, err := connect(backend.URL, c.DestinationTenant, c.Timeout, destinationEnv, env.get)
	if err != nil {
		t.Fatal(err)
	}
	defer e.http.CloseIdleConnections()
	if err := e.send(t.Context(), nil, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := e.read(t.Context(), interval{c.Start.UnixNano(), c.End.UnixNano()}, c.DestinationTenant, nil); err != nil {
		t.Fatal(err)
	}
	if !lookup || !native {
		t.Error("did not exercise authentication")
	}
	basic := environment{sourceEnv + "USERNAME": user, sourceEnv + "PASSWORD": password}
	auth, err := credential(sourceEnv, basic.get)
	if err != nil || !strings.HasPrefix(auth, "Basic ") {
		t.Error("basic auth not generated")
	}
	for _, env := range []environment{
		{sourceEnv + "USERNAME": user}, {sourceEnv + "PASSWORD": password},
		{sourceEnv + "USERNAME": user, sourceEnv + "BEARER_TOKEN": reader},
		{sourceEnv + "BEARER_TOKEN": reader + "\n"},
		{sourceEnv + "CA_FILE": "missing"},
	} {
		if _, err := connect("https://example.test", c.SourceTenant, c.Timeout, sourceEnv, env.get); err == nil || strings.Contains(err.Error(), reader) {
			t.Error("expected safe configuration failure")
		}
	}
	for _, u := range []string{"file:///data", "http://other.test", "https://reader@host", "https://host/?authKey=x"} {
		if _, err := connect(u, c.SourceTenant, c.Timeout, sourceEnv, basic.get); err == nil {
			t.Error("unsafe endpoint")
		}
	}
}

func TestIncompleteResponse(t *testing.T) {
	secret := rand.Text()
	c := testConfig(t)
	for _, variant := range []string{"forbidden", "redirect", "tenant", "partial", "trailer", "unknown", "wrong-type", "count", "malformed", "timeout", "no-ack", "label-extension", "skips", "ambiguous-sync", "late-buffered", "late-count"} {
		t.Run(variant, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/stream+json")
				c.SourceTenant.SetHeaders(w.Header())
				if r.URL.Path == "/insert/native" {
					w.Header().Set(ingest.NativeExactHeader, c.SourceTenant.String())
					w.Header().Set(ingest.NativeExactDurabilityHeader, "sync")
				}
				switch variant {
				case "forbidden":
					http.Error(w, secret, 403)
				case "redirect":
					w.Header().Set("Location", "http://127.0.0.1:1/")
					http.Error(w, secret, 307)
				case "tenant":
					w.Header().Set("AccountID", "1")
				case "partial":
					w.Header().Set("VL-Partial-Response", "true")
				case "unknown":
					w.Header().Set("VL-Partial-Response", "unknown")
				case "trailer":
					w.Header().Add("Trailer", "X-Open-VLogs-Error")
					w.WriteHeader(200)
					w.Header().Set("X-Open-VLogs-Error", secret)
				case "wrong-type":
					w.Header().Set("Content-Type", "text/html")
				case "count": // stream and count both empty
				case "malformed":
					fmt.Fprintln(w, secret)
				case "timeout":
					<-r.Context().Done()
				case "no-ack":
					w.Header().Set(ingest.NativePreserveHeader, "1")
				case "label-extension":
					w.Header().Set("X-Open-VLogs-Ingested", "0")
					w.Header().Set("X-Open-VLogs-Skipped", "0")
				case "skips":
					w.Header().Set(ingest.NativePreserveHeader, "1")
					w.Header().Set("X-Open-VLogs-Ingested", "0")
					w.Header().Set("X-Open-VLogs-Skipped", "1")
				case "ambiguous-sync", "late-buffered", "late-count":
					w.Header().Set(ingest.NativePreserveHeader, "1")
					w.Header().Set("X-Open-VLogs-Ingested", "0")
					w.Header().Set("X-Open-VLogs-Skipped", "0")
					if variant == "ambiguous-sync" {
						w.Header().Add(ingest.NativeExactDurabilityHeader, "sync")
						return
					}
					key, value := "X-Open-VLogs-Durability", "buffered"
					if variant == "late-count" {
						key, value = "X-Open-VLogs-Ingested", "8"
					}
					w.Header().Add("Trailer", key)
					w.WriteHeader(200)
					w.Header().Set(key, value)
				}
			}))
			defer backend.Close()
			e, err := connect(backend.URL, c.SourceTenant, 100*time.Millisecond, sourceEnv, environment{}.get)
			if err != nil {
				t.Fatal(err)
			}
			defer e.http.CloseIdleConnections()
			switch variant {
			case "no-ack", "label-extension", "skips", "ambiguous-sync", "late-buffered", "late-count":
				err = e.send(t.Context(), nil, 0)
			default:
				_, err = e.read(t.Context(), interval{1, 2}, c.DestinationTenant, func(record) error { return nil })
			}
			if err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), backend.URL) {
				t.Error("expected sanitized error")
			}
			if variant == "timeout" && !errors.Is(err, context.DeadlineExceeded) {
				t.Error("expected timeout")
			}
		})
	}
}

func FuzzRecord(f *testing.F) {
	f.Add(`{"_time":"2026-12-25T12:13:14.000000001Z","_msg":"test","_stream":"{app=\"x\"}","app":"x","app":"visible"}`)
	f.Add(`{"_msg":null}`)
	f.Fuzz(func(t *testing.T, line string) {
		a, err := readRecord([]byte(line), interval{1, 1<<63 - 1}, logdata.Tenant{})
		if err != nil {
			return
		}
		b, err := readRecord([]byte(line), interval{1, 1<<63 - 1}, logdata.Tenant{Account: 1})
		if err != nil || a.key != b.key {
			t.Fatal("nondeterministic row identity")
		}
	})
}
