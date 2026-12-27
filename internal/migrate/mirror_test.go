package migrate

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/mirror"
)

func TestMirrorStateSchema(t *testing.T) {
	raw := `{"version":"v","targets":["a","b"],"id":"id","pending_packets":0,"buffered_rows":2,"healthy":true,"released":false}`
	if s, ok := decodeState([]byte(raw)); !ok || s.ID != "id" || s.Buffered != 2 || s.Pending != 0 {
		t.Fatal(s, ok)
	}
	for _, s := range []string{raw + "{}", "[]", strings.Replace(raw, `"pending_packets":0,`, "", 1), strings.Replace(raw, `"pending_packets":0`, `"pending_packets":null`, 1), strings.Replace(raw, `"healthy":true`, `"healthy":false,"healthy":true`, 1), strings.Replace(raw, `"a","b"`, `"a","b","c"`, 1), strings.Replace(raw, `"released":false`, `"released":0`, 1)} {
		if _, ok := decodeState([]byte(s)); ok {
			t.Fatalf("incomplete or ambiguous state accepted %s", s)
		}
	}
}

func TestMirrorProtocol(t *testing.T) {
	for _, variant := range []string{"success", "empty", "cancel", "timeout", "flush-html", "flush-json", "flush-error", "flush-204", "flush-trailer", "target-scope", "target-partial", "unhealthy", "changed-pair", "stale-id", "undrained", "rejected", "regression", "wrong-release", "expired", "status-failure", "report-failed"} {
		t.Run(variant, func(t *testing.T) {
			cfg := testConfig(t)
			cfg.DestinationTenant = cfg.SourceTenant
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var flushes, queries, ends atomic.Int32
			env := environment{
				"OVMIGRATE_RELAY_BEARER_TOKEN":  rand.Text(),
				sourceEnv + "BEARER_TOKEN":      rand.Text(),
				destinationEnv + "BEARER_TOKEN": rand.Text(),
			}
			server := func(target bool) string {
				return database(t, func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path == "/insert/jsonline" {
							next.ServeHTTP(w, r)
							return
						}
						prefix := sourceEnv
						if target {
							prefix = destinationEnv
						}
						if r.Header.Get("Authorization") != "Bearer "+env[prefix+"BEARER_TOKEN"] || r.Header.Get("Cache-Control") != "no-cache, no-store" {
							t.Error("credentials or cache controls")
						}
						if r.Method != "POST" {
							t.Error("unexpected method")
						}
						switch r.URL.Path {
						case "/internal/force_flush":
							flushes.Add(1)
							if len(r.Header.Values("AccountID")) > 0 {
								t.Error("tenant override on administrative request")
							}
							if !target {
								switch variant {
								case "flush-html":
									_, _ = io.WriteString(w, "<html>gateway</html>")
									return
								case "flush-json":
									_, _ = io.WriteString(w, `{"error":"denied"}`)
									return
								case "flush-error":
									w.WriteHeader(403)
									return
								case "flush-204":
									w.WriteHeader(204)
									return
								case "flush-trailer":
									w.Header().Set("Trailer", "X-Open-VLogs-Error")
									w.WriteHeader(200)
									w.Header().Set("X-Open-VLogs-Error", "partial")
									return
								}
							}
						case "/select/logsql/query":
							queries.Add(1)
							if flushes.Load() != 2 {
								t.Error("scanned before both visibility checks")
							}
							if variant == "cancel" || variant == "timeout" {
								_, _ = io.Copy(io.Discard, r.Body)
								if variant == "cancel" {
									cancel()
								}
								select {
								case <-r.Context().Done():
								case <-time.After(3 * time.Second):
									t.Error("stalled read was not canceled")
								}
								return
							}
							if target && (variant == "target-scope" || variant == "target-partial") {
								cfg.SourceTenant.SetHeaders(w.Header())
								w.Header().Set("Content-Type", "application/stream+json")
								if variant == "target-partial" {
									w.Header().Set("VL-Partial-Response", "true")
								}
								return
							}
						default:
							t.Error("unexpected endpoint", r.URL.Path)
						}
						next.ServeHTTP(w, r)
					})
				}).URL
			}
			cfg.SourceURL = server(false)
			cfg.DestinationURL = server(true)
			if variant != "empty" {
				events(t, cfg, false, 0, 0, 1)
				events(t, cfg, true, 0, 0, 1)
			}
			pair, err := mirror.Targets(cfg.SourceURL, cfg.DestinationURL)
			if err != nil {
				t.Fatal(err)
			}
			id := rand.Text()
			relay := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req mirror.Request
				if r.Method != "POST" || r.URL.Path != "/gateway"+mirror.Path || r.Header.Get("Authorization") != "Bearer "+env["OVMIGRATE_RELAY_BEARER_TOKEN"] || r.Header.Get("AccountID") != "" || json.NewDecoder(r.Body).Decode(&req) != nil || req.Targets != pair || req.Version != mirror.Version {
					t.Error("invalid control request")
					w.WriteHeader(400)
					return
				}
				s := mirror.State{Version: mirror.Version, ID: id, Targets: pair, Healthy: true, Buffered: 2}
				switch req.Action {
				case "begin":
					if req.HoldMillis < 1000 || req.ID != "" {
						t.Error("invalid initial hold")
					}
					s.Pending = 1
					if variant == "unhealthy" {
						s.Healthy = false
					}
				case "status":
					if req.ID != id || req.HoldMillis != 0 {
						t.Error("invalid status")
					}
					if variant == "status-failure" {
						w.WriteHeader(409)
						return
					}
					if variant == "changed-pair" {
						s.Targets[0] = "invalid"
					}
				case "release":
					ends.Add(1)
					if req.ID != id || req.HoldMillis != 0 {
						t.Error("invalid release")
					}
					s.Released = true
					switch variant {
					case "stale-id":
						s.ID = rand.Text()
					case "undrained":
						s.Pending = 1
					case "rejected":
						s.Healthy = false
					case "regression":
						s.Buffered = 1
					case "wrong-release":
						s.Released = false
					case "expired":
						w.WriteHeader(409)
						return
					}
				default:
					t.Error("unknown action")
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(s)
			}))
			defer relay.Close()
			m := MirrorCheck{RelayURL: relay.URL + "/gateway", Hold: 10 * time.Second}
			if variant == "timeout" {
				m.Hold = time.Second
			}
			sum, err := m.Run(ctx, cfg, env.get, func(Report) error {
				if variant == "report-failed" {
					return errors.New("output unavailable")
				}
				return nil
			})
			if ends.Load() != 1 {
				t.Fatalf("expected single release, got %d: %v", ends.Load(), err)
			}
			if variant == "success" {
				if err != nil || sum.Mirror == nil || !sum.Mirror.Released || sum.Mirror.Buffered != 2 || sum.Mirror.Draining != 1 || sum.Source != 3 || sum.Destination != 3 || !sum.Equal() || sum.Acknowledged != 0 {
					t.Fatal("incorrect mirror result", sum, err)
				}
			} else if err == nil {
				t.Fatal("incorrectly signed off", sum)
			}
			if strings.HasPrefix(variant, "flush-") && (queries.Load() != 0 || flushes.Load() != 1) {
				t.Fatal("continued after failed flush")
			}
			if variant == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if variant == "timeout" && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			if variant == "empty" && !strings.Contains(err.Error(), "both sides were empty") {
				t.Fatal(err)
			}
		})
	}
}

func TestMirrorOptions(t *testing.T) {
	for _, name := range []string{"write", "resume", "scope", "reconcile", "tenant", "short", "long", "precision", "auth", "shared-key", "pair", "self", "prefix"} {
		t.Run(name, func(t *testing.T) {
			c := testConfig(t)
			c.SourceURL, c.DestinationURL = "http://localhost", "http://localhost:1"
			c.SourceTenant = c.DestinationTenant
			m := MirrorCheck{RelayURL: "http://127.0.0.1:2", Hold: time.Minute}
			env := environment{"OVMIGRATE_RELAY_BEARER_TOKEN": rand.Text()}
			switch name {
			case "write":
				c.Write = true
			case "resume":
				c.Resume = true
			case "scope":
				c.RequireSourceScope = true
			case "reconcile":
				c.Reconcile = true
			case "tenant":
				c.DestinationTenant.Account++
			case "short":
				m.Hold = time.Second - time.Millisecond
			case "long":
				m.Hold = mirror.MaxHold + time.Millisecond
			case "precision":
				m.Hold = time.Second + time.Nanosecond
			case "auth":
				delete(env, "OVMIGRATE_RELAY_BEARER_TOKEN")
			case "shared-key":
				env[sourceEnv+"BEARER_TOKEN"] = env["OVMIGRATE_RELAY_BEARER_TOKEN"]
			case "pair":
				c.SourceURL = "http://LOCALHOST:01"
			case "self":
				m.RelayURL = "http://LOCALHOST:80"
			case "prefix":
				m.RelayURL += "/proxy/../x"
			}
			sum, err := m.Run(t.Context(), c, env.get, nil)
			if err == nil || sum.Mirror != nil || strings.Contains(err.Error(), "transport or TLS failure") {
				t.Fatal("unsafe configuration reached the network", err)
			}
		})
	}
}
