package migrate

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
)

// Inject failures only into local test HTTP handlers. All normal requests
// still pass through the application, including tenant and writer checks.
func TestRecoveryGuards(t *testing.T) {
	testCopyGuards(t, true)
}

func TestStrictCopyGuards(t *testing.T) {
	testCopyGuards(t, false)
}

func testCopyGuards(t *testing.T, recovery bool) {
	cases := []struct {
		fault, diagnostic string
		wrote             int32
	}{
		{"source-hidden", "full visibility", 0},
		{"source-stripped", "full visibility", 0},
		{"target-filtered", "full visibility", 0},
		{"target-unmarked", "full visibility", 0},
		{"wrong-effective-tenant", "full visibility", 0},
		{"source-changed-scope", "changed scope", 0},
		{"count-partial", "incomplete", 0},
		{"count-duplicate", "event count", 0},
		{"count-mismatch-after-stage", "event count", 0},
		{"stage-missing-id", "missing stream identifier", 0},
		{"stage-trailer", "server error", 0},
		{"stage-changed-row", "source changed", 0},
		{"target-changed-before-write", "destination changed", 0},
		{"missing-exact-echo", "confirm exact writes", 0},
		{"legacy-exact", "synced", 0},
		{"buffered-preflight", "durability", 0},
		{"missing-complete", "complete response", 0},
		{"buffered-read", "durability", 0},
		{"changed-durability", "synced", 1},
		{"staging-limit", "staging limit", 0},
		{"wrong-write-tenant", "HTTP 412", 0},
		{"readback-partial", "incomplete", 2},
		{"readback-stale", "still missing", 2},
		{"readback-excess-substitution", "destination-only occurrences changed", 2},
		{"readback-changed-source", "source changed", 2},
	}
	for _, test := range cases {
		t.Run(test.fault, func(t *testing.T) {
			c := testConfig(t)
			c.Write, c.Reconcile = true, recovery
			c.End = c.Start.Add(c.Window)
			if test.fault == "staging-limit" {
				c.StageLimit = 1
			}
			var writes atomic.Int32
			guard := func(source bool) func(http.Handler) http.Handler {
				var reads, counts atomic.Int32
				return func(next http.Handler) http.Handler {
					return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if r.URL.Path != "/insert/jsonline" && r.Header.Get("Cache-Control") != "no-cache, no-store" {
							t.Error("request allows caching")
						}
						switch r.URL.Path {
						case "/insert/native":
							if source {
								t.Error("insert reached source")
							}
							if r.ContentLength > 0 {
								writes.Add(1)
							}
							if test.fault == "wrong-write-tenant" {
								r.Header.Set("ProjectID", "123")
							}
							if test.fault == "missing-exact-echo" {
								r.Header.Del(ingest.NativeExactHeader)
							}
							if test.fault == "legacy-exact" || test.fault == "buffered-preflight" || test.fault == "changed-durability" && r.ContentLength > 0 {
								rec := httptest.NewRecorder()
								next.ServeHTTP(rec, r)
								for k, v := range rec.Header() {
									w.Header()[k] = v
								}
								if test.fault == "buffered-preflight" {
									w.Header().Set("X-Open-VLogs-Durability", "buffered")
								} else {
									w.Header().Del("X-Open-VLogs-Exact-Durability")
								}
								w.WriteHeader(rec.Code)
								_, _ = w.Write(rec.Body.Bytes())
								return
							}
							next.ServeHTTP(w, r)
							return
						case "/insert/jsonline": // fixture
							next.ServeHTTP(w, r)
							return
						case "/select/logsql/query":
						default:
							t.Errorf("unexpected endpoint %q", r.URL.Path)
							http.Error(w, "unsupported", 400)
							return
						}
						if test.fault == "source-hidden" && source {
							r.URL.RawQuery = "hidden_fields_filters=zone"
						}
						if test.fault == "target-filtered" && !source {
							r.URL.RawQuery = "extra_filters=app%3A%3Dcart"
						}
						if err := r.ParseForm(); err != nil {
							t.Error(err)
						}
						full := r.Form.Get("query") == "*"
						var n int32
						if full {
							n = reads.Add(1)
						} else {
							n = counts.Add(1)
						}
						// Rewrite decoded fixture rows, independent of negotiated gzip.
						r.Header.Set("Accept-Encoding", "identity")
						sink := httptest.NewRecorder()
						next.ServeHTTP(sink, r)
						for k, v := range sink.Header() {
							w.Header()[k] = v
						}
						h := w.Header()
						h.Del("Content-Length")
						body := sink.Body.Bytes()
						replace := func(from, to string) {
							if !bytes.Contains(body, []byte(from)) {
								t.Errorf("test fixture has no %q", from)
							}
							body = bytes.ReplaceAll(body, []byte(from), []byte(to))
						}
						switch {
						case !source && test.fault == "missing-complete":
							h.Del("VL-Partial-Response")
						case !source && test.fault == "buffered-read":
							h.Set("X-Open-VLogs-Durability", "buffered")
						case !source && test.fault == "target-unmarked" || source && (test.fault == "source-stripped" || test.fault == "source-changed-scope" && n == 2):
							h.Del("X-Open-VLogs-Query-Scope")
							h.Del("X-Open-VLogs-Tenant")
						case !source && test.fault == "wrong-effective-tenant":
							h.Set("X-Open-VLogs-Tenant", "8:11")
						case source && test.fault == "count-partial" && !full:
							h.Set("VL-Partial-Response", "unknown")
						case source && test.fault == "count-duplicate" && !full:
							body = []byte(`{"ovmigrate_count":"2","ovmigrate_count":"4"}`)
						case source && test.fault == "count-mismatch-after-stage" && !full && n == 2:
							body = []byte(`{"ovmigrate_count":"3"}`)
						case source && test.fault == "stage-missing-id" && full && n == 2:
							replace(`"_stream_id"`, `"other_field"`)
						case source && test.fault == "stage-trailer" && full && n == 2:
							h.Add("Trailer", "X-Open-VLogs-Error")
							w.WriteHeader(200)
							_, _ = w.Write(body)
							h.Set("X-Open-VLogs-Error", "private synthetic message")
							return
						case source && test.fault == "stage-changed-row" && full && n == 2:
							replace("request 2", "replaced")
						case !source && test.fault == "target-changed-before-write" && full && n == 2:
							replace("request 0", "different")
						case !source && test.fault == "readback-partial" && n == 3:
							h.Set("VL-Partial-Response", "true")
						case !source && test.fault == "readback-excess-substitution" && full && n == 3:
							if recovery {
								replace("request 3", "another extra")
							} else {
								replace("request 0", "another extra")
							}
						case source && test.fault == "readback-changed-source" && full && n == 3:
							replace("request 2", "different")
						case !source && test.fault == "readback-stale" && n == 3:
							if full {
								var b []byte
								for _, line := range bytes.Split(body, []byte{'\n'}) {
									if len(line) > 0 && !bytes.Contains(line, []byte("request 2")) {
										b = append(b, line...)
										b = append(b, '\n')
									}
								}
								body = b
							} else {
								body = []byte(`{"ovmigrate_count":"5"}`)
								if !recovery {
									body = []byte(`{"ovmigrate_count":"3"}`)
								}
							}
						}
						w.WriteHeader(sink.Code)
						_, _ = w.Write(body)
					})
				}
			}
			c.SourceURL = database(t, guard(true)).URL
			c.DestinationURL = database(t, guard(false)).URL
			events(t, c, false, 0, 0, 1, 2)
			if recovery {
				events(t, c, true, 0, 3, 3)
			} else {
				events(t, c, true, 0)
				if test.fault == "readback-stale" || test.fault == "readback-excess-substitution" {
					test.diagnostic = "readback differs"
				}
			}
			report, err := Run(t.Context(), c, nil, nil)
			if err == nil || !strings.Contains(err.Error(), test.diagnostic) || strings.Contains(err.Error(), "private synthetic") || writes.Load() != test.wrote {
				t.Fatalf("got %+v %v (%d writes), want diagnostic %q and %d writes", report, err, writes.Load(), test.diagnostic, test.wrote)
			}
		})
	}
}

func TestRecoveryAcknowledgementTimeout(t *testing.T) {
	c := testConfig(t)
	c.SourceURL = database(t, nil).URL
	c.Write, c.Reconcile, c.Timeout = true, true, 500*time.Millisecond
	var calls atomic.Int32
	c.DestinationURL = database(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/insert/native" && r.ContentLength > 0 {
				calls.Add(1)
				sink := httptest.NewRecorder()
				next.ServeHTTP(sink, r)
				if sink.Code != http.StatusOK {
					t.Errorf("fixture write status %d", sink.Code)
				}
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
					t.Error("writer did not cancel after timeout")
				}
				return
			}
			next.ServeHTTP(w, r)
		})
	}).URL
	events(t, c, false, 0, 1)
	events(t, c, true, 3)
	if _, err := Run(t.Context(), c, nil, nil); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "uncertain batch") {
		t.Fatal("expected ambiguous timeout", err)
	}
	c.Resume = true
	result, err := Run(t.Context(), c, nil, nil)
	if err != nil || !result.Covered() || result.Acknowledged != 0 || result.Excess != 1 || calls.Load() != 1 {
		t.Fatal("timeout replayed a committed batch", result, err)
	}
}

func TestRecoveryScopeResponse(t *testing.T) {
	c := testConfig(t)
	for _, variant := range []string{"missing", "duplicate", "partial", "zero", "mismatch", "restricted", "hidden"} {
		t.Run(variant, func(t *testing.T) {
			h := http.Header{}
			h.Set("X-Open-VLogs-Tenant", c.DestinationTenant.String())
			h.Set("X-Open-VLogs-Query-Scope", "full")
			h.Set("VL-Partial-Response", "false")
			e := &endpoint{requireScope: true, tenant: c.DestinationTenant}
			if err := e.checkScope(h); err != nil {
				t.Fatal(err)
			}
			switch variant {
			case "missing":
				h.Del("VL-Partial-Response")
			case "duplicate":
				h.Add("X-Open-VLogs-Query-Scope", "full")
			case "partial":
				h.Set("VL-Partial-Response", "true")
			case "zero":
				h.Set("VL-Partial-Response", "0")
			case "mismatch":
				h.Set("X-Open-VLogs-Tenant", "7:9")
			case "restricted":
				h.Set("X-Open-VLogs-Query-Scope", "restricted")
			case "hidden":
				h.Del("X-Open-VLogs-Query-Scope")
			}
			if err := e.checkScope(h); err == nil {
				t.Error("accepted ambiguous scope")
			}
		})
	}
}
