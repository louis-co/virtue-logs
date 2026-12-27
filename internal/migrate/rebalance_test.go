package migrate

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

type rebalanceFixture struct {
	data             Config
	job              RebalanceConfig
	requests, writes atomic.Int32
}
type intercept func(bool, http.ResponseWriter, *http.Request, http.Handler) bool

// Exercise the actual database APIs, faking only the cluster probe for these
// single-process tests. The multi-process drill uses real probes and peers.
func rebalanceDBs(t *testing.T, hook intercept) *rebalanceFixture {
	t.Helper()
	f := &rebalanceFixture{data: testConfig(t)}
	open := func(source bool) string {
		return database(t, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/cluster/probe" || r.URL.Path == "/select/tenant_ids" {
					if r.Header.Get("AccountID") != "" || r.Header.Get("ProjectID") != "" {
						t.Error("tenant leaked into cluster enumeration")
					}
				}
				if r.URL.Path == "/insert/native" {
					if source {
						t.Error("unexpected source mutation")
					}
					f.requests.Add(1)
					if r.ContentLength > 0 {
						f.writes.Add(1)
					}
				}
				if hook != nil && hook(source, w, r, next) {
					return
				}
				if r.URL.Path == "/api/cluster/probe" {
					port := 101
					if source {
						port = 201
					}
					w.Header().Set("Content-Type", "application/json")
					fmt.Fprintf(w, `{"ok":true,"nodes":[{"Address":"http://127.0.0.1:%d","State":"reachable"}]}`, port)
					return
				}
				next.ServeHTTP(w, r)
			})
		}).URL
	}
	f.data.SourceURL, f.data.DestinationURL = open(true), open(false)
	f.data.DestinationTenant = f.data.SourceTenant
	f.job = RebalanceConfig{Config: f.data, All: true}
	f.job.SourceTenant, f.job.DestinationTenant = logdata.Tenant{}, logdata.Tenant{}
	return f
}

func (f *rebalanceFixture) review(t *testing.T) RebalanceConfig {
	t.Helper()
	s, err := Rebalance(t.Context(), f.job, nil, nil)
	if err != nil || len(s.PlanSHA256) != 64 || f.requests.Load() != 0 {
		t.Fatal("plan", s, err)
	}
	c := f.job
	c.Write, c.Quiesced, c.PlanSHA256 = true, true, s.PlanSHA256
	return c
}

func TestRebalanceExplicitTenants(t *testing.T) {
	f := rebalanceDBs(t, nil)
	seed(t, f.data)
	other := f.data
	other.DestinationTenant = logdata.Tenant{}
	events(t, other, true, 0, 0, 1)
	f.job.All = false
	f.job.Tenants = []logdata.Tenant{f.data.SourceTenant}
	c := f.review(t)
	var windows []RebalanceReport
	s, err := Rebalance(t.Context(), c, nil, func(r RebalanceReport) error { windows = append(windows, r); return nil })
	if err != nil || s.Tenants != 1 || s.Source != 13 || s.Destination != 13 || s.Acknowledged != 13 || !s.Equal() || s.SourceScope != "full" || s.DestinationScope != "full" {
		t.Fatal(s, err)
	}
	if len(windows) != 2 || windows[1].Tenant != "7:9" || windows[1].After.Target.Shadows != 1 || !windows[0].Before.Spilled {
		t.Fatal("missing stream labels or spills")
	}
	c.Resume = true
	calls := f.requests.Load()
	s, err = Rebalance(t.Context(), c, nil, nil)
	if err != nil || s.Acknowledged != 0 || f.requests.Load() != calls {
		t.Fatal("completed resume", s, err)
	}
	history, err := os.ReadFile(c.StatePath)
	if err != nil || bytes.Contains(history, []byte("request")) || bytes.Contains(history, []byte("127.0.0.1")) {
		t.Fatal("unexpected checkpoint contents", err)
	}
	if all, err := Rebalance(t.Context(), RebalanceConfig{Config: f.job.Config, All: true}, nil, nil); err != nil || all.Source != 14 || all.Destination != 16 || all.Excess != 2 || all.PlanSHA256 == c.PlanSHA256 {
		t.Fatal("unselected tenant changed", all, err)
	}
}

func TestRebalanceSafetyChecks(t *testing.T) {
	for _, test := range []struct{ fault, reason string }{
		{"before-preview-change", "reviewed plan"}, {"last-window-occupied", "populated outside"},
		{"last-window-extra", "excess occurrences"}, {"source-preflight-drift", "changed after preflight"},
		{"overlap", "overlapping peers"}, {"partial-ids", "incomplete or oversized"}, {"missing-id", "incomplete tenant identity"},
		{"new-tenant", "reviewed plan"}, {"writer-denied", "writer preflight"}, {"first-read-truncated", "incomplete query"},
		{"probe-drift", "peer membership changed"}, {"bad-peer", "invalid cluster peer identity"},
		{"probe-trailer", "incomplete or oversized"}, {"duplicate-peer", "duplicate cluster peer"},
		{"bounded-plan", "tenant windows"}, {"stage-limit", "staging limit"}, {"restricted-read", "full visibility"},
	} {
		t.Run(test.fault, func(t *testing.T) {
			var active atomic.Bool
			var probes, reads atomic.Int32
			const privateMarker = "sensitive-synthetic-data"
			fixture := rebalanceDBs(t, func(source bool, w http.ResponseWriter, r *http.Request, next http.Handler) bool {
				if !active.Load() {
					return false
				}
				switch {
				case r.URL.Path == "/api/cluster/probe" && !source:
					ordinal := probes.Add(1)
					addr := ""
					switch test.fault {
					case "probe-drift":
						if ordinal > 1 {
							addr = "http://127.0.0.1:202"
						}
					case "overlap":
						addr = "https://[::ffff:127.0.0.1]:201/"
					case "bad-peer":
						addr = "http://" + privateMarker + "@127.0.0.1"
					case "probe-trailer":
						w.Header().Set("Content-Type", "application/json")
						w.Header().Set("Trailer", "X-Open-VLogs-Error")
						fmt.Fprint(w, `{"ok":true,"nodes":[{"State":"reachable","Address":"http://127.0.0.1:101"}]}`)
						w.Header().Set("X-Open-VLogs-Error", privateMarker)
						return true
					case "duplicate-peer":
						w.Header().Set("Content-Type", "application/json")
						fmt.Fprint(w, `{"ok":true,"nodes":[{"State":"reachable","Address":"http://127.0.0.1:101"},{"State":"reachable","Address":"http://127.0.0.1:101/"}]}`)
						return true
					}
					if addr != "" {
						w.Header().Set("Content-Type", "application/json")
						fmt.Fprintf(w, `{"ok":true,"nodes":[{"State":"reachable","Address":%q}]}`, addr)
						return true
					}
				case r.URL.Path == "/select/tenant_ids" && source:
					if test.fault == "missing-id" {
						w.Header().Set("Content-Type", "application/json")
						fmt.Fprint(w, `[{"project_id":0}]`)
						return true
					}
					if test.fault == "partial-ids" {
						w.Header().Set("VL-Partial-Response", "unknown")
					}
				case r.URL.Path == "/insert/native" && test.fault == "writer-denied" && r.Header.Get("AccountID") == "7":
					http.Error(w, privateMarker, 403)
					return true
				case r.URL.Path == "/select/logsql/query" && source:
					if test.fault == "restricted-read" {
						r.URL.RawQuery = "hidden_fields_filters=zone"
					}
					if test.fault == "first-read-truncated" {
						w.Header().Set("X-Open-VLogs-Error", privateMarker)
					}
					if test.fault == "source-preflight-drift" && r.FormValue("query") == "*" && reads.Add(1) == 5 {
						r.Header.Del("Accept-Encoding")
						rec := httptest.NewRecorder()
						next.ServeHTTP(rec, r)
						if !bytes.Contains(rec.Body.Bytes(), []byte("request 0")) {
							t.Error("missing simulated event")
						}
						for k, v := range rec.Header() {
							w.Header()[k] = v
						}
						w.Header().Del("Content-Length")
						w.WriteHeader(rec.Code)
						_, _ = w.Write(bytes.ReplaceAll(rec.Body.Bytes(), []byte("request 0"), []byte(privateMarker)))
						return true
					}
				}
				return false
			})
			seed(t, fixture.data)
			c := fixture.review(t)
			extra := fixture.data
			switch test.fault {
			case "before-preview-change":
				events(t, extra, false, 1)
			case "new-tenant":
				extra.SourceTenant = logdata.Tenant{Account: 90}
				events(t, extra, false, 0)
			case "last-window-occupied":
				events(t, extra, true, 9)
			case "last-window-extra":
				events(t, extra, true, 9, 9)
			case "bounded-plan":
				c.End = c.Start.Add(3 * time.Second)
				c.Window = time.Nanosecond
			case "stage-limit":
				c.StageLimit = 1
			}
			active.Store(true)
			_, err := Rebalance(t.Context(), c, nil, nil)
			if err == nil || !strings.Contains(err.Error(), test.reason) || strings.Contains(err.Error(), privateMarker) {
				t.Fatalf("diagnostic %v, expected %q", err, test.reason)
			}
			if fixture.writes.Load() != 0 {
				t.Fatal("data appended before the full preflight")
			}
			if test.fault != "writer-denied" && test.fault != "stage-limit" && test.fault != "source-preflight-drift" {
				if fixture.requests.Load() != 0 {
					t.Fatal("writer contacted before a matching plan")
				}
				if _, err := os.Stat(c.StatePath); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("created checkpoint for invalid preflight")
				}
			}
		})
	}
}

func TestRebalanceAmbiguousBatch(t *testing.T) {
	for _, accepted := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("committed-%d", accepted), func(t *testing.T) {
			var lost atomic.Bool
			f := rebalanceDBs(t, func(source bool, w http.ResponseWriter, r *http.Request, next http.Handler) bool {
				if source || r.URL.Path != "/insert/native" || r.ContentLength == 0 || !lost.CompareAndSwap(false, true) {
					return false
				}
				data, err := io.ReadAll(r.Body)
				if err != nil || len(data)%2 != 0 || !bytes.Equal(data[:len(data)/2], data[len(data)/2:]) {
					t.Error("expected two exact duplicate rows")
				}
				if accepted > 0 {
					data = data[:accepted*len(data)/2]
					r.Body = io.NopCloser(bytes.NewReader(data))
					r.ContentLength = int64(len(data))
					out := httptest.NewRecorder()
					next.ServeHTTP(out, r)
					if out.Code != 200 {
						t.Error("prefix insert", out.Code)
					}
				}
				http.Error(w, "reply lost", 503)
				return true
			})
			events(t, f.data, false, 0, 0, 0, 8)
			c := f.review(t)
			s, err := Rebalance(t.Context(), c, nil, nil)
			if err == nil || !strings.Contains(err.Error(), "uncertain batch") || s.Acknowledged != 0 {
				t.Fatal(s, err)
			}
			c.Resume = true
			c.BatchRows = 1
			s, err = Rebalance(t.Context(), c, nil, nil)
			if err != nil || s.Acknowledged != uint64(4-accepted) || s.Destination != 4 || !s.Equal() {
				t.Fatal(s, err)
			}
		})
	}
}

func TestRebalanceEndToEndGuard(t *testing.T) {
	f := rebalanceDBs(t, nil)
	seed(t, f.data)
	c := f.review(t)
	first := f.data
	first.SourceTenant, first.DestinationTenant = logdata.Tenant{}, logdata.Tenant{}
	// Simultaneous, matching changes to the first window cannot be masked
	// by equal source/destination counts in the final pass.
	s, err := Rebalance(t.Context(), c, nil, func(r RebalanceReport) error {
		if r.Tenant == "7:9" && r.End == logdata.FormatTime(c.End.UnixNano()) {
			events(t, first, true, 1)
			events(t, first, false, 1)
		}
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "source history changed during relocation") || s.Acknowledged != 14 {
		t.Fatal(s, err)
	}
	c.Resume = true
	n := f.requests.Load()
	if _, err = Rebalance(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "verified history") || f.requests.Load() != n {
		t.Fatal("accepted changed history", err)
	}
}

func TestRebalanceCheckpointAndSelection(t *testing.T) {
	f := rebalanceDBs(t, nil)
	seed(t, f.data)
	c := f.review(t)
	var seen []string
	stop := errors.New("synthetic interrupted output")
	_, err := Rebalance(t.Context(), c, nil, func(r RebalanceReport) error {
		seen = append(seen, r.Tenant)
		if len(seen) == 2 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) || !slices.Equal(seen, []string{"0:0", "0:0"}) {
		t.Fatal("tenant order or output failure", seen, err)
	}
	b, err := os.ReadFile(c.StatePath)
	var saved checkpoint
	if err != nil || json.Unmarshal(b, &saved) != nil || saved.Completed != 2 || saved.Cursor != c.Start.UnixNano() {
		t.Fatal("bad checkpoint", err)
	}
	c.Resume = true
	other := c
	other.All = false
	other.Tenants = []logdata.Tenant{{Account: 7, Project: 9}, {}}
	prior := f.requests.Load()
	if _, err := Rebalance(t.Context(), other, nil, nil); err == nil || !strings.Contains(err.Error(), "reviewed plan") || f.requests.Load() != prior {
		t.Fatal("changed selection accepted", err)
	}
	// An existing subset in a later, untouched window is outside this job.
	events(t, f.data, true, 9)
	if _, err := Rebalance(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "populated outside") || f.requests.Load() != prior {
		t.Fatal("changed untouched window accepted", err)
	}
}

func TestRebalanceInvalidConfiguration(t *testing.T) {
	f := rebalanceDBs(t, nil)
	bad := []func(*RebalanceConfig){
		func(c *RebalanceConfig) { c.All = false },
		func(c *RebalanceConfig) { c.Tenants = []logdata.Tenant{{}} },
		func(c *RebalanceConfig) { c.All = false; c.Tenants = []logdata.Tenant{{}, {}} },
		func(c *RebalanceConfig) { c.Reconcile = true },
		func(c *RebalanceConfig) { c.SourceTenant.Account = 1 },
		func(c *RebalanceConfig) { c.DestinationTenant.Project = 1 },
		func(c *RebalanceConfig) { c.End = time.Now().Add(time.Hour) },
		func(c *RebalanceConfig) { c.SourceURL = c.DestinationURL + "/" },
		func(c *RebalanceConfig) { c.Resume = true },
		func(c *RebalanceConfig) { c.PlanSHA256 = "ff" },
		func(c *RebalanceConfig) { c.PlanSHA256 = strings.Repeat("z", 64) },
		func(c *RebalanceConfig) { c.Write = true; c.Quiesced = true },
		func(c *RebalanceConfig) { c.Write = true; c.PlanSHA256 = strings.Repeat("0", 64) },
	}
	for i, mutate := range bad {
		c := f.job
		mutate(&c)
		if err := c.prepare(); err == nil {
			t.Errorf("accepted invalid configuration %d", i)
		}
	}
}
