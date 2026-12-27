package migrate

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const markerID = "0000000700000009a42dc17bb6495ffde902472813bc785f"

func markerRow(c Config, offset int, extra string) string {
	return fmt.Sprintf(`{"_stream":"{app=\"billing\"}","_stream_id":%q,"_time":%q%s}`, markerID, c.Start.Add(time.Duration(offset)).Format(time.RFC3339Nano), extra)
}

func TestDeletionMarkerShape(t *testing.T) {
	c := testConfig(t)
	w := interval{c.Start.UnixNano(), c.End.UnixNano()}
	good := markerRow(c, 0, "")
	for _, bad := range []string{
		markerRow(c, -1, ""), markerRow(c, 10, ""),
		markerRow(c, 0, `,"foo":"extra"`), markerRow(c, 0, `,"_msg":""`), markerRow(c, 0, `,"_msg":null`), markerRow(c, 0, `,"_msg":"secret"`),
		markerRow(c, 0, `,"_stream_id":"other"`),
		strings.Replace(good, markerID, "", 1),
		strings.Replace(good, markerID, "bad", 1),
		strings.Replace(good, markerID, strings.ToUpper(markerID), 1),
		strings.Replace(good, markerID, "0000000800000009"+markerID[16:], 1),
		strings.Replace(good, `"_stream_id"`, `"unrelated"`, 1),
		strings.Replace(good, `app=\"billing\"`, "", 1),
		strings.Replace(good, `app=\"billing\"`, "bad", 1),
		strings.Replace(good, "app=", "_time=", 1),
		strings.Replace(good, "app=", "app =", 1),
		strings.Replace(good, "Z", "+00:00", 1), good + good,
	} {
		if _, err := decodeRecord([]byte(bad), w, c.DestinationTenant, newMarkerScan(c.SourceTenant)); err == nil {
			t.Errorf("accepted malformed or ambiguous row %s", bad)
		}
	}
	if _, err := readRecord([]byte(good), w, c.DestinationTenant); err == nil {
		t.Fatal("accepted marker without explicit opt-in")
	}
}

type markerSource struct {
	pass    atomic.Int32
	shifted atomic.Bool
	expired atomic.Bool
}

func (s *markerSource) serve(t *testing.T, c Config, fault string) string {
	t.Helper()
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			t.Error("unexpected request")
			w.WriteHeader(400)
			return
		}
		c.SourceTenant.SetHeaders(w.Header())
		w.Header().Set("Content-Type", "application/stream+json")
		q := r.FormValue("query")
		if q == `_msg:""` {
			s.pass.Add(1)
		}
		n := s.pass.Load()
		if s.expired.Load() {
			if strings.HasPrefix(q, "* | stats ") {
				fmt.Fprintln(w, `{"ovmigrate_count":"0"}`)
			}
			return
		}
		offset := 0
		if s.shifted.Load() || fault == "stage-change" && n == 2 || fault == "post-change" && n == 3 {
			offset = 1
		}
		if fault == "same-time" {
			offset = 2
		}
		marker := markerRow(c, offset, "")
		event := markerRow(c, 2, `,"_msg":"private fixture","app":"billing"`)
		// Both layouts have the same counts and survivors. Only the
		// second marker moves during staging, from a tie to one ns earlier.
		if fault == "stage-second-change" {
			second := 4
			if n == 2 {
				second--
			}
			switch q {
			case `_msg:""`, "*":
				fmt.Fprintln(w, markerRow(c, second, ""))
				if q == "*" {
					fmt.Fprintln(w, markerRow(c, 4, `,"_msg":"keep","app":"billing"`))
				}
			case "* | stats count() as ovmigrate_count":
				fmt.Fprintln(w, `{"ovmigrate_count":"5"}`)
				return
			case "* | stats count(_msg) as ovmigrate_count":
				fmt.Fprintln(w, `{"ovmigrate_count":"3"}`)
				return
			}
		}
		switch q {
		case `_msg:""`:
			switch fault {
			case "selection-partial":
				w.Header().Set("VL-Partial-Response", "true")
			case "selection-omitted":
				return
			case "selection-duplicate":
				fmt.Fprintln(w, marker)
			case "selection-different":
				marker = markerRow(c, 1, "")
			case "selection-trailer":
				w.Header().Add("Trailer", "X-Open-VLogs-Error")
				fmt.Fprintln(w, marker)
				w.Header().Set("X-Open-VLogs-Error", "private fixture")
				return
			}
			fmt.Fprintln(w, marker)
		case "*":
			switch fault {
			case "stream-duplicate":
				fmt.Fprintln(w, marker)
			case "other-stream":
				event = strings.ReplaceAll(event, "billing", "other")
			case "no-label":
				event = strings.Replace(event, `,"app":"billing"`, "", 1)
			case "hidden":
				event = markerRow(c, 2, "")
			}
			fmt.Fprintln(w, event)
			fmt.Fprintln(w, event)
			if fault != "stream-omitted" {
				fmt.Fprintln(w, marker)
			}
		case "* | stats count() as ovmigrate_count":
			total := 3
			if fault == "stream-omitted" || fault == "raw-count" {
				total = 2
			}
			if fault == "stream-duplicate" {
				total = 4
			}
			fmt.Fprintf(w, `{"ovmigrate_count":"%d"}`, total)
		case "* | stats count(_msg) as ovmigrate_count":
			if fault == "message-count" || fault == "stage-count" && n == 2 {
				fmt.Fprintln(w, `{"ovmigrate_count":"3"}`)
				return
			}
			fmt.Fprintln(w, `{"ovmigrate_count":"2"}`)
		default:
			t.Error("unexpected query")
			w.WriteHeader(400)
		}
	}))
	t.Cleanup(backend.Close)
	return backend.URL
}

func markerConfig(t *testing.T) Config {
	c := testConfig(t)
	c.Start = time.Now().UTC().Truncate(24 * time.Hour).Add(-12 * time.Hour)
	c.End = c.Start.Add(c.Window)
	c.BatchRows = 1
	c.Write, c.AllowDeletionMarkers = true, true
	return c
}

func TestDeletionMarkerGuards(t *testing.T) {
	for _, fault := range []string{
		"selection-partial", "selection-omitted", "selection-duplicate", "selection-different", "selection-trailer",
		"stream-duplicate", "stream-omitted", "other-stream", "same-time", "no-label", "hidden",
		"raw-count", "message-count", "stage-count", "stage-change", "stage-second-change", "post-change",
	} {
		t.Run(fault, func(t *testing.T) {
			c := markerConfig(t)
			c.SourceURL = new(markerSource).serve(t, c, fault)
			var sent atomic.Int32
			c.DestinationURL = database(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/insert/native" && r.ContentLength > 0 {
						sent.Add(1)
					}
					next.ServeHTTP(w, r)
				})
			}).URL
			summary, err := Run(t.Context(), c, nil, nil)
			want := int32(0)
			if fault == "post-change" {
				want = 2
			}
			if err == nil || strings.Contains(err.Error(), "private fixture") || sent.Load() != want || summary.Acknowledged != uint64(want) {
				t.Fatal(summary, err, sent.Load())
			}
			if strings.HasSuffix(fault, "-change") && !strings.Contains(err.Error(), "source changed") {
				t.Fatal(err)
			}
		})
	}
}

func TestDeletionMarkerResume(t *testing.T) {
	for _, repair := range []bool{false, true} {
		t.Run(fmt.Sprint("reconcile=", repair), func(t *testing.T) {
			c := markerConfig(t)
			c.Reconcile = repair
			source := new(markerSource)
			c.SourceURL = source.serve(t, c, "")
			var interrupted atomic.Bool
			c.DestinationURL = database(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/insert/native" && r.ContentLength > 0 && interrupted.CompareAndSwap(false, true) {
						next.ServeHTTP(httptest.NewRecorder(), r)
						http.Error(w, "lost reply", 503)
						return
					}
					next.ServeHTTP(w, r)
				})
			}).URL
			if _, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "uncertain batch") {
				t.Fatal(err)
			}
			c.Resume = true
			wrong := c
			wrong.AllowDeletionMarkers = false
			if _, err := Run(t.Context(), wrong, nil, nil); err == nil || !strings.Contains(err.Error(), "different migration") {
				t.Fatal("checkpoint mode switch", err)
			}
			source.shifted.Store(true)
			if _, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "source changed") {
				t.Fatal("pending marker drift", err)
			}
			source.shifted.Store(false)
			got, err := Run(t.Context(), c, nil, nil)
			if err != nil || got.Markers != 1 || got.Source != 2 || got.Acknowledged != 1 || !got.Equal() {
				t.Fatal(got, err)
			}
			source.shifted.Store(true)
			if _, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "verified history") {
				t.Fatal("completed marker drift", err)
			}
		})
	}
}

func TestDeletionMarkerConfiguration(t *testing.T) {
	c := markerConfig(t)
	c.StageLimit = 0
	if c.validate() == nil {
		t.Fatal("accepted unbounded staging")
	}
	c = markerConfig(t)
	c.Reconcile, c.RequireSourceScope = true, true
	if c.validate() == nil {
		t.Fatal("expected scope conflict")
	}
	c = markerConfig(t)
	c.SourceURL = database(t, nil).URL
	c.DestinationURL = database(t, nil).URL
	if _, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "VictoriaLogs source") {
		t.Fatal("accepted marked source", err)
	}
	c.SourceTenant, c.DestinationTenant = logdata.Tenant{}, logdata.Tenant{}
	c.Write = false
	b := RebalanceConfig{Config: c, All: true}
	if b.prepare() == nil {
		t.Fatal("rebalance accepted marker mode")
	}
}

func TestDeletionMarkerResumeBeforeFirstSubmission(t *testing.T) {
	for _, reconcile := range []bool{false, true} {
		for _, fault := range []string{"stage-change", "stage-limit"} {
			t.Run(fmt.Sprintf("reconcile=%t/%s", reconcile, fault), func(t *testing.T) {
				c := markerConfig(t)
				c.Reconcile = reconcile
				source := new(markerSource)
				c.SourceURL = source.serve(t, c, fault)
				c.DestinationURL = database(t, nil).URL
				limit := c.StageLimit
				want := "source changed"
				if fault == "stage-limit" {
					c.StageLimit = 1
					want = "staging limit"
				}
				if got, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), want) || got.Acknowledged != 0 {
					t.Fatalf("staging fault: %+v %v", got, err)
				}
				readCheckpoint := func() []byte {
					t.Helper()
					b, err := os.ReadFile(c.StatePath)
					if err != nil {
						t.Fatal(err)
					}
					return b
				}
				before := readCheckpoint()
				c.Resume = true
				c.StageLimit = limit
				source.shifted.Store(fault == "stage-change")
				source.expired.Store(fault == "stage-limit")
				if got, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "source changed") || got.Acknowledged != 0 {
					t.Fatalf("accepted drift after staging failure: %+v %v", got, err)
				}
				if !bytes.Equal(before, readCheckpoint()) {
					t.Fatal("failed resume overwrote the original plan")
				}
				source.shifted.Store(false)
				source.expired.Store(false)
				if got, err := Run(t.Context(), c, nil, nil); err != nil || !got.Equal() || got.Acknowledged != 2 || got.Markers != 1 {
					t.Fatal(got, err)
				}
			})
		}
	}
}

func TestDeletionMarkerLegacyCheckpoint(t *testing.T) {
	for _, state := range []string{"unbound", "pending", "completed"} {
		t.Run(state, func(t *testing.T) {
			c := markerConfig(t)
			source := new(markerSource)
			c.SourceURL = source.serve(t, c, "")
			c.DestinationURL = database(t, nil).URL
			if state == "completed" {
				if _, err := Run(t.Context(), c, nil, nil); err != nil {
					t.Fatal(err)
				}
				c.Resume = true
			}
			j, err := openJournal(c)
			if err != nil {
				t.Fatal(err)
			}
			if j.Version != 2 {
				j.close()
				t.Fatal("unexpected marker version")
			}
			j.Version = 1
			if state == "pending" {
				// Simulate a v1 interrupted write with a known source fingerprint
				// that differs from the current inventory.
				j.Pending = &pending{Source: Side{Count: 1, Markers: 1}, InFlight: 1}
			}
			err = j.save()
			j.close()
			if err != nil {
				t.Fatal(err)
			}
			c.Resume = true
			got, err := Run(t.Context(), c, nil, nil)
			if got.Acknowledged != 0 {
				t.Fatal("unexpected writes", got)
			}
			switch state {
			case "unbound":
				if err == nil || !strings.Contains(err.Error(), "no interrupted plan") {
					t.Fatal("accepted unbound v1 checkpoint", err)
				}
			case "pending":
				if err == nil || !strings.Contains(err.Error(), "source changed") {
					t.Fatal("ignored v1 fingerprint", err)
				}
			case "completed":
				if err != nil || !got.Equal() || got.Markers != 1 {
					t.Fatal(got, err)
				}
			}
		})
	}
}

func TestDeletionMarkerEvidence(t *testing.T) {
	c := markerConfig(t)
	c.Start = time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	w := interval{c.Start.UnixNano(), c.Start.Add(25 * time.Hour).UnixNano()}
	marker := func(i int) string { return markerRow(c, i, "") }
	event := func(i int) string { return markerRow(c, i, `,"_msg":"keep","app":"billing"`) }
	scan := func(selection, full []string) (string, error) {
		m := newMarkerScan(c.SourceTenant)
		for i, rows := range [][]string{selection, full} {
			m.selecting = i == 0
			for _, line := range rows {
				if _, err := decodeRecord([]byte(line), w, c.DestinationTenant, m); err != nil {
					return "", err
				}
			}
		}
		return m.confirm()
	}
	// Fixed digest vectors include the legacy one-marker checkpoint format.
	const single = "98fd076e773e06bc46a7aa5d16614c8c8a6c30416c58b187b2b7678b279a921c"
	const pair = "370c232e3aac84b4adbf5680a6ee6bea2bae3f2e519212ab9cc4a485ca3298a5"
	m0, m2 := marker(0), marker(2)
	for _, tc := range []struct {
		selection, full []string
		want            string
	}{
		{[]string{m0}, []string{event(1), m0}, single},
		{[]string{m0}, []string{m0, event(0)}, single},
		{[]string{m2, m0}, []string{event(2), m0, event(1), event(1), m2}, pair},
		{[]string{m0, m2}, []string{m2, event(1), m0, event(2), event(1)}, pair},
	} {
		if got, err := scan(tc.selection, tc.full); err != nil || got != tc.want {
			t.Fatal(got, err)
		}
	}
	otherID := strings.Replace(event(3), markerID, markerID[:47]+"0", 1)
	partial := func(row string) string {
		return strings.Replace(row, `app=\"billing\"`, `app=\"billing\",zone=\"east\"`, 1)
	}
	if _, err := scan([]string{partial(m0)}, []string{partial(m0), partial(event(1))}); err != nil {
		t.Fatal("legacy visible label witness", err)
	}
	nextDay := c
	nextDay.Start = c.Start.Add(24 * time.Hour)
	nextDayEvent := markerRow(nextDay, 0, `,"_msg":"keep","app":"billing"`)
	redacted := markerRow(c, 2, `,"app":"billing"`)
	shadow := markerRow(c, 2, `,"_msg":"keep","app":"other"`)
	for _, tc := range []struct {
		name            string
		selection, full []string
	}{
		{"both-duplicate", []string{m0, m0}, []string{m0, m0, event(1), event(1)}},
		{"earlier-event", []string{m2}, []string{event(3), m2, event(1)}},
		{"shared-witness", []string{m0, m2}, []string{m0, m2, event(3), event(3)}},
		{"tie-cannot-confirm-previous", []string{m0, m2}, []string{m0, m2, event(2)}},
		{"trailing-marker", []string{m0, m2}, []string{m0, event(1), m2}},
		{"next-day", []string{m0, m2}, []string{m0, event(1), m2, nextDayEvent}},
		{"different-id", []string{m0, m2}, []string{m0, event(1), m2, otherID}},
		{"second-marker-drift", []string{m0, m2}, []string{m0, event(1), marker(3), event(4)}},
		{"missing-first-marker", []string{m0, m2}, []string{event(1), m2, event(3)}},
		{"redacted-attribute", []string{m0, redacted}, []string{m0, event(1), redacted, event(3)}},
		{"redacted-only-in-full", []string{m0}, []string{m0, event(1), m2, event(3)}},
		{"shadowed-tie", []string{m2}, []string{m2, event(3), shadow}},
		{"partially-visible-tie", []string{partial(m2)}, []string{partial(m2), partial(event(2))}},
		{"partially-visible-parts", []string{partial(m0), partial(m2)}, []string{partial(m0), partial(event(1)), partial(m2), partial(event(3))}},
		{"distinct-ties", []string{m2}, []string{m2, event(2), strings.Replace(event(2), "keep", "other", 1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := scan(tc.selection, tc.full); err == nil {
				t.Fatal("accepted ambiguous markers", got)
			}
		})
	}
}

func TestDeletionMarkerLimitPerOccurrence(t *testing.T) {
	c := markerConfig(t)
	m := newMarkerScan(c.SourceTenant)
	labels := map[string]string{"app": "billing"}
	fields := map[string]string{"_stream": `{app="billing"}`, "_stream_id": markerID}
	for i := 0; i <= maxMarkersPerWindow; i++ {
		ns := c.Start.UnixNano() + int64(i)
		fields["_time"] = logdata.FormatTime(ns)
		err := m.observe(ns, fields, labels)
		if i < maxMarkersPerWindow && err != nil {
			t.Fatal(i, err)
		}
		if i == maxMarkersPerWindow && (err == nil || !strings.Contains(err.Error(), "too many")) {
			t.Fatal("marker bound", err)
		}
	}
}
