package migrate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

type markerFixture struct {
	config  Config
	client  *http.Client
	request func(method, base, path string, body []byte) []byte
	query   func(base, q string) []map[string]string
	erase   func(want int)
}

// Only a locally supplied release, a private storage path and synthetic data.
// Never accept a URL for the destructive portion of this test.
func newMarkerFixture(t *testing.T) markerFixture {
	t.Helper()
	binary := os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
	if binary == "" || testing.Short() {
		t.Skip("requires a local VictoriaLogs v1.57.0 release")
	}
	version, err := exec.CommandContext(t.Context(), binary, "-version").CombinedOutput()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(version, []byte("-tags-v1.57.0-0-g")) {
		t.Skip("marker fixture is specific to v1.57.0")
	}
	t.Logf("build %s", bytes.TrimSpace(version))
	c := testConfig(t)
	dir := filepath.Join(t.TempDir(), "markers")
	src, client := testoracle.StartWithFlags(t, "-delete.enable", "-storageDataPath="+dir)
	c.SourceURL = src
	c.DestinationURL = database(t, nil).URL
	c.Start = time.Now().UTC().Truncate(24 * time.Hour).Add(-12*time.Hour + 123456780*time.Nanosecond)
	c.End = c.Start.Add(c.Window)
	request := func(method, base, path string, body []byte) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, base+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		tenant := c.SourceTenant
		if base == c.DestinationURL {
			tenant = c.DestinationTenant
		}
		tenant.SetHeaders(req.Header)
		req.Header.Set("Content-Type", "application/stream+json")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if err != nil || resp.StatusCode/100 != 2 || len(data) == 1<<20 {
			t.Fatalf("fixture %s: %d, %v", path, resp.StatusCode, err)
		}
		return data
	}
	flags := request("GET", src, "/flags", nil)
	if !bytes.Contains(flags, []byte("-storageDataPath="+strconv.Quote(dir)+"\n")) {
		t.Fatal("unexpected reference storage path")
	}
	query := func(base, q string) []map[string]string {
		t.Helper()
		data := request("POST", base, "/select/logsql/query?query="+url.QueryEscape(q), nil)
		var rows []map[string]string
		dec := json.NewDecoder(bytes.NewReader(data))
		for {
			var row map[string]string
			if err := dec.Decode(&row); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, row)
		}
		return rows
	}
	erase := func(want int) {
		t.Helper()
		if len(query(src, "erase")) != want {
			t.Fatal("wrong delete preview")
		}
		if !bytes.Contains(request("POST", src, "/delete/run_task?filter=erase", nil), []byte(`"task_id"`)) {
			t.Fatal("missing task id")
		}
		deadline := time.Now().Add(10 * time.Second)
		for {
			var active []json.RawMessage
			if json.Unmarshal(request("GET", src, "/delete/active_tasks", nil), &active) != nil {
				t.Fatal("invalid task list")
			}
			if len(active) == 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for synthetic delete")
			}
			time.Sleep(20 * time.Millisecond)
		}
		if len(query(src, "erase")) != 0 {
			t.Fatal("delete filter still matches")
		}
	}
	return markerFixture{c, client, request, query, erase}
}

func TestReferenceDeletionMarkers(t *testing.T) {
	f := newMarkerFixture(t)
	c, client, query, request := f.config, f.client, f.query, f.request
	src := c.SourceURL
	stamp := func(n int) string { return c.Start.Add(time.Duration(n)).Format(time.RFC3339Nano) }
	var body bytes.Buffer
	expected := map[string]int{}
	for _, app := range []string{"billing", "audit", "reports", "checkout"} {
		for _, i := range []int{0, 1, 1, 2, 3} {
			msg := "keep"
			if i == 0 || i == 3 {
				msg = "erase"
			} else {
				expected[app+"/"+stamp(i)]++
			}
			fmt.Fprintf(&body, `{"_time":%q,"_msg":%q,"app":%q}`+"\n", stamp(i), msg, app)
		}
	}
	request("POST", src, "/insert/jsonline?_stream_fields=app", body.Bytes())
	request("POST", src, "/internal/force_flush", nil)
	f.erase(8)
	rows := query(src, "*")
	if len(rows) != 16 {
		t.Fatalf("unexpected deletion result: %d rows", len(rows))
	}
	markers := query(src, `_msg:""`)
	if len(markers) != 4 {
		t.Fatalf("expected 4 markers, got %d", len(markers))
	}
	for _, row := range markers {
		if len(row) != 3 || row["_time"] != stamp(0) || row["_stream"] == "" || len(row["_stream_id"]) != 48 {
			t.Fatalf("unexpected marker shape: %v", row)
		}
	}
	counts := query(src, "* | stats count() as total, count(_msg) as events")
	if len(counts) != 1 || counts[0]["total"] != "16" || counts[0]["events"] != "12" {
		t.Fatalf("unexpected independent counts: %v", counts)
	}
	t.Log("20 inserted, 8 deleted, 16 raw rows, 4 metadata-only markers and 12 survivors including 4 duplicate occurrences")

	if _, err := Run(t.Context(), c, nil, nil); err == nil {
		t.Fatal("default accepted marker")
	}
	c.AllowDeletionMarkers = true
	markerOnly := c
	markerOnly.End = c.Start.Add(time.Nanosecond)
	if _, err := Run(t.Context(), markerOnly, nil, nil); err == nil {
		t.Fatal("accepted marker-only window")
	}
	// Apply the release's own field hiding to every source query, including stats.
	u, err := url.Parse(src)
	if err != nil {
		t.Fatal(err)
	}
	u.RawQuery = "hidden_fields_filters=_msg"
	proxy := httputil.NewSingleHostReverseProxy(u)
	proxy.Transport = client.Transport
	hidden := httptest.NewServer(proxy)
	defer hidden.Close()
	hiddenCounts := query(hidden.URL, "* | stats count() as total, count(_msg) as events")
	if len(hiddenCounts) != 1 || hiddenCounts[0]["total"] != "16" || hiddenCounts[0]["events"] != "0" {
		t.Fatal("release did not hide messages", hiddenCounts)
	}
	masked := c
	masked.SourceURL = hidden.URL
	masked.Write = true
	masked.StatePath = filepath.Join(c.TempDir, "hidden.json")
	if _, err := Run(t.Context(), masked, nil, nil); err == nil || !strings.Contains(err.Error(), "check empty messages") {
		t.Fatal("expected rejection of release with hidden messages", err)
	}
	if len(query(c.DestinationURL, "*")) != 0 {
		t.Fatal("negative controls wrote data")
	}

	preview, err := Run(t.Context(), c, nil, nil)
	if err != nil || preview.Markers != 4 || preview.Source != 12 || preview.Missing != 12 || preview.Acknowledged != 0 {
		t.Fatal(preview, err)
	}
	c.Write = true
	var report Report
	copied, err := Run(t.Context(), c, nil, func(r Report) error { report = r; return nil })
	if err != nil || copied.Markers != 4 || copied.Acknowledged != 12 || !copied.Equal() || report.After == nil || report.After.Source != report.Before.Source || report.After.Source.Markers != 4 || report.After.Target.Markers != 0 || report.After.Source.Unique != 8 || report.StagedBytes == 0 {
		t.Fatal(copied, report, err)
	}
	c.Resume = true
	resumed, err := Run(t.Context(), c, nil, nil)
	if err != nil || resumed.Acknowledged != 0 || resumed.Markers != 4 || !resumed.Equal() {
		t.Fatal(resumed, err)
	}
	c.Resume = false
	c.StatePath = filepath.Join(c.TempDir, "fresh.json")
	rerun, err := Run(t.Context(), c, nil, nil)
	if err != nil || rerun.Acknowledged != 0 || rerun.Markers != 4 || !rerun.Equal() {
		t.Fatal(rerun, err)
	}
	got := map[string]int{}
	for _, row := range query(c.DestinationURL, "*") {
		if row["_msg"] != "keep" || row["_stream"] != fmt.Sprintf(`{app=%q}`, row["app"]) || row["_stream_id"] != logdata.StreamID(c.DestinationTenant, row["_stream"]) {
			t.Fatalf("unexpected destination row: %v", row)
		}
		got[row["app"]+"/"+row["_time"]]++
	}
	if !maps.Equal(expected, got) {
		t.Fatal("destination multiplicities changed", got)
	}
}

// Exercise both interleaved markers and exact ties, including a stream
// whose only surviving occurrences are at the marker timestamps.
func TestReferenceDeletionMarkerParts(t *testing.T) {
	f := newMarkerFixture(t)
	c := f.config
	src := c.SourceURL
	c.Window = 30 * time.Nanosecond
	c.End = c.Start.Add(c.Window)
	stamp := func(n int) string { return c.Start.Add(time.Duration(n)).Format(time.RFC3339Nano) }
	expected := map[string]int{}
	markers := map[string]int{}
	for _, offset := range []int{0, 10, 20} {
		var body bytes.Buffer
		for _, app := range []string{"repeat", "tie"} {
			fmt.Fprintf(&body, `{"_time":%q,"_msg":"erase","app":%q}`+"\n", stamp(offset), app)
			markers[fmt.Sprintf(`{app=%q}`, app)+"/"+stamp(offset)]++
			n, copies := offset, 1
			if app == "repeat" {
				n++
				copies++
			}
			for range copies {
				fmt.Fprintf(&body, `{"_time":%q,"_msg":"keep","app":%q}`+"\n", stamp(n), app)
				expected[app+"/"+stamp(n)]++
			}
		}
		f.request("POST", src, "/insert/jsonline?_stream_fields=app", body.Bytes())
		f.request("POST", src, "/internal/force_flush", nil)
	}
	f.erase(6)
	checkMarkers := func() {
		t.Helper()
		got := map[string]int{}
		for _, row := range f.query(src, `_msg:""`) {
			if len(row) != 3 {
				t.Fatal("unexpected marker shape", row)
			}
			got[row["_stream"]+"/"+row["_time"]]++
		}
		if !maps.Equal(got, markers) {
			t.Fatalf("unexpected marker identities %v", got)
		}
	}
	checkMarkers()
	if _, err := Run(t.Context(), c, nil, nil); err == nil {
		t.Fatal("strict mode accepted markers")
	}
	c.AllowDeletionMarkers = true
	var before Side
	preview, err := Run(t.Context(), c, nil, func(r Report) error { before = r.Before.Source; return nil })
	if err != nil || preview.Markers != 6 || preview.Source != 9 || preview.Missing != 9 || before.Unique != 6 || len(before.MarkerDigest) != 64 {
		t.Fatal(preview, before, err)
	}
	t.Log("three flushes, 15 inserted, 6 deleted, 6 markers, 3 exact ties and 9 survivors including 3 duplicate occurrences")

	// Give the forced merge another part outside the migration interval.
	extra := fmt.Sprintf(`{"_time":%q,"_msg":"outside","app":"aux"}`+"\n", stamp(100))
	f.request("POST", src, "/insert/jsonline?_stream_fields=app", []byte(extra))
	f.request("POST", src, "/internal/force_flush", nil)
	f.request("POST", src, "/internal/force_merge?partition_prefix="+c.Start.Format("20060102"), nil)
	deadline := time.Now().Add(10 * time.Second)
	for {
		metrics := string(f.request("GET", src, "/metrics", nil))
		if strings.Contains(metrics, "\nvl_active_force_merges 0\n") &&
			strings.Contains(metrics, "\nvl_storage_parts{type=\"storage/small\"} 1\n") &&
			strings.Contains(metrics, "\nvl_storage_parts{type=\"storage/inmemory\"} 0\n") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("forced merge did not produce one on-disk part")
		}
		time.Sleep(50 * time.Millisecond)
	}
	checkMarkers()
	c.Write = true
	var report Report
	copied, err := Run(t.Context(), c, nil, func(r Report) error { report = r; return nil })
	if err != nil || !copied.Equal() || copied.Acknowledged != 9 || report.Before.Source != before || report.After == nil || report.After.Source != before {
		t.Fatal(copied, report, err)
	}
	c.Resume = true
	resumed, err := Run(t.Context(), c, nil, nil)
	if err != nil || !resumed.Equal() || resumed.Markers != 6 || resumed.Acknowledged != 0 {
		t.Fatal(resumed, err)
	}
	got := map[string]int{}
	for _, row := range f.query(c.DestinationURL, "*") {
		if row["_msg"] != "keep" {
			t.Fatal("unexpected row", row)
		}
		got[row["app"]+"/"+row["_time"]]++
	}
	if !maps.Equal(got, expected) {
		t.Fatal("destination multiplicities changed", got)
	}
	t.Log("forced merge preserved marker and survivor digests, copied 9 survivors, resumed without replay")
}
