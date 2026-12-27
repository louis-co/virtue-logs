package migrate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func inventoryConfig(t *testing.T) Config {
	t.Helper()
	c := testConfig(t)
	c.SourceTenant, c.DestinationTenant = logdata.Tenant{}, logdata.Tenant{}
	c.Start = time.Now().UTC().Truncate(24 * time.Hour).Add(-12*time.Hour + 123456780*time.Nanosecond)
	c.End = c.Start.Add(10 * time.Nanosecond)
	return c
}

func inventoryEvents(t *testing.T, c Config, target bool, id logdata.Tenant, offsets ...int) {
	t.Helper()
	c.SourceTenant, c.DestinationTenant = id, id
	events(t, c, target, offsets...)
}

func TestInventoryReference(t *testing.T) {
	binary := os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY")
	if binary == "" || testing.Short() {
		t.Skip("requires a local VictoriaLogs v1.57.0 release")
	}
	version, err := exec.CommandContext(t.Context(), binary, "-version").CombinedOutput()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(version, []byte("-tags-v1.57.0-0-g")) {
		t.Skip("requires VictoriaLogs v1.57.0")
	}
	t.Logf("build %s", bytes.TrimSpace(version))
	c := inventoryConfig(t)
	c.SourceURL, _ = testoracle.Start(t)
	c.DestinationURL = database(t, nil).URL
	active := logdata.Tenant{Account: 7, Project: 9}
	dayOnly := logdata.Tenant{Account: 7, Project: 10}
	missing := logdata.Tenant{Account: 8, Project: 9}
	events(t, c, false, 0, 0, 5, 9)
	inventoryEvents(t, c, false, active, 1, 4)
	inventoryEvents(t, c, false, dayOnly, -1, 10)
	inventoryEvents(t, c, false, missing, 9)
	insert(t, c.SourceURL, "/internal/force_flush", "application/stream+json", active, nil)
	events(t, c, true, 0, 0, 5, 9)
	inventoryEvents(t, c, true, active, 1, 4)
	s, err := VerifyInventory(t.Context(), c, nil, nil)
	if err != nil || s.Equal() || s.Candidates != 4 || s.Windows != 8 || s.SourceTenants != 3 || s.DestinationTenants != 2 || s.MissingTenants != 1 || s.Missing != 1 || s.Excess != 0 || s.Source != 7 || s.SourceScope != "unmarked" || s.DestinationScope != "full" {
		t.Fatal(s, err)
	}
	inventoryEvents(t, c, true, missing, 9)
	s, err = VerifyInventory(t.Context(), c, nil, nil)
	if err != nil || !s.Equal() || s.Source != 7 || s.Destination != 7 || s.Candidates != 4 || s.ExcessTenants != 0 || s.MissingTenants != 0 {
		t.Fatal(s, err)
	}
	t.Log("4 candidates, 3 active tenants, 7 rows including duplicate, one omitted tenant detected before matching")
	inventoryEvents(t, c, true, dayOnly, 0)
	s, err = VerifyInventory(t.Context(), c, nil, nil)
	if err != nil || s.Equal() || s.ExcessTenants != 1 || s.Excess != 1 || s.SourceTenants != 3 || s.DestinationTenants != 4 {
		t.Fatal("destination-only row hidden by day-wide listing", s, err)
	}
	events(t, c, true, 0)
	s, err = VerifyInventory(t.Context(), c, nil, nil)
	if err != nil || s.Excess != 2 || s.ExcessTenants != 1 {
		t.Fatal(s, err)
	}
	t.Log("detected destination-only tenant inside day-wide candidates and surplus duplicate")
	empty := c
	empty.Start = c.Start.Add(time.Second)
	empty.End = empty.Start.Add(c.Window)
	if s, err := VerifyInventory(t.Context(), empty, nil, nil); err == nil || s.Candidates != 4 || s.Source != 0 || s.Windows != 4 || !strings.Contains(err.Error(), "no source rows") {
		t.Fatal("accepted day-only candidates as a nonempty source", s, err)
	}
	c.RequireSourceScope = true
	if _, err := VerifyInventory(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "full visibility") {
		t.Fatal(err)
	}
}

func TestInventoryReadOnly(t *testing.T) {
	c := inventoryConfig(t)
	c.RequireSourceScope = true
	c.IndexRows = 1
	var discovery, queries atomic.Int32
	var comparing atomic.Bool
	open := func() string {
		return database(t, func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !comparing.Load() {
					next.ServeHTTP(w, r)
					return
				}
				if r.Method != "POST" || r.FormValue("allow_partial_response") != "0" || r.Header.Get("Authorization") != "Bearer synthetic" {
					t.Error("unexpected method, partial mode or credentials")
				}
				switch r.URL.Path {
				case "/select/tenant_ids":
					discovery.Add(1)
					if r.Header.Get("AccountID") != "" || r.Header.Get("ProjectID") != "" || r.FormValue("start") != logdata.FormatTime(c.Start.UnixNano()) || r.FormValue("end") != logdata.FormatTime(c.End.UnixNano()) {
						t.Error("wrong discovery scope")
					}
				case "/select/logsql/query":
					queries.Add(1)
					if r.Header.Get(search.RequireDurableRead) != "sync" || r.Header.Get("AccountID") == "" || r.Header.Get("ProjectID") == "" {
						t.Error("missing durability or tenant")
					}
				default:
					t.Error("unexpected inventory request", r.URL.Path)
					http.Error(w, "unexpected request", 400)
					return
				}
				next.ServeHTTP(w, r)
			})
		}).URL
	}
	c.SourceURL, c.DestinationURL = open(), open()
	// Same total, distinct row set and event times on both sides. The
	// multiplicities differ, and one tenant's entire contents moved.
	events(t, c, false, -1, 0, 0, 1, 10)
	events(t, c, true, 0, 1, 1)
	inventoryEvents(t, c, false, logdata.Tenant{Account: 7, Project: 9}, 5)
	inventoryEvents(t, c, true, logdata.Tenant{Account: 7, Project: 10}, 5)
	id := logdata.Tenant{Account: 8, Project: 9}
	for i, base := range []string{c.SourceURL, c.DestinationURL} {
		line := fmt.Sprintf(`{"_time":%q,"_msg":"sensitive-%d"}`+"\n", logdata.FormatTime(c.Start.UnixNano()+9), i)
		insert(t, base, "/insert/jsonline", "application/stream+json", id, []byte(line))
	}
	comparing.Store(true)
	get := func(key string) string {
		if strings.Contains(key, "WRITE_") {
			t.Fatal("requested writer credential")
		}
		if strings.HasSuffix(key, "BEARER_TOKEN") {
			return "synthetic"
		}
		return ""
	}
	var reports []InventoryReport
	s, err := VerifyInventory(t.Context(), c, get, func(r InventoryReport) error { reports = append(reports, r); return nil })
	if err != nil || s.Equal() || s.Acknowledged != 0 || s.SourceScope != "full" || s.DestinationScope != "full" || s.Source != 5 || s.Destination != 5 || s.Missing != 3 || s.Excess != 3 || s.Candidates != 4 || s.SourceTenants != 3 || s.DestinationTenants != 3 || s.MissingTenants != 1 || s.ExcessTenants != 1 || s.Windows != 8 {
		t.Fatal(s, err)
	}
	if discovery.Load() != 4 || queries.Load() != 32 || len(reports) != 8 {
		t.Fatal(discovery.Load(), queries.Load(), len(reports))
	}
	for i, want := range []string{"0:0", "7:9", "7:10", "8:9"} {
		if reports[2*i].Tenant != want || reports[2*i+1].Tenant != want {
			t.Fatal(reports)
		}
	}
	if d := reports[0].Before; !d.Spilled || d.Source.Unique != 2 || len(d.Gaps) != 2 || d.Missing != 1 || d.Excess != 1 || reports[3].Before.Missing != 1 || reports[5].Before.Excess != 1 || reports[7].Before.Missing != 1 || reports[7].Before.Excess != 1 {
		t.Fatal(reports)
	}
	raw, err := json.Marshal(reports)
	if err != nil || bytes.Contains(raw, []byte("sensitive")) || bytes.Contains(raw, []byte("synthetic")) || bytes.Contains(raw, []byte("127.0.0.1")) {
		t.Fatal("unredacted report")
	}
	if entries, err := os.ReadDir(c.TempDir); err != nil || len(entries) != 0 {
		t.Fatal("unexpected checkpoint or persistent spill", err)
	}
}
