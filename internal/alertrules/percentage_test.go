package alertrules

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

const percentageExpr = `* | stats by (service) count() if (level:=error) failed, count() total | math (failed / total) * 100 as failed_percentage | filter failed_percentage:>10 | fields service, failed_percentage`

func testSearch(t *testing.T, now time.Time) (*search.Server, *ingest.Server) {
	t.Helper()
	clock := func() time.Time { return now }
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	return &search.Server{Source: db, Now: clock}, &ingest.Server{Write: db.Write, Now: clock}
}

func addEvents(t *testing.T, s *ingest.Server, tenant logdata.Tenant, when time.Time, service string, levels ...string) {
	t.Helper()
	batch := s.NewBatch(t.Context(), "test", tenant, ingest.Options{StreamFields: []string{"service"}})
	for _, level := range levels {
		if err := batch.Add(ingest.Record{Timestamp: when.UnixNano(), Fields: map[string]string{"_msg": "synthetic event", "level": level, "service": service}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Flush(); err != nil {
		t.Fatal(err)
	}
}

// The official vlogs failed-percentage pattern computes two intermediate
// counters. Only the final math expression should become an alert sample.
func TestPercentageStatsProjection(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	srv, in := testSearch(t, now)
	addEvents(t, in, logdata.Tenant{}, now.Add(-time.Minute), "cart", "info", "info", "error", "info")
	addEvents(t, in, logdata.Tenant{}, now.Add(-time.Minute), "mail", "info")
	mux := http.NewServeMux()
	srv.Register(mux)
	body := url.Values{"query": {percentageExpr}, "start": {"-5m"}, "time": {now.Format(time.RFC3339)}}
	req := httptest.NewRequest("POST", "/select/logsql/stats_query", strings.NewReader(body.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, req)
	var reply struct {
		Data struct {
			Result []struct {
				Metric map[string]string
				Value  []any
			}
		}
	}
	if rr.Code != 200 || json.Unmarshal(rr.Body.Bytes(), &reply) != nil || len(reply.Data.Result) != 1 {
		t.Fatalf("expected a single percentage: %d %s", rr.Code, rr.Body.String())
	}
	metric := reply.Data.Result[0]
	if metric.Metric["__name__"] != "failed_percentage" || metric.Metric["service"] != "cart" || len(metric.Value) != 2 || metric.Value[1] != "25" {
		t.Fatalf("unexpected percentage result: %s", rr.Body.String())
	}
}
