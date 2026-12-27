package app

import (
	"context"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"strings"
	"testing"
)

func TestHECRequiresDurableLocalStorage(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, c := range []Config{
		{DisableInsert: true},
		{Ingest: &ingest.Server{Write: func(context.Context, logdata.Tenant, []logdata.Row) error { return nil }}},
		{SplunkAckMaxPending: -1}, {SplunkAckTTL: -1},
	} {
		c.DB, c.SplunkEnableACK = db, true
		if a, err := New(c); err == nil {
			a.Close()
			t.Fatal("unexpected success")
		}
	}
	a := database(t, Config{SplunkEnableACK: true, SplunkAckMaxPending: 1})
	req := request{method: "POST", path: "/services/collector/event", headers: map[string]string{"X-Splunk-Request-Channel": "9152467c-74c9-4185-aba6-57d405b25ed3"}, body: `{"event":"valid"}{"event":"too old","time":978307200}`}
	if w := req.call(t, a, 503); strings.Contains(w.Body.String(), "ackId") || get(t, a, queryURL+"*") != "" {
		t.Fatal("rejected events received an ACK or were stored")
	}
	req.body = `{"event":"committed"}`
	if w := req.call(t, a, 200); !strings.Contains(w.Body.String(), "ackId") || !strings.Contains(get(t, a, queryURL+"*"), "committed") {
		t.Fatal(w.Body.String())
	}
}
