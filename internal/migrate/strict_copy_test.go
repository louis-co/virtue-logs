package migrate

import (
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/store"
)

func copyTarget(t *testing.T, opts store.Options, ac *app.Access) (*app.App, *store.DB) {
	t.Helper()
	opts.DisableBackground = true
	db, err := store.Open(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	a, err := app.New(app.Config{DB: db, Access: ac})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := a.Close(); err != nil {
			t.Error(err)
		}
	})
	return a, db
}

// Exercise real scoped credentials. A matching count in the visible subset
// must never be treated as proof of equality of entire tenants.
func TestStrictCopyPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, reader, writer string
		seedTarget           bool
	}{
		{"restricted", `,"filters":["app:=cart"]`, "", true},
		{"hidden-and-forced", `,"hide":["injected"]`, `,"extra_fields":{"injected":"yes"}`, false},
		{"forced-writer", "", `,"extra_fields":{"injected":"yes"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testConfig(t)
			c.SourceURL = database(t, nil).URL
			events(t, c, false, 0, 0, 1)
			reader, writer := rand.Text(), rand.Text()
			t.Setenv("OV_STRICT_TEST_READER", reader)
			t.Setenv("OV_STRICT_TEST_WRITER", writer)
			policy := `[{"token_env":"OV_STRICT_TEST_READER","read":true,"tenant":{"account_id":8,"project_id":10}` + tc.reader +
				`},{"token_env":"OV_STRICT_TEST_WRITER","write":true,"tenant":{"account_id":8,"project_id":10}` + tc.writer + `}]`
			filename := filepath.Join(t.TempDir(), "access.json")
			if err := os.WriteFile(filename, []byte(policy), 0600); err != nil {
				t.Fatal(err)
			}
			ac := new(app.Access)
			if err := ac.Load(filename); err != nil {
				t.Fatal(err)
			}
			dest, db := copyTarget(t, store.Options{}, ac)
			var posts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/insert/native" && r.ContentLength > 0 {
					posts.Add(1)
				}
				dest.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			c.DestinationURL = server.URL
			env := environment{destinationEnv + "BEARER_TOKEN": reader, destinationEnv + "WRITE_BEARER_TOKEN": writer}
			if tc.seedTarget {
				// Insert an excess row using the actual tenant credential.
				req, err := http.NewRequestWithContext(t.Context(), "POST", server.URL+"/insert/jsonline", strings.NewReader(`{"app":"other","_msg":"hidden","_time":"`+c.Start.Format(time.RFC3339Nano)+`"}`))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+writer)
				c.DestinationTenant.SetHeaders(req.Header)
				res, err := server.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				res.Body.Close()
				if res.StatusCode >= 300 || db.Status().Rows != 1 {
					t.Fatal("missing excess fixture", res.StatusCode)
				}
			}
			before := db.Status().Rows
			if tc.reader != "" {
				if _, err := Run(t.Context(), c, env.get, nil); err == nil || !strings.Contains(err.Error(), "full visibility") {
					t.Fatalf("restricted comparison accepted: %v", err)
				}
			}
			c.Write = true
			result, err := Run(t.Context(), c, env.get, nil)
			want := "full visibility"
			if tc.reader == "" {
				want = "HTTP 412"
			}
			if err == nil || !strings.Contains(err.Error(), want) || result.Acknowledged != 0 || posts.Load() != 0 || db.Status().Rows != before {
				t.Fatalf("unexpected transfer: %+v %v, writes=%d", result, err, posts.Load())
			}
		})
	}
}

func TestStrictCopyStorage(t *testing.T) {
	for _, mode := range []string{"buffered", "retention", "backfill"} {
		t.Run(mode, func(t *testing.T) {
			c := testConfig(t)
			c.Start = c.Start.Add(-48 * time.Hour)
			c.End = c.Start.Add(c.Window)
			c.SourceURL = database(t, nil).URL
			events(t, c, false, 0, 0, 1, 2, 3)
			c.RequireSourceScope = true
			opts := store.Options{}
			switch mode {
			case "buffered":
				opts.Durability = "buffered"
			case "retention":
				opts.Retention = 24 * time.Hour
			case "backfill":
				opts.MaxBackfillAge = time.Hour
			}
			rejected, db := copyTarget(t, opts, nil)
			fixed, restored := copyTarget(t, store.Options{}, nil)
			var repaired atomic.Bool
			dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if repaired.Load() {
					fixed.ServeHTTP(w, r)
					return
				}
				rejected.ServeHTTP(w, r)
			}))
			t.Cleanup(dst.Close)
			c.DestinationURL = dst.URL
			if mode == "buffered" {
				if _, err := Run(t.Context(), c, nil, nil); err == nil || !strings.Contains(err.Error(), "durability") {
					t.Fatalf("volatile read: %v", err)
				}
			}
			c.Write = true
			result, err := Run(t.Context(), c, nil, nil)
			if err == nil || result.Acknowledged != 0 || db.Status().Rows != 0 {
				t.Fatalf("false receipt: %+v %v", result, err)
			}
			if mode != "buffered" {
				data, err := os.ReadFile(c.StatePath)
				var cp checkpoint
				if err != nil || json.Unmarshal(data, &cp) != nil || cp.Pending == nil || cp.Pending.Confirmed != 0 || cp.Pending.InFlight != 2 {
					t.Fatal("invalid intent after refusal", err, cp)
				}
			}
			c.Resume = true
			relaxed := c
			relaxed.RequireSourceScope = false
			if _, err := Run(t.Context(), relaxed, nil, nil); err == nil || !strings.Contains(err.Error(), "different migration") {
				t.Fatalf("scope downgrade: %v", err)
			}
			repaired.Store(true)
			result, err = Run(t.Context(), c, nil, nil)
			if err != nil || !result.Equal() || result.Acknowledged != 5 || restored.Status().Rows != 5 || result.SourceScope != "full" || result.DestinationScope != "full" {
				t.Fatal(result, err)
			}
			result, err = Run(t.Context(), c, nil, nil)
			if err != nil || !result.Equal() || result.Acknowledged != 0 || restored.Status().Rows != 5 {
				t.Fatal("non-idempotent resume", result, err)
			}
		})
	}
}
