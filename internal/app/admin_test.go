package app

import (
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/store"
)

func TestStaleSnapshotResult(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	db, err := store.Open(t.TempDir(), store.Options{
		DisableBackground: true, Now: func() time.Time { return now }, SnapshotsMaxAge: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	server, err := New(Config{DB: db})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	request{path: lineURL, method: http.MethodPost, body: jsonEvent("synthetic")}.call(t, server, 200)
	post := func(op string, code int) []string {
		t.Helper()
		w := request{path: "/internal/partition/snapshot/" + op, method: http.MethodPost}.call(t, server, code)
		if code == 204 && w.Body.Len() != 0 {
			t.Fatal("delete returned content")
		}
		if code != 200 {
			return nil
		}
		var result []string
		if !strings.HasPrefix(w.Header().Get("Content-Type"), "application/json") || json.Unmarshal(w.Body.Bytes(), &result) != nil || result == nil {
			t.Fatal("expected JSON path array")
		}
		return result
	}
	first := post("create", 200)
	if len(first) != 1 {
		t.Fatal("missing initial snapshot")
	}
	now = now.Add(2 * time.Hour)
	second := post("create", 200)
	if len(second) != 1 {
		t.Fatal("missing second snapshot")
	}
	for _, bad := range []string{"", "-1h", "invalid"} {
		post("delete_stale?max_age="+bad, 400)
	}
	for _, zero := range []string{"0", "0s"} {
		w := request{path: "/internal/partition/snapshot/delete_stale?max_age=" + zero, method: http.MethodPost}.call(t, server, 200)
		if w.Header().Get("Content-Type") != "text/plain; charset=utf-8" || w.Body.String() != "[]" {
			t.Fatalf("zero cleanup age %q returned %q, %q", zero, w.Header().Get("Content-Type"), w.Body.String())
		}
	}
	if got := post("delete_stale?max_age=1d", 200); len(got) != 0 {
		t.Fatal("ignored explicit age limit")
	}
	if got := post("delete_stale", 200); !slices.Equal(got, first) {
		t.Fatal("wrong configured age, or deleted paths omitted")
	}
	if got := post("list", 200); !slices.Equal(got, second) {
		t.Fatal("wrong remaining paths")
	}
	if got := post("delete_stale", 200); len(got) != 0 {
		t.Fatal("unexpected repeat deletion")
	}
	post("delete?path="+url.QueryEscape(second[0]), 204)
	if got := post("list", 200); len(got) != 0 {
		t.Fatal("snapshot remains")
	}
}
