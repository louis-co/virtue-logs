package app

import (
	"github.com/louis-co/open-vlogs/internal/store"
	"strings"
	"testing"
)

func TestBufferedDisclosure(t *testing.T) {
	db, err := store.Open(t.TempDir(), store.Options{Durability: "buffered", DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if a, err := New(Config{DB: db, SplunkEnableACK: true}); err == nil {
		a.Close()
		t.Fatal("offered durable HEC receipts for RAM")
	}
	a, err := New(Config{DB: db})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if _, capacity := a.cfg.Ingest.SmallCommits(); capacity != 0 {
		t.Fatal("buffered writes acquired separate commit slots")
	}
	for _, path := range []string{"/internal/rpc/insert?version=v1", "/internal/insert?version=v1", "/internal/rpc/force_flush?version=v1"} {
		request{method: "POST", path: path}.call(t, a, 404)
	}
	w := request{method: "POST", path: lineURL, body: `{"_msg":"buffer"}`}.call(t, a, 200)
	if w.Header().Get("X-Open-VLogs-Durability") != "buffered" || !strings.Contains(get(t, a, "/metrics"), "open_vlogs_storage_buffered_writes 1\n") || !strings.Contains(get(t, a, "/api/workspace"), `"Buffered":true`) {
		t.Fatal("missing disclosure")
	}
}
