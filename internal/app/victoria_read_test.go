package app

import (
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/louis-co/open-vlogs/internal/store"
)

func TestVictoriaReadRegistration(t *testing.T) {
	admin, limited := rand.Text(), rand.Text()
	access := &Access{users: []Identity{{Admin: true, token: admin}, {Read: true, token: limited}}}
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, c := range []Config{
		{VictoriaRead: true, DB: db},
		{VictoriaRead: true, Access: access},
		{VictoriaRead: true, DB: db, DisableRPCSelect: true, Access: access},
		{VictoriaRead: true, DB: db, Access: &Access{Username: "admin"}},
		{VictoriaRead: true, DB: db, Access: &Access{users: []Identity{{Read: true, token: limited}}}},
	} {
		if a, err := New(c); err == nil {
			a.Close()
			t.Fatal("accepted an invalid private read configuration")
		}
	}
	off := database(t, Config{Access: access, DisableSelect: true})
	on := database(t, Config{Access: access, VictoriaRead: true, DisableSelect: true})
	for _, op := range []string{"query", "streams", "field_names", "field_values", "stream_ids", "stream_field_names", "stream_field_values"} {
		path := "/internal/rpc/select/" + op
		x := request{method: "POST", path: path, auth: admin}
		x.call(t, off, 404)
		// Missing multipart data reaches the decoder for administrators only.
		x.call(t, on, 400)
		x.auth = limited
		x.call(t, on, 403)
		x.auth = ""
		x.call(t, on, 401)
		r := httptest.NewRequest("POST", path, nil)
		r.Header.Add("Authorization", "Bearer "+admin)
		r.Header.Add("Authorization", "Bearer "+admin)
		w := httptest.NewRecorder()
		on.ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized {
			t.Fatalf("repeated authorization: %d", w.Code)
		}
	}
	request{method: "POST", path: "/internal/rpc/select/scan", auth: admin}.call(t, on, 426)
	request{method: "POST", path: "/select/logsql/query", auth: admin}.call(t, on, 404)
}
