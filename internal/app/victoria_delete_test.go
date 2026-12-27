package app

import (
	"crypto/rand"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/louis-co/open-vlogs/internal/cluster"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestVictoriaDeleteRegistration(t *testing.T) {
	admin, reader, key := rand.Text(), rand.Text(), rand.Text()
	access := &Access{users: []Identity{{Admin: true, token: admin}, {Read: true, token: reader}}}
	db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, c := range []Config{
		{DB: db, Access: access},
		{EnableRPCDelete: true, Access: access},
		{DB: db, EnableRPCDelete: true},
		{DB: db, EnableRPCDelete: true, Access: &Access{Username: "admin"}},
		{DB: db, EnableRPCDelete: true, Access: &Access{Username: "admin", users: access.users}},
		{DB: db, EnableRPCDelete: true, Access: &Access{Password: rand.Text(), users: access.users}},
		{DB: db, EnableRPCDelete: true, Access: &Access{users: []Identity{{Read: true, token: reader}}}},
		{DB: db, EnableRPCDelete: true, Access: access, Cluster: &cluster.Client{}},
		{DB: db, EnableRPCDelete: true, Access: access, Search: &search.Server{Source: &cluster.Client{}}},
	} {
		c.VictoriaDelete = true
		if a, err := New(c); err == nil {
			a.Close()
			t.Fatal("accepted invalid private deletion configuration")
		}
	}
	const path = "/internal/rpc/delete/run_task"
	off := database(t, Config{Access: access})
	native := database(t, Config{Access: access, EnableRPCDelete: true})
	on := database(t, Config{Access: access, EnableRPCDelete: true, VictoriaDelete: true, DisableRPCSelect: true, DisableRPCInsert: true})
	// A malformed multipart reaches this decoder only on explicit opt-in
	// with one current storage administrator identity.
	x := request{method: "POST", path: path, auth: admin, body: "invalid", headers: map[string]string{"Content-Type": "multipart/form-data; boundary=invalid"}}
	x.call(t, off, 404)
	x.call(t, native, 426)
	x.call(t, on, 400)
	x.auth = reader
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
	keyed := database(t, Config{Access: &Access{users: access.users, EndpointKeys: map[string]string{path: key}}, EnableRPCDelete: true, VictoriaDelete: true})
	x.headers["X-Auth-Key"] = key
	x.call(t, keyed, 403)
	x.auth = reader
	x.call(t, keyed, 403)
	request{method: "POST", path: "/delete/run_task", auth: admin}.call(t, on, 404)
}
