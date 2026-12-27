package app

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/translate"
)

func TestTranslationPreview(t *testing.T) {
	access := &Access{users: []Identity{{token: "read", Read: true}, {token: "write", Write: true}}}
	a := database(t, Config{Access: access})
	r := request{path: "/api/query/translate", method: "POST", body: `{"language":"sql","input":"SELECT * FROM logs WHERE level = 'error'"}`}
	r.call(t, a, 401)
	r.auth = "write"
	r.call(t, a, 403)
	r.auth = "read"
	w := r.call(t, a, 200)
	var out translate.Result
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || !strings.Contains(out.Query, `level:="error"`) || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal(w.Body.String(), err)
	}
	disabled := database(t, Config{DisableSelect: true})
	r.call(t, disabled, 404)
	tiny := database(t, Config{Search: &search.Server{MaxQueryLen: 3}})
	r.call(t, tiny, 400)
	for _, v := range []string{
		r.body + "{}", `{"language":"logql","input":"{bad"}`,
		`{"language":"sql","input":"SELECT * FROM logs","execute":true}`,
		`{"language":"sql","input":"SELECT * FROM logs JOIN users"}`,
		`{"language":"sql","input":"` + strings.Repeat("x", 33000) + `"}`,
	} {
		r.body = v
		w := r.call(t, a, 400)
		if json.Valid(w.Body.Bytes()) {
			t.Error("unexpected partial query", w.Body.String())
		}
	}
	r.body = strings.Repeat(" ", 257<<10)
	r.call(t, a, 413)
	if n := a.cfg.Search.Requests.Load(); n != 0 {
		t.Errorf("ran %d queries when previewing translations", n)
	}
}
