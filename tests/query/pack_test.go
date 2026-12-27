package query_test

import (
	"net/url"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Only the outer response is decoded. The order and multiplicity of keys
// inside the packed string are part of the result.
func TestPacking(t *testing.T) {
	s := local(t)
	checkPacking(t, s)

	// The release retains a hidden stream label inside _stream. Open VLogs
	// deliberately redacts it there too, before packing or any user pipes.
	t.Run("redacted-stream", func(t *testing.T) {
		p := probe{endpoint: "query", query: "id:=b | pack_json fields(_stream,app,id,secret) as doc | fields id,doc",
			params: url.Values{"hidden_fields_filters": {"app", "sec*"}}}
		row := decode(t, read(t, s, p.request(t, s), 200)).(map[string]any)
		if row["doc"] != `{"id":"b","_stream":"{zone=\"eu\"}"}` {
			t.Errorf("unexpected packed stream %q", row["doc"])
		}
	})
}

func TestPackingOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	checkPacking(t, server{"VictoriaLogs", base, client})
}

func checkPacking(t *testing.T, s server) {
	s.seed(t)
	for _, tc := range []struct {
		name, query, hidden, want string
	}{
		{"sparse", "id:=g | pack_logfmt fields(id,user,trace) as doc | fields doc", "", "id=g user= trace="},
		{"unknown", "id:=g | pack_logfmt fields(user,missing,id) as doc | fields id,doc", "", "id=g user= missing="},
		{"only-missing", "id:=g | pack_logfmt fields(missing) as doc | fields doc", "", "missing="},
		{"json-sparse", "id:=g | pack_json fields(user,id,missing) as doc | fields doc", "", `{"id":"g"}`},
		{"json-order", "id:=b | pack_json fields(user,app,id) as doc | fields id,doc", "", `{"id":"b","user":"A","app":"cart"}`},
		{"logfmt-order", "id:=b | pack_logfmt fields(user,app,id) as doc | keep doc,id,app", "", "id=b app=cart user=A"},
		{"reproject", "id:=b | pack_json fields(user,app,id) as doc | fields id,doc | fields doc", "", `{"user":"A","app":"cart","id":"b"}`},
		{"delete-later", "id:=b | pack_logfmt fields(user,app,id) as doc | delete id | fields id,doc", "", "user=A app=cart id=b"},
		{"delete-before", "id:=g | delete us* | pack_logfmt fields(user,app,id,missing) as doc | fields doc,id", "", "id=g app=cart missing="},
		{"delete-prefix", "id:=g | delete extra.* | pack_logfmt fields(user,id,extra.*,app,missing) as doc | fields doc", "", "user= id=g app=cart missing="},
		{"drop-empty", "id:=g | drop_empty_fields | pack_logfmt fields(user,app,id,missing) as doc | fields doc,id", "", "id=g app=cart"},
		{"input-order", "id:=b | fields app,user,id | pack_json fields(user,app,id) as doc | fields id,doc", "", `{"app":"cart","user":"A","id":"b"}`},
		{"duplicate", "id:=b | pack_json fields(user,app,id,user) as doc | fields id,doc", "", `{"id":"b","user":"A","user":"A","app":"cart"}`},
		{"overlap", "id:=b | pack_logfmt fields(user,id,u*,us*) as doc | fields doc", "", "id=b user=A user=A user=A"},
		{"prefix", "id:=b | pack_json fields(user,app,id,extra.*) as doc | fields id,doc", "", `{"app":"cart","extra.flag":"blue","id":"b","user":"A"}`},
		{"wildcard-output", "id:=b | pack_json fields(user,app,id) as doc | fields i*,doc", "", `{"app":"cart","id":"b","user":"A"}`},
		{"star", "id:=g | fields user,app,id | pack_logfmt fields(user,*,app,*) as doc | fields id,doc", "", "user= app=cart id=g"},
		{"delete-star", "id:=b | fields user,secret,id | delete sec* | pack_logfmt fields(*) as doc | fields doc", "", "user=A id=b"},
		{"minus-literal", "id:=b | pack_logfmt fields(id,-secret) as doc | fields doc", "", "id=b -secret="},
		{"hidden-exact", "id:=g | pack_logfmt fields(secret,id,user,trace,missing) as doc | fields doc", "secret", "id=g user= trace= missing="},
		{"hidden-unknown", "id:=g | pack_logfmt fields(id,user,missing) as doc | fields doc", "missing", "id=g user="},
		{"hidden-json", "id:=b | pack_json fields(user,secret,id,app) as doc | fields id,doc", "sec*", `{"id":"b","user":"A","app":"cart"}`},
		{"hidden-all-selected", "id:=b | pack_json fields(secret) as doc | fields doc", "secret", "{}"},
		{"hidden-whole-prefix", "id:=g | pack_logfmt fields(user,id,sec*,app,missing) as doc | fields doc", "sec*", "user= id=g app=cart missing="},
		{"hidden-under-prefix", "id:=b | pack_logfmt fields(user,id,sec*) as doc | fields doc", "secret", "id=b user=A"},
		{"hidden-projected", "id:=b | fields user,secret,id | pack_logfmt fields(*) as doc | fields doc", "secret", "user=A secret= id=b"},
		{"hidden-with-sort", "id:=g | pack_logfmt fields(secret,id,user,trace) as doc | sort by (id) | fields id,doc", "secret", "id=g user= trace="},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := probe{endpoint: "query", query: tc.query}
			if tc.hidden != "" {
				p.params = url.Values{"hidden_fields_filters": {tc.hidden}}
			}
			row := decode(t, read(t, s, p.request(t, s), 200)).(map[string]any)
			if row["doc"] != tc.want {
				t.Errorf("%s %s got %q, want %q", s.label, tc.query, row["doc"], tc.want)
			}
		})
	}
	for _, tc := range []struct{ name, query, want string }{
		{"sort-before", "id:in(b,g) | sort by (id) | pack_logfmt fields(user,app,id) as doc | fields id,doc",
			`{"doc":"id=b user=A app=cart","id":"b"}
{"doc":"id=g user= app=cart","id":"g"}`},
		{"sort-after", "id:in(b,g) | pack_logfmt fields(id,user,trace) as doc | fields id,doc | sort by (id)",
			`{"doc":"id=b user=A trace=z1","id":"b"}
{"doc":"id=g user= trace=","id":"g"}`},
		{"project-drop", "id:in(b,g) | fields user,id,app | drop_empty_fields | pack_logfmt as doc | fields id,doc | sort by (id)",
			`{"doc":"user=A id=b app=cart","id":"b"}
{"doc":"id=g app=cart","id":"g"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := probe{endpoint: "query", query: tc.query, ordered: true}
			if got := p.observe(t, s); got != "application/stream+json "+tc.want {
				t.Errorf("%s %s got %s, want %s", s.label, tc.query, got, tc.want)
			}
		})
	}
	t.Run("tenant", func(t *testing.T) {
		p := probe{endpoint: "query", query: "id:in(p,q) | pack_logfmt fields(id,user,secret) as doc | fields doc"}
		if got := read(t, s, p.request(t, s), 200); len(got) != 0 {
			t.Fatal("packed rows crossed account or project boundary")
		}
	})
	for _, pipe := range []string{
		"pack_json fields(id,!secret)", "pack_logfmt fields(*,-*)",
		"pack_json fields(user**)", "pack_logfmt fields(us*er)",
		"pack_logfmt fields(*) except (secret)", "pack_json exclude (secret)",
	} {
		t.Run("reject/"+pipe, func(t *testing.T) {
			p := probe{endpoint: "query", query: "id:=b | " + pipe}
			if len(read(t, s, p.request(t, s), 400)) == 0 {
				t.Fatal("missing parse diagnostic")
			}
		})
	}
}
