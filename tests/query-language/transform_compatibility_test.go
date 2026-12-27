package language_test

import (
	"net/url"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Run the same HTTP requests with pinned answers even without a release
// binary. Packed strings, missing keys and duplicate rows are significant.
func TestTransformCompatibility(t *testing.T) {
	s := local(t)
	s.seed(t)
	checkTransforms(t, s)
}

func TestTransformCompatibilityOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	ref := backend{name: "VictoriaLogs", base: base, client: client}
	s := local(t)
	for _, b := range []backend{ref, s} {
		b.seed(t)
	}
	checkTransforms(t, ref, s)
}

func checkTransforms(t *testing.T, servers ...backend) {
	t.Helper()
	for _, tc := range []struct{ name, query, want string }{
		{"form-encoding", `id:=b | format 'a~b / +ü' as raw | format '<urlencode:raw>' as wire | format '<urldecode:wire>' as decoded | fields wire,decoded`, `{"decoded":"a~b / +ü","wire":"a%7Eb+%2F+%2B%C3%BC"}`},
		{"repeated-capture", `id:=b | extract '<word> <word>' keep_original_fields | fields word`, `{"word":"attempt"}`},
		{"incomplete-capture", `id:=b | extract '<user> <user> end' skip_empty_results | fields user`, `{"user":"A"}`},
		{"repeated-regexp", `id:=b | extract_regexp '(?P<word>begin) (?P<word>attempt)' keep_original_fields | fields word`, `{"word":"attempt"}`},
		{"optional-regexp", `id:=b | extract_regexp '(?P<user>begin)|(?P<user>retry)' skip_empty_results | fields user`, `{"user":"A"}`},
		{"named-underscore", `id:=b | extract '<_> <plain:_>' | format '<uc:_>' as label | fields label`, `{"label":"ATTEMPT"}`},
		{"ordered-json", `id:=b | pack_json fields(user,app,id) as doc | fields doc`, `{"doc":"{\"user\":\"A\",\"app\":\"cart\",\"id\":\"b\"}"}`},
		{"ordered-logfmt", `id:=b | pack_logfmt fields(user,app,id) as line | fields line`, `{"line":"user=A app=cart id=b"}`},
		{"sparse-logfmt", `id:in(b,g) | sort by (id) | fields id,user,trace | pack_logfmt as line | fields line`, "{\"line\":\"id=b user=A trace=z1\"}\n{\"line\":\"id=g user= trace=\"}"},
		{"sparse-json", `id:=g | fields id,user,trace | pack_json as doc | fields doc`, `{"doc":"{\"id\":\"g\"}"}`},
		{"drop-empty", `id:=g | fields id,user,trace | drop_empty_fields | pack_logfmt as line | fields line`, `{"line":"id=g"}`},
		{"sparse-rename", `id:=g | fields id,user,trace | rename user as actor | delete trace | pack_logfmt as line | fields line`, `{"line":"id=g actor="}`},
		{"copy-coalesce", `id:=b | fields user,app,id | copy * as old.* | coalesce(old.*) as chosen | fields chosen`, `{"chosen":"A"}`},
		{"rename-pack", `id:=b | fields user,app,id | mv * as old.* | pack_logfmt as line | fields line`, `{"line":"old.user=A old.app=cart old.id=b"}`},
		{"chained-mappings", `id:=b | fields id,app | rename id as z, app as id | pack_logfmt as line | fields line`, `{"line":"z=b id=cart"}`},
		{"extract-pack", `id:=b | fields id,_msg | extract '<verb> <action>' | pack_logfmt fields (action,verb,id) as line | fields line`, `{"line":"id=b verb=begin action=attempt"}`},
		{"format-pack", `id:=b | fields id,app | format '<uc:app>' as service | format '<id>' as alias | pack_logfmt as line | fields line`, `{"line":"id=b app=cart service=CART alias=b"}`},
		{"logfmt-escapes", `id:=b | format "O'Reilly &lt;warn>" as note | pack_logfmt fields(note) as line | unpack_logfmt from line result_prefix parsed. | fields line,parsed.note`, `{"line":"note=\"O\\u0027Reilly \\u003cwarn\u003e\"","parsed.note":"O'Reilly \u003cwarn\u003e"}`},
		{"nested-json", `id:=b | format '{"event":{"ctx":{"answer":42}}}' as raw | unpack_json from raw preserve_keys (event.ctx) | unpack_json from event.ctx result_prefix ctx. | fields ctx.answer`, `{"ctx.answer":"42"}`},
		{"conditional-array", `id:in(b,c) | unpack_json if (level:=error) from payload fields (code) result_prefix p. | filter p.code:=500 | unroll tags | sort by (tags) | fields id,p.code,tags`, `{"id":"c","p.code":"500","tags":"green"}
{"id":"c","p.code":"500","tags":"red"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			i := item{endpoint: "query", query: tc.query, ordered: true}
			for _, b := range servers {
				if got := i.result(t, b); got != tc.want {
					t.Errorf("%s %s\ngot %s\nwant %s", b.name, tc.query, got, tc.want)
				}
			}
		})
	}
	t.Run("hidden-fields", func(t *testing.T) {
		i := item{endpoint: "query", query: "id:=b | fields id,secret | copy * as old.* | pack_logfmt fields(old.*) as line | fields line", params: url.Values{"hidden_fields_filters": {"secret"}}}
		for _, b := range servers {
			if got := i.result(t, b); got != `{"line":"old.id=b old.secret="}` {
				t.Errorf("%s unexpected redacted row %s", b.name, got)
			}
		}
	})
	t.Run("hidden-source", func(t *testing.T) {
		i := item{endpoint: "query", query: "id:=b | pack_logfmt fields(id,secret) as line | fields line", params: url.Values{"hidden_fields_filters": {"secret"}}}
		for _, b := range servers {
			if got := i.result(t, b); got != `{"line":"id=b"}` {
				t.Errorf("%s unexpected packed source %s", b.name, got)
			}
		}
	})
	for _, pipe := range []string{
		`extract '<app*>'`, `format '<q:extra.*>'`, `unpack_json from payload preserve_keys (obj*)`,
		`unpack_json from payload preserve_keys ("*")`, `pack_csv fields (app,id)`, `unpack_csv`,
	} {
		t.Run("reject/"+pipe, func(t *testing.T) {
			i := item{endpoint: "query", query: "id:=b | " + pipe, invalid: true}
			for _, b := range servers {
				i.read(t, b)
			}
		})
	}
	for _, tc := range []struct{ name, query, want string }{
		{"delete-order", "id:=b | fields user,app,id | delete app", "id,user\nb,A\n"},
		{"after-format", "id:=b | fields user,app,id | format \"xyz\" as dummy", "app,dummy,id,user\ncart,xyz,b,A\n"},
		{"overwrite", "id:=b | fields user,app,id | format \"xyz\" as app", "app,id,user\nxyz,b,A\n"},
		{"moved", "id:=b | fields user,app,id | rename app as cat", "cat,id,user\ncart,b,A\n"},
		{"copy-sort", "id:=b | fields user,app,id | copy user as name | sort by (app)", "app,id,name,user\ncart,b,A,A\n"},
		{"wildcard-sort", "id:=b | fields user,app,id | fields us*,id", "id,user\nb,A\n"},
		{"sparse-delete", "id:=g | fields user,trace,id | delete trace", "id,user\ng,\n"},
		{"group", "id:=b | stats by (user,app) count() as id", "user,app,id\nA,cart,1\n"},
		{"group-sort", "id:=b | stats by (user,app) count() as id | sort by (app)", "app,user,id\ncart,A,1\n"},
		{"explicit-keep", "id:=b | keep user,app,id", "user,app,id\nA,cart,b\n"},
		{"no-rows", "id:=none | fields user,app,id | delete app", ""},
		{"empty-fixed", "id:=none | fields user,app,id", "user,app,id\n"},
		{"sorted-fixed", "id:=b | fields user,app,id | sort by (id) | limit 1", "id,user,app\nb,A,cart\n"},
		{"sort-rank", "id:=b | fields user,app,id | sort by (app) rank as rn", "rn,app,user,id\n1,cart,A,b\n"},
		{"sorted-missing", "id:=b | fields user,app,id | sort by (missing,app)", "missing,app,user,id\n,cart,A,b\n"},
		{"sorted-packed", "id:=b | fields user,app,id | sort by (app) | pack_logfmt as ln | fields ln", "ln\napp=cart user=A id=b\n"},
		{"sort-twice", "id:=b | fields user,app,id | sort by (app) | sort by (id)", "id,app,user\nb,cart,A\n"},
		{"reprojected", "id:=b | fields user,app,id | format \"xyz\" as z | fields z,user,app,id", "z,user,app,id\nxyz,A,cart,b\n"},
		{"first", "id:=b | fields user,app,id | first 1 by (user)", "app,id,user\ncart,b,A\n"},
		{"top", "id:=b | fields user,app,id | top 3 by (user,app)", "app,hits,user\ncart,1,A\n"},
		{"conditional", "id:=b | fields user,app,id | format if(id:=never) \"abc\" as z", "app,id,user\ncart,b,A\n"},
		{"rename", "id:=b | fields user,app,id | rename user as name", "app,id,name\ncart,b,A\n"},
		{"delete", "id:=b | fields app,user,id | del user", "app,id\ncart,b\n"},
		{"wildcard", "id:=b | fields app,id | mv * as new.*", "new.app,new.id\ncart,b\n"},
		{"drop-empty", "id:=g | fields user,id,trace | drop_empty_fields", "id\ng\n"},
		{"missing", "id:=g | fields user,id,trace", "user,id,trace\n,g,\n"},
		{"multiline", "id:=h | copy _msg as text | fields id,text", "id,text\nh,\"bad, \"\"quote\"\"\ncontrol\"\n"},
	} {
		t.Run("csv/"+tc.name, func(t *testing.T) {
			v := url.Values{"query": {tc.query}, "start": {start}, "end": {end}, "format": {"csv"}}
			for _, b := range servers {
				status, media, data := b.request(t, "/select/logsql/query", "application/x-www-form-urlencoded", []byte(v.Encode()))
				if status != 200 || media != "text/csv" || string(data) != tc.want {
					t.Errorf("%s %s: HTTP %d %s %q want %q", b.name, tc.query, status, media, data, tc.want)
				}
			}
		})
	}
}
