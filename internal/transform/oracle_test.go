package transform

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// TestOracle runs a local binary supplied by the tester. It starts from an
// empty directory, sends synthetic records over HTTP and tears down the
// process on every path. There is no download or external service.
func TestOracle(t *testing.T) {
	base, client := testoracle.Start(t)
	post := func(path string, body string) []byte {
		t.Helper()
		ct := "application/x-www-form-urlencoded"
		if strings.HasPrefix(path, "/insert/") {
			ct = "application/stream+json"
		}
		res, err := client.Post(base+path, ct, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != 200 {
			t.Fatalf("%s: HTTP %d: %s", path, res.StatusCode, data)
		}
		return data
	}
	seed := fields{
		"_msg": "ip=192.0.2.4 ua=\"Linux agent\" id=42", "_time": "2026-07-14T10:02:00.123456789Z",
		"host": "web", "app": "cart", "n": "1.25", "f": "abc", "x": "100", "ip": "old", "obj.id": "42", "obj.name": "Ada",
		"j":     "{\"nested\":{\"z\":12,\"a\":\"data\"},\"tags\":[true,1,\"abc\"],\"f\":\"\",\"x\":\"after\"}",
		"sys":   "<165>1 2026-07-14T10:02:00Z edge daemon 139 id [audit@3 type=\"ok\"] done",
		"color": "\x1b[1;33myellow\x1b[0m", "ts": "1234567890.123456789", "d": "1m2.5s", "words": "one α A_b one",
		"tags": "[\"red\",\"green\"]", "codes": "[1,2,3]", "event": "2026-07-14T10:02:00+02:00",
	}
	line, err := json.Marshal(seed)
	if err != nil {
		t.Fatal(err)
	}
	post("/insert/jsonline?_stream_fields=app,host", string(line)+"\n")
	post("/internal/force_flush", "")
	query := func(q string) []fields {
		t.Helper()
		data := post("/select/logsql/query", url.Values{"query": {q}}.Encode())
		var out []fields
		d := json.NewDecoder(bytes.NewReader(data))
		for d.More() {
			var f fields
			if err := d.Decode(&f); err != nil {
				t.Fatal(err)
			}
			out = append(out, f)
		}
		return out
	}
	initial := query("*")
	if len(initial) != 1 || initial[0]["_msg"] != seed["_msg"] {
		t.Fatalf("unexpected initial rows: %v", initial)
	}
	for _, pipe := range oracleCases {
		t.Run(pipe, func(t *testing.T) {
			want := query("* | " + pipe)
			stages, err := ql.Split(pipe, '|')
			if err != nil {
				t.Fatal(err)
			}
			env := testEnv()
			rows := []ql.Row{{Fields: maps.Clone(initial[0])}}
			for _, s := range stages {
				stage, err := Compile(s, env)
				if err != nil {
					t.Fatal(err)
				}
				rows, err = stage.Apply(rows)
				if err != nil {
					t.Fatal(err)
				}
				if stage.Columns != nil {
					env.Columns = stage.Columns
				}
			}
			var got []fields
			for _, row := range rows {
				if len(row.Fields) > 0 {
					got = append(got, row.Fields)
				}
			}
			if !slices.EqualFunc(got, want, func(a, b fields) bool { return maps.Equal(a, b) }) {
				t.Errorf("got %v\nwant %v", got, want)
			}
		})
	}
}

var oracleCases = []string{
	"fields n,x,_msg | pack_json as z | fields z",
	"fields x,n | pack_json fields(n,x) as z | fields z",
	"fields x,n | pack_logfmt fields (n,x) as z | fields z",
	"fields x,n | coalesce(*) as first | fields first",
	"fields n | math n*0.1, 0.3 - 0.1, 0.1 + 0.2, round(0.35,0.1)",
	"math 1+2*3 as a, 2^3^2 as b, -2^2 as c, 2^-2 as e | fields a,b,c,e",
	"math (n+1)*2 as a, a+3 as b, b/2 as c | fields a,b,c",
	"math 7 or 0 & 1 as a, 1 xor 2 & 4 as b, 7 or 0 xor 1 as c | fields a,b,c",
	"math f+1 default 7 as a, 0/0 default x as b, missing default n as c | fields a,b,c",
	"math 1/0 as a, -1/0 as b, 0/0 as c | fields a,b,c",
	"math round(n,0.1) as a, round(5,-2) as b, round(-2.5) as c, round(1.005,0.01) as e | fields a,b,c,e",
	"math max(n,x,missing) as a, min(x,f,n) as b, abs(-x) as c | fields a,b,c",
	"math ln(exp(1)) as a, floor(n) as b, ceil(n) as c | fields a,b,c",
	"math 1MiB+2KB as a, 1h30m / 1s as b, 0xFF as c | fields a,b,c",
	"eval d / 1s seconds, seconds * 1000 millis | fields seconds,millis",
	"math _time as a, event as b, '192.0.2.4' as c | fields a,b,c",
	"fields n,x | math n+x*2, (n+x)*2, round(n,0.1)",
	"fields x | math x as 'first output', 'first output'+x as 'new-value'",
	"replace if (host:web) ('.', 'x') at _msg limit 2 | fields _msg",
	"replace_regexp ('([0-9]+)', 'n=$1') limit 2 | fields _msg",
	"replace_regexp ('(?P<n>[0-9]+)', '${n}ms' ) limit 1 | fields _msg",
	"collapse_nums | fields _msg",
	"collapse_nums prettify | fields _msg",
	"collapse_nums at event prettify | fields event",
	"collapse_nums at d | fields d",
	"split ' ' from _msg as parts | fields parts",
	"split '' from missing as parts | fields parts",
	"unpack_words from words as parts drop_duplicates | fields parts",
	"unpack_words from words | fields words",
	"json_array_concat ', ' from tags | fields tags",
	"json_array_len(tags) as size | fields size",
	"json_array_len(missing) as size | fields size",
	"unroll by (codes,tags) | fields codes,tags",
	"unroll if (host:other) (codes,tags) | fields codes,tags",
	"unroll f | fields n,f",
	"len(words) as size | fields size",
	"hash(f) as h | fields h",
	"hash(missing) as h | fields h",
	"hash(_msg) as h | fields h",
	"fields obj.*, n,f",
	"keep n,f,n",
	"drop obj.* | cp f as alpha, alpha beta | fields f,alpha,beta",
	"mv obj.* as data.*, f label | fields data.*, label, obj.*,f",
	"fields f,n | rename f n, n f",
	"fields missing | drop_empty_fields",
	"set_stream_fields if (host:web) obj.*,app | fields _stream,_stream_id",
	"set_stream_fields if (host:other) app | fields _stream,_stream_id",
	"time_add -1d5m | fields _time",
	"time_add 1h at event | fields event",
	"coalesce(missing, f, n) as first | fields first",
	"coalesce(missing) default 'backup' | fields _msg",
	"unpack_json from j | fields nested.*,tags,f,x",
	"unpack_json j fields (nested,tags,f,x) preserve_keys (nested) result_prefix p. | fields p.*",
	"unpack_json j fields (f,x,n) skip_empty_results | fields f,x,n",
	"unpack_json j fields (f,x,n) keep_original_fields | fields f,x,n",
	"unpack_logfmt | fields ip,ua,id",
	"unpack_syslog from sys result_prefix sys. | fields sys.*",
	"extract 'ip=<ip> ua=<agent> id=<id>' | fields ip,agent,id",
	"extract 'ip=<ip> ua=<plain:agent> id=<id>' | fields ip,agent,id",
	"extract_regexp 'ip=(?P<ip>([0-9]+[.]){3}[0-9]+)' | fields ip",
	"pack_json fields(app,obj.*) as out | fields out",
	"pack_logfmt fields(app,_msg,obj.*) as out | fields out",
	"format '<time:ts> | <duration_seconds:d> | <q:_msg> | <urlencode:_msg>' | fields _msg",
	"format '<hexencode:app> <hexnumencode:x> <base64encode:_msg> <uc:app>' | fields _msg",
	"decolorize color | fields color",
	"pack_json fields (app,x,n,f,_msg,obj.*) as z | fields z",
	"pack_logfmt fields (app,x,n,f,_msg,obj.*) as z | fields z",
	"fields f,n | copy * as v.* | fields v.*",
	"fields f | rename f as f",
	"fields n,x | mv * as new.* | fields new.*",
	"fields n,x | cp missing as x | fields n,x",
	"coalesce(missing,obj.*,host) as v | fields v",
	"coalesce(*) as v | fields v",
	"coalesce(f,host) default red as v | fields v",
	"fields _time,f | set_stream_fields * | fields _stream",
	"set_stream_fields f,missing,app | fields _stream,_stream_id",
	"time_add 15s at x | fields x",
	"unpack_json j fields (nested.*, tags,missing) result_prefix t. | fields t.*",
	"unpack_json j fields (nested.*, missing) | fields obj.*,nested.*,missing",
	"unpack_json j fields (x,foo.*) result_prefix q. | fields q.*",
	"unpack_json j fields (nested.z,f,x) skip_empty_results | fields f,x,nested.z",
	"unpack_logfmt from _msg fields (ip,ua,status) result_prefix t. | fields t.*",
	"extract 'ua=<ua>' | fields ua",
	"extract 'ip=<ip> ua=<ua> missing=<id>' | fields ip,ua,id",
	"extract 'ip=<ip> ua=<ua>' from _msg keep_original_fields | fields ip,ua",
	"extract_regexp 'ua=\"(?P<name>[^\"]+)\"' | fields name",
	"format '<hexnumencode:x>/<hexnumdecode:f>/<hexnumencode:n>' | fields _msg",
	"format '<q:_msg>|<q:sys>|<q:j>' | fields _msg",
	"format '<duration:n> <duration:d> <time:n> <time:ts> <duration_seconds:d>' | fields _msg",
	"unpack_words from words as w | fields w",
	"unpack_words from _msg drop_duplicates | fields _msg",
	"unpack_words from j as w | fields w",
	"unpack_words from tags as w | fields w",
	"unpack_words from codes as w | fields w",
	"unpack_words from _time as w | fields w",
	"hash(_time) as v | fields v",
	"hash(words) as v | fields v",
	"len(_time) as v | fields v",
	"json_array_concat ':' from words as v | fields v",
	"json_array_concat from codes as v | fields v",
	"unroll if (host:=web) by codes,tags | fields codes,tags",
	"unroll (words,tags) | fields words,tags",
	"replace ('','-') at f | fields f",
	"replace_regexp ('^','-') at x | fields x",
	"replace_regexp ('([a-z])', '$1-$1') at f | fields f",
	"replace_regexp ('([a-z])', '$$') at f | fields f",
	"replace_regexp ('', 'x') at f | fields f",
	"replace_regexp ('[0-9]', 'x') at _time | fields _time",
	"collapse_nums at _time prettify | fields _time",
	"fields f,x | math f default 7, x / 1s, x^2+3",
	"fields f | math '1e-2', 0xFF, 1_000, 1h30m, ceil(1.25)",
	"fields f | math '192.0.2.1' as addr | format '<ipv4:addr>' | fields _msg",
	"fields obj.id | math obj.id+2",
	"fields n | math 1 + (-2) * 3, (n+2)^2, n - (2-n)",
	"fields f | math abs(-1),ceil(-0.1), floor(-0.1), round(-0.1), round(-0.1, 1)",
	"math '192.0.2.4' as ip | format '<ipv4:ip>' | fields _msg",
}
