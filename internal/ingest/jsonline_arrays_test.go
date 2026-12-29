package ingest

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestPackedJSONJetstream(t *testing.T) {
	bodies, total := jetstreamRequests(t)
	count := 0
	for i, body := range bodies {
		n := bytes.Count(body, []byte{'\n'})
		if len(body) != 0 && body[len(body)-1] != '\n' {
			n++
		}
		c := packingTest{body: body, query: strings.TrimPrefix(jetstreamInsert, "/insert/jsonline")}
		var want []int
		if n > 1 {
			want = []int{n}
		}
		got := c.compare(t, want...)
		if got.metrics.Invalid != 0 || got.metrics.Ingested != uint64(n) {
			t.Fatalf("batch %d: %+v", i, got.metrics)
		}
		for _, r := range got.writes[0] {
			langs := r.Fields["commit.record.langs"]
			if (langs != "" && langs != `["en"]`) || r.Fields["_msg"] != missingMessage || r.Fields["time_us"] != "" {
				t.Fatalf("changed jetstream fields: %v", r.Fields)
			}
		}
		count += n
	}
	if count != total {
		t.Fatalf("handled %d, expected %d", count, total)
	}
}

func TestPackedJSONArrayRoles(t *testing.T) {
	inputs := []string{
		`{"time_us":1704153600000123,"kind":"commit","commit":{"collection":"post","operation":"create","record":{"langs":["en"],"text":"hello"}}}`,
		`{"time_us":1704153600010123,"kind":"commit","commit":{"collection":"follow","operation":"delete"}}`,
		`{"time_us":1704153600020123,"kind":"commit","commit":{"collection":"like","operation":"create","record":{"subject":{"cid":"c","uri":"at://subject"}}}}`,
		`{"time_us":1704153600030123,"kind":"commit","commit":{"collection":"post","operation":"update","record":{"langs":["fr","en"],"text":"quoted \"message\"\nupdated"}}}`,
		`{"_msg":"line\nbreak"}`, `{"_msg":"\ud800","api":"\u2603"}`,
		`{"a":[{"x":1,"x":2}]}`, `{"a":[123,[false],{"b":3}]}`,
		`{"a":[1,2],"b":"new"}`,
		`{"a":[1,-0,900719925474099312345,1.230e+004,null,false,true,"A","🤌"],"api":"hello"}`,
		`{"a":[ 1, -0, 900719925474099312345, 1.230e+004, null, false, true, "A", "🤌" ],"api":"hello"}`,
		`{"a":[null,"\u003c&>\u2028\u2029","\/","\\","\"","\t","\b","\u0000","\uD83D\uDE80","\uD800"],"api":"x\u0000y"}`,
		`{"a":["<>&","  ","🚲"],"api":"\u005bnot an array]"}`,
		`{"a":[ ],"api":"comma,quote\"slash\\line\nend"}`,
		`{"a":[],"b":0.00,"api":"[\"json\"]"}`,
		`{"b":"q\u0075oted","api":"\f\r\n\t\b\u001b[0m","time_us":"1704153600000\u0031\u0032\u0033"}`,
		`{"a":"scalar","api":["\udc00","slash/","\"","back\\slash",false],"c":["z"]}`,
	}
	for _, query := range []string{
		strings.TrimPrefix(jetstreamInsert, "/insert/jsonline"),
		"?_stream_fields=a,api,b,c,commit.record.langs&_time_field=time_us",
		"?_msg_field=a&_stream_fields=a,api&_time_field=time_us",
		"?_msg_field=commit.record.langs&_stream_fields=kind,commit.record.text&_time_field=time_us",
	} {
		c := packingTest{body: []byte(strings.Join(inputs, "\n")), query: query}
		got := c.compare(t, len(inputs))
		if got.metrics.Invalid != 0 {
			t.Fatal(got.metrics)
		}
	}
}

func TestPackedJSONArrayBoundaryInputs(t *testing.T) {
	const good = "{\"a\":[\"saved\"],\"ts\":1704153600000123}\n"
	for _, value := range []string{
		`[`, `[1`, `["text"`, `[1,]`, `[,]`, `[,1]`, `[true false]`, `[nulltrue]`, `[0x1]`,
		`[+1]`, `[-]`, `[01]`, `[0.]`, `[1e-]`, `[1. 2]`, `["\x01"]`, `["\u00z0"]`,
		`["\q"]`, `["first", "second", ]`, `["abc\"]`, `[0][1]`, `false[]`, `["n""x"]`,
		"[\x00]", "[\"bad\xff\"]", "[\"bad\tcontrol\"]", `"\u00G0"`, `"unfinished\`,
	} {
		c := packingTest{body: []byte(good + `{"a":` + value + "}\n" + good), query: "?_time_field=ts&_stream_fields=a"}
		got := c.compare(t, 2)
		if got.metrics.Invalid != 1 {
			t.Fatalf("bad value %q accepted", value)
		}
	}
	for _, line := range []string{
		`{"a":[1],"a":[2]}`, `{"a":["x"],"\u0061":[] }`,
		`{"a":[false],"a":null}`, `{"a":{"v":[]},"a":[]}`,
		`{"a":[],"_stream_id":"ignore"}`,
	} {
		c := packingTest{body: []byte(good + line + "\n" + good)}
		if got := c.compare(t); got.metrics.Ingested != 3 {
			t.Fatalf("bad fallback for %q: %+v", line, got.metrics)
		}
	}
	for _, line := range []string{`{"a.b":[],"a":{"b":["x"]}}`, `{"ts":[1,2]}`} {
		c := packingTest{body: []byte(good + line + "\n" + good), query: "?_time_field=ts"}
		if got := c.compare(t, 2); got.metrics.Invalid != 1 {
			t.Fatalf("expected rejection for %q", line)
		}
	}
}

func TestPackedJSONArrayLarge(t *testing.T) {
	// HTML escaping expands each '<' to six bytes when the decoder
	// re-encodes an array. Observe the expanded row and flush limits.
	good := `{"a":["` + strings.Repeat("<", 24<<10) + `"]}` + "\n"
	tooBig := `{"a":["` + strings.Repeat("<", 350<<10) + `"]}` + "\n"
	c := packingTest{body: []byte(strings.Repeat(good, 30) + tooBig + good), configure: func(s *Server, _ *http.Request) { s.MaxLineBytes = 1 << 20 }}
	got := c.compare(t, 29, 2)
	if got.metrics.Invalid != 1 || got.metrics.Ingested != 31 {
		t.Fatal(got.metrics)
	}
}

func TestPackedJSONArrayVariations(t *testing.T) {
	rng := rand.New(rand.NewPCG(387, 2))
	values := []string{`null`, `true`, `false`, `-0`, `0e+10`, `9999999999999999999999`, `1.2300e-99`, `"a"`, `"🌱"`, `"hello"`, `"𐀀"`, `"<>&"`, `"\u00ff"`, `"\uD800"`, `"\b\f\n\r\t"`, `"\/"`, `"\\\""`, `""`}
	var buf bytes.Buffer
	for i := range 2109 {
		fmt.Fprintf(&buf, `{"n":%d,"attrs":{"value":[`, i)
		for j := range rng.IntN(15) {
			if j != 0 {
				buf.WriteString([]string{",", ", ", ",\t"}[rng.IntN(3)])
			}
			buf.WriteString(values[rng.IntN(len(values))])
		}
		buf.WriteString(`]},"group":"test"}` + "\n")
	}
	c := packingTest{body: buf.Bytes(), query: "?_stream_fields=attrs.value,group"}
	got := c.compare(t, 1024, 1024, 61)
	if got.metrics.Invalid != 0 {
		t.Fatal(got.metrics)
	}
	for _, batch := range got.writes {
		for _, row := range batch {
			if _, err := logdata.ParseStream(row.Fields["_stream"]); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestPackedNestedArrayIsolation(t *testing.T) {
	const good = "{\"_msg\":\"keep\"}\n"
	const nested = "{\"a\":[0,{\"z\":1e9999,\"a\":[true,\"\\u003c\"]}],\"b\":[[1]],\"c\":[ \"x\" ]}\n"
	for _, offset := range []int{0, 500, 1023} {
		body := strings.Repeat(good, offset) + nested + strings.Repeat(good, 1023-offset)
		c := packingTest{body: []byte(body), query: "?_stream_fields=a,b"}
		c.compare(t, 1024)
	}
	for _, bad := range []string{
		"[{},]", "[{},[1,]]", "[{},true]false", "[{\"x\":01}]", strings.Repeat("[", 10000) + strings.Repeat("]", 10000),
	} {
		c := packingTest{body: []byte(good + "{\"a\":" + bad + "}\n" + good)}
		if got := c.compare(t, 2); got.metrics.Invalid != 1 {
			t.Fatal(got.metrics)
		}
	}
}
