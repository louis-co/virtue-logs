package logdata

import (
	"bytes"
	"fmt"
	"maps"
	"strings"
	"testing"
	"unicode/utf8"
)

var sampleObjects = []string{
	`{}`,
	" \t { \"a\" : true, \"b\" : false , \"c\" : null , \"_msg\" : \"çà 🚀\" }\r\n",
	`{"id":123456789012345678901234567890,"fraction":1.234567890123456789,"n":-0,"e":1E+128,"v":-0.00e-09}`,
	`{"a":{"b":{"c":"ok"},"d":null},"a.e":true,"q":{},"blank":""}`,
	`{"a.b":1,"a":{"b":2}}`,
	`{"a":{"b":2},"a.b":null}`,
	`{"a.b":1,"a":{"b":""}}`,
	`{"a":{"b":2},"a.b":3,"a":{"c":4}}`,
	`{"a":{"b":1},"a":null,"a":{"z":2}}`,
	`{"a":"x","a":"","b":"ok","b":null,"c":1,"c":2}`,
	`{"service":"api","serv\u0069ce":"worker","_msg":"a","\u005fmsg":"b"}`,
	`{"nested":{"\u03b1":1,"α":2,"β":3},"\u006eested":null}`,
	`{"root.leaf":"first","root":{"leaf":"next"},"root\u002eleaf":""}`,
	`{"\u0061.b":"ambiguous","a":{"b":true}}`,
	`{"name":"00","minute":"07","e":"09","day":"10","code":"99","level":"1e","negative":"-1"}`,
	`{"": {"a":1},"a.b":false}`,
	`{"x":{"":1},"a":{"b":[],"c":["q",{"y":false,"z":1}]}}`,
	`{"x":{"b":2,"a":1},"a":[true,false,null,"<>&",1.234567890123456789]}`,
	`{"\u0061":"\uD83D\uDE80","b":"\/\u0000","escaped":"\uD800","c":"\t\\\n\""}`,
	`{"a":01}`, `{"a":1.}`, `{"a":+.2}`, `{"a":1e-}`, `{"a":-}`, `{"a":1 2}`, `{"a":1,}`,
	`{"a":1}[]`, `{}{}`, `{"a":2}true`, `{"a":fals}`, `{"b":true1}`, "{\"a\":1}\x00",
	"{\"b\":\"raw\tcontrol\"}", "{\"b\":\"bad\xffutf8\"}", "null", "[]", "", " ", "false",
}

// Compare both modes against the original UseNumber decoder. A caller can
// overwrite its line buffer immediately after FlattenJSON returns.
func checkFlatten(t testing.TB, raw []byte, preserve map[string]bool) {
	t.Helper()
	var want map[string]string
	var oldErr error
	if !utf8.Valid(raw) {
		oldErr = fmt.Errorf("log object contains invalid UTF-8")
	} else {
		want, oldErr = decodeJSON(raw, preserve)
	}
	for _, cache := range []*StringCache{nil, NewStringCache(500)} {
		src := bytes.Clone(raw)
		got, err := cache.FlattenJSON(src, preserve)
		clear(src)
		if (err == nil) != (oldErr == nil) || !maps.Equal(got, want) {
			t.Fatalf("input %.512q: got %v, %v; want %v, %v", raw, got, err, want, oldErr)
		}
		if err != nil && err.Error() != oldErr.Error() {
			// Map order can choose a different failing path in invalid rows.
			pathErr := func(err error) bool {
				return strings.HasPrefix(err.Error(), "ambiguous flattened field") || strings.HasPrefix(err.Error(), "nested log field")
			}
			if !pathErr(err) || !pathErr(oldErr) {
				t.Fatalf("error changed for %.512q: %v vs %v", raw, err, oldErr)
			}
		}
	}
}

func TestFlattenJSONLimits(t *testing.T) {
	for _, raw := range sampleObjects {
		checkFlatten(t, []byte(raw), nil)
		checkFlatten(t, []byte(raw), map[string]bool{"x": true, "a": true, "a.b": true})
	}
	for _, n := range []int{7, 8, 9, 63, 64, 65, 127, 128, 129, 1024} {
		nested := strings.Repeat(`{"p":`, n) + "1" + strings.Repeat("}", n)
		checkFlatten(t, []byte(nested), nil)
		// Similar prefixes and suffixes stress sibling duplicate checks.
		fields := make([]string, n)
		for i := range fields {
			fields[i] = fmt.Sprintf(`"same%04dkey":%d`, i, i)
		}
		checkFlatten(t, []byte("{"+strings.Join(fields, ",")+"}"), nil)
		checkFlatten(t, []byte("{"+strings.Join(fields, ",")+`,"same0000key":null}`), nil)
	}
	for _, n := range []int{4093, 4094, 4095, 4096, 4097} {
		checkFlatten(t, []byte(`{"p":{"`+strings.Repeat("k", n)+`":null}}`), nil)
	}
	input := []byte(`{"text":"street: café","msg":"name","int":-231.4e-10,"a":{"b":true,"c":false},"last":null}`)
	for i := range len(input) {
		checkFlatten(t, input[:i], nil)
		for _, replacement := range []byte{0, 1, '\t', '\r', '"', ':', ',', '}', '$', '\\', '+', 0x80} {
			src := bytes.Clone(input)
			src[i] = replacement
			checkFlatten(t, src, nil)
		}
	}
}

func FuzzFlattenJSON(f *testing.F) {
	for _, s := range sampleObjects {
		f.Add([]byte(s))
	}
	for _, n := range []int{127, 128, 129} {
		var buf bytes.Buffer
		buf.WriteByte('{')
		for i := 1; i < n; i++ {
			fmt.Fprintf(&buf, `"key%d":%d,`, i, i)
		}
		buf.WriteString(`"last":{}}`)
		f.Add(buf.Bytes())
	}
	f.Fuzz(func(t *testing.T, src []byte) {
		if len(src) > 256<<10 {
			t.Skip()
		}
		checkFlatten(t, src, nil)
	})
}
