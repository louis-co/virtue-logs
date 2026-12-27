package logdata

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestPackedValueScratch(t *testing.T) {
	p := NewJSONPacker(JSONPackOptions{DefaultMsg: "fallback", Clock: func() time.Time { return time.Unix(1, 2) }, StreamFields: []string{"tags"}})
	line := []byte(`{"_msg":"line\n1","tags":[ "\u0061", "<&>" ]}`)
	if _, ok, err := p.Append(line); !ok || err != nil {
		t.Fatalf("first row: %v %v", ok, err)
	}
	clear(line)
	first := p.Take()
	for _, text := range []string{"new", strings.Repeat("x", 128<<10), "last"} {
		raw := []byte(`{"_msg":"` + text + `\tend","tags":["x","y"]}`)
		if _, ok, err := p.Append(raw); !ok || err != nil {
			t.Fatalf("next row: %v %v", ok, err)
		}
		clear(raw)
		if cap(p.scratch) > 64<<10 {
			t.Fatalf("retained %d temporary bytes", cap(p.scratch))
		}
	}
	if _, ok, err := p.Append([]byte(`{"_msg":"bad\x01"}`)); ok || err != nil || p.Len() != 3 {
		t.Fatalf("malformed escape published a row: %v %v %d", ok, err, p.Len())
	}
	wantTags := `["a","\u003c\u0026\u003e"]`
	row := first.Expand(Tenant{})[0]
	if row.Fields["_msg"] != "line\n1" || row.Fields["tags"] != wantTags || row.Fields["_stream"] != Stream(row.Fields, []string{"tags"}) {
		t.Fatalf("detached row changed: %+v", row)
	}
}

// Check the scanner independently of HTTP and field mapping. Every valid
// flat array must produce exactly the bytes returned by the ordinary
// UseNumber decoder and Marshal, including the spelling of its numbers.
func checkScalarArray(t testing.TB, raw []byte) {
	t.Helper()
	// Append checks the whole line before calling the scanner.
	if !utf8.Valid(raw) {
		return
	}
	var values []any
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	want := json.Valid(raw) && d.Decode(&values) == nil
	for _, item := range values {
		switch item.(type) {
		case []any, map[string]any:
			want = false
		}
	}
	s := scalarObject{src: raw}
	kind, ok := s.scalarArray()
	ok = ok && s.pos == len(raw)
	result := raw
	if ok && kind == rewriteArray {
		var err error
		result, err = normalizeScalarArray(raw)
		ok = err == nil
	}
	if ok != want {
		t.Fatalf("array %.256q accepted %t, want %t", raw, ok, want)
	}
	if !ok {
		return
	}
	ref, err := json.Marshal(values)
	if err != nil || !bytes.Equal(ref, result) {
		t.Fatalf("input %.256q: normalized %.256q, want %.256q (%v)", raw, result, ref, err)
	}
}

func checkJSONString(t testing.TB, raw []byte) {
	t.Helper()
	if !utf8.Valid(raw) {
		return
	}
	var want string
	err := json.Unmarshal(raw, &want)
	prefix := []byte("retained")
	text := appendDecodedString(prefix, raw)
	if (text == nil) != (err != nil) || err == nil && string(text) != "retained"+want {
		t.Fatalf("input %.256q: emitted %.256q, want %.256q (%v)", raw, text, want, err)
	}
}

func TestScalarArrayMutations(t *testing.T) {
	for _, s := range []string{
		`["en"]`, `["a",1.000e-9,true,false,null,"<>&"]`, `["\uD800","/","\/"]`,
		`[ "\n", 3 , -0.00 , "🙂" ]`, `[" "," ","©","🚲"]`,
	} {
		src := []byte(s)
		for i := 1; i < len(src)-1; i++ {
			for c := range 256 {
				prior := src[i]
				src[i] = byte(c)
				checkScalarArray(t, src)
				src[i] = prior
			}
		}
	}
	for c := range 256 {
		checkJSONString(t, []byte{'"', '\\', byte(c), '"'})
		checkJSONString(t, []byte{'"', '\\', 'n', byte(c), '"'})
	}
}

func FuzzPackedValue(f *testing.F) {
	for _, body := range []string{
		"", `"en"`, `1, true, null, -0.2E+30, "\n"`, `false,true,false,null`,
		` "a", "<>&", "  ", "\uD800" `, `"\\","\/","\"","\b\f\n\r\t"`,
		`90071992547409931234,1e9999, 0.00000`, `["x"]`, `{},[]`,
		`1,`, `true false`, `"\q"`, `\uD800\uDE00`, `abc\nquoted \"text\"`,
	} {
		f.Add([]byte(body))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		if len(body) > 4096 {
			t.Skip()
		}
		raw := make([]byte, len(body)+2)
		copy(raw[1:], body)
		raw[0], raw[len(raw)-1] = '[', ']'
		checkScalarArray(t, raw)
		raw[0], raw[len(raw)-1] = '"', '"'
		checkJSONString(t, raw)
	})
}
