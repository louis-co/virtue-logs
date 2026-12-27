package transform

import (
	"encoding/json"
	"maps"
	"testing"
)

func TestFormat(t *testing.T) {
	for _, tc := range []struct{ rule, in, out string }{
		{"duration", "123456789", "123ms456µs789ns"},
		{"duration", "1234567890", "1.23456789s"},
		{"duration", "-1234000", "-1ms234µs"},
		{"duration", "0", "0"},
		{"duration", "31536000000000000", "52w1d"},
		{"duration", "999.9", "999.9"},
		{"duration_seconds", "1d2h3m4.005s", "93784.005"},
		{"duration_seconds", "10ns", "0.00000001"},
		{"duration_seconds", "not a duration", "not a duration"},
		{"time", "123.000000005", "1970-01-01T00:02:03.000000005Z"},
		{"time", "0", "1970-01-01T00:00:00Z"},
		{"time", "-1", "1969-12-31T23:59:59Z"},
		{"time", "1e9", "2001-09-09T01:46:40Z"},
		{"time", "1234567890123456789", "2009-02-13T23:31:30.123456789Z"},
		{"time", "1234567890123456.789", "2009-02-13T23:31:30.123456789Z"},
		{"time", "1234567890123.456789", "2009-02-13T23:31:30.123456789Z"},
		{"time", "1234567890.123456789", "2009-02-13T23:31:30.123456789Z"},
		{"time", "2026-01-01T00:00:00Z", "2026-01-01T00:00:00Z"},
		{"time", "9223372037", "1970-04-17T18:02:52.037Z"},
		{"ipv4", "3232235777", "192.168.1.1"},
		{"ipv4", "4294967296", "4294967296"},
		{"hexencode", "hello", "68656C6C6F"},
		{"hexdecode", "68656C6C6F", "hello"},
		{"hexdecode", "41zz41", "Az" + "zA"},
		{"hexnumencode", "65535", "000000000000FFFF"},
		{"hexnumdecode", "FFFFFFFFFFFFFFFF", "18446744073709551615"},
		{"hexnumdecode", "0xFF", "0xFF"},
		{"base64encode", "hello", "aGVsbG8="},
		{"base64decode", "aGVsbG8=", "hello"},
		{"base64decode", "aGVsbG8", "aGVsbG8"},
		{"urlencode", "1 /?+α", "1+%2F%3F%2B%CE%B1"},
		{"urldecode", "1+%2F%3F%2B%CE%B1", "1 /?+α"},
		{"urldecode", "1+%20%xy", "1  %xy"},
		{"lc", "ABCÉ", "abcé"},
		{"uc", "abcé", "ABCÉ"},
		{"q", "\"<x>'&\n", "\"\\\"\\u003cx>\\u0027&\\n\""},
	} {
		if got := formatValue(tc.rule, tc.in); got != tc.out {
			t.Errorf("%s(%q) = %q want %q", tc.rule, tc.in, got, tc.out)
		}
	}
	f := fields{"_msg": "old", "host": "foo", "port": "42"}
	for query, want := range map[string]string{
		"format 'http://<host>:<port> &lt;<uc:host>&gt;'": "http://foo:42 <FOO>",
		"format 'a<host><host>' as _msg":                  "afoofoo",
		"format 'x' keep_original_fields":                 "old",
		"format '<missing>' skip_empty_results":           "old",
		"format if (port:6000) 'x'":                       "old",
		"format if (port:42) 'x'":                         "x",
		"format 'a<q:missing>b'":                          "a\"\"b",
	} {
		if got := transformOne(t, query, f)["_msg"]; got != want {
			t.Errorf("%s: got %q want %q", query, got, want)
		}
	}
}

func TestPack(t *testing.T) {
	f := fields{"a": "value=1", "b": "x \"quote\"\n", "f": "not packed", "obj.name": "日本語", "obj.id": "7"}
	for _, tc := range []struct{ query, expected, unpack string }{
		{"pack_logfmt fields(b,a,obj.*) as packed", "a=value=1 b=\"x \\\"quote\\\"\\n\" obj.id=7 obj.name=日本語", "unpack_logfmt"},
		{"pack_json fields(b,a,obj.*) packed", "{\"a\":\"value=1\",\"b\":\"x \\\"quote\\\"\\n\",\"obj.id\":\"7\",\"obj.name\":\"日本語\"}", "unpack_json"},
	} {
		got := transformOne(t, tc.query, f)
		if got["packed"] != tc.expected {
			t.Errorf("got %q want %q", got["packed"], tc.expected)
		}
		delete(got, "packed")
		if !maps.Equal(got, f) {
			t.Fatal("pack changed input fields", got)
		}
		unpacked := transformOne(t, tc.unpack, fields{"_msg": tc.expected})
		delete(unpacked, "_msg")
		expected := maps.Clone(f)
		delete(expected, "f")
		if !maps.Equal(unpacked, expected) {
			t.Error(unpacked)
		}
	}
	got := transformOne(t, "pack_json", fields{"x": "\a\b\u0001\n\r\u007f👩🏽", "v": "\\u003c<>'"})
	var parsed fields
	if err := json.Unmarshal([]byte(got["_msg"]), &parsed); err != nil {
		t.Fatal(err, got)
	}
	if parsed["x"] != got["x"] || parsed["v"] != got["v"] {
		t.Fatal(parsed)
	}
}

func TestDecolorize(t *testing.T) {
	f := fields{"line": "\x1b[1;33mfoo\x1b[0m|\x1b[20Ayes\x1b[2K|\x1b[?25h|\\u001b[31mred"}
	if got := transformOne(t, "decolorize line", f)["line"]; got != "foo|yes||\\u001b[31mred" {
		t.Error(got)
	}
}
