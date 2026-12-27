package predicate

import (
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestLogicalType(t *testing.T) {
	for value, want := range map[string]string{
		"0": "uint8", "255": "uint8", "256": "uint16", "65535": "uint16", "65536": "uint32",
		"4294967295": "uint32", "4294967296": "uint64", "18446744073709551615": "uint64",
		"-123": "int64", "3.14": "float64", "192.0.2.4": "ipv4", "2026-06-01T12:00:00Z": "iso8601", "foo": "string",
	} {
		row := ql.Row{Fields: map[string]string{"v": value}}
		if !mustCompile(t, "v:value_type("+want+")", ql.Env{}).Match(row) {
			t.Errorf("query for %s missed %q", want, value)
		}
		if mustCompile(t, "v:value_type(dict)", ql.Env{}).Match(row) {
			t.Errorf("logical type unexpectedly depended on physical storage")
		}
	}
	if mustCompile(t, "v:value_type(string)", ql.Env{}).Match(ql.Row{}) {
		t.Error("missing value classified as a string")
	}
}

func TestExactLargeIntegersAndTypedRanges(t *testing.T) {
	for _, tc := range []struct {
		query, v string
		want     bool
	}{
		{"x:>9007199254740992", "9007199254740993", true},
		{"x:>18446744073709551614", "18446744073709551615", true},
		{"x:range[-1,18446744073709551614]", "18446744073709551615", false},
		{"x:<-9223372036854775807", "-9223372036854775808", true},
		{"x:>18446744073709551614", "-1", false},
		{"x:>=-9223372036854775808", "18446744073709551615", true},
		{"x:>2026-06-01T12:00:00.123456788Z", "2026-06-01T12:00:00.123456789Z", true},
		{"x:<2026-06-01T12:00:00.123456789Z", "1780315200123456789", false},
		{"x:range[1MiB512KiB,2MiB)", "1536KiB", true},
		{"x:range[500ms,1.5s]", "1s400ms", true},
		{"x:range[500ms,1.5s]", "599", false},
		{"x:len_range(1_000,0x400)", strings.Repeat("界", 1000), true},
		{"x:ipv6_range(10.0.0.0/8)", "::ffff:10.1.2.3", true},
		{"x:ipv4_range(10.0.0.0/8)", "::ffff:10.1.2.3", false},
		{`x:json_array_contains_any(9007199254740993)`, `[false,9007199254740993]`, true},
		{`x:json_array_contains_any(9007199254740993)`, `[9007199254740992]`, false},
		{`x:json_array_contains_any(1)`, `[1,]`, false},
		{`x:pattern_match_full("user_id=<N>, ip=<IP4>, time=<DATETIME>")`, `user_id=123, ip=45.67.89.12, time=2025-10-20T23:32:12Z`, true},
		{`x:pattern_match_full("id=<UUID>")`, `id=2edfed59-3e98-4073-bbb2-28d321ca71a7`, true},
		{`x:pattern_match_full("item=<W>")`, `item="a \"quoted\" name"`, true},
		{`x:pattern_match_full("item=<W>")`, `item=broken phrase`, false},
		{`x:pattern_match_full("<N>_<N>")`, `12_99`, true},
	} {
		f := mustCompile(t, tc.query, ql.Env{})
		if got := f.Match(ql.Row{Fields: map[string]string{"x": tc.v}}); got != tc.want {
			t.Errorf("%q with %.100q got %v want %v", tc.query, tc.v, got, tc.want)
		}
	}
}

func TestLargeTermSets(t *testing.T) {
	terms := []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "A", "Ελλάδα"}
	for _, tc := range []struct {
		name, v string
		want    bool
	}{
		{"contains_any", "Γεια σου Ελλάδα", true},
		{"contains_any", "ABCDEFGHIGHI", false},
		{"contains_all", "Ελλάδα I H G F E D C B A", true},
		{"contains_all", "Ελλάδα I H G F E D C B AB", false},
	} {
		f := mustCompile(t, tc.name+"("+strings.Join(terms, ",")+")", ql.Env{})
		if f.Match(ql.Row{Fields: map[string]string{"_msg": tc.v}}) != tc.want {
			t.Errorf("%s %q", tc.name, tc.v)
		}
	}
}
