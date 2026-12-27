package transform

import (
	"errors"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func TestReplace(t *testing.T) {
	f := fields{"_msg": "abc 123 abc 456 abc", "host": "web"}
	for query, want := range map[string]string{
		"replace('abc', 'x')":                                              "x 123 x 456 x",
		"replace ('abc', 'x') limit 1":                                     "x 123 abc 456 abc",
		"replace ('abc', 'x') limit 0":                                     "x 123 x 456 x",
		"replace ('abc', '$1') limit 1":                                    "$1 123 abc 456 abc",
		"replace ('', 'x')":                                                f["_msg"],
		"replace if (host:other) ('a','x')":                                f["_msg"],
		"replace_regexp if (host:web) ('([0-9]+)','x:$1') at _msg limit 1": "abc x:123 abc 456 abc",
		"replace_regexp ('(?P<n>[0-9]+)','${n}ms')":                        "abc 123ms abc 456ms abc",
		"replace_regexp ('(^| )abc','$1X')":                                " 123 456",
		"replace_regexp ('(^| )abc','${1}X')":                              "X 123 X 456 X",
		"replace_regexp ('^','x')":                                         "xabc 123 abc 456 abc",
		"replace_regexp ('','x') limit 4":                                  "xaxbxcx 123 abc 456 abc",
	} {
		if got := transformOne(t, query, f)["_msg"]; got != want {
			t.Errorf("%s got %q want %q", query, got, want)
		}
	}
	for _, query := range []string{"replace a b", "replace ('x')", "replace ('x','y') limit -1", "replace_regexp ('[','x')", "collapse_nums prettify at foo"} {
		if _, err := Compile(query, testEnv()); err == nil {
			t.Errorf("accepted %s", query)
		}
	}
	for _, query := range []string{"replace ('x','abcdefghijkl')", "replace_regexp ('(x+)', '$1$1$1')"} {
		stage, err := Compile(query, ql.Env{MaxBytes: 128})
		if err != nil {
			t.Fatal(err)
		}
		if _, err = stage.Apply([]ql.Row{{Fields: fields{"_msg": strings.Repeat("x", 64)}}}); !errors.Is(err, errBudget) {
			t.Error(err)
		}
	}
}

func TestCollapse(t *testing.T) {
	for _, tc := range []struct{ src, collapsed, pretty string }{
		{"2024-10-20T12:34:56Z request duration 1.34s", "<N>-<N>-<N>T<N>:<N>:<N>Z request duration <N>.<N>s", "<DATETIME> request duration <N>.<N>s"},
		{"2edfed59-3e98-4073-bbb2-28d321ca71a7 - [2024/12/08 15:21:02] 10.71.20.32 GET /foo 200", "<N>-<N>-<N>-<N>-<N> - [<N>/<N>/<N> <N>:<N>:<N>] <N>.<N>.<N>.<N> GET /foo <N>", "<UUID> - [<DATETIME>] <IP4> GET /foo <N>"},
		{"2026-01-02T05:06:07.555+05:30 10:11:12.3Z 12-23-2023", "<N>-<N>-<N>T<N>:<N>:<N>.<N>+<N>:<N> <N>:<N>:<N>.<N>Z <N>-<N>-<N>", "<DATETIME> <TIME>Z <DATE>"},
		{"node1 foo=123 0xdeadbeef 0xff 12µs 1ns 1h3m5s 4GB /v1/test/42", "node1 foo=<N> 0x<N> 0xff <N>µs <N>ns <N>h<N>m<N>s 4GB /v<N>/test/<N>", "node1 foo=<N> 0x<N> 0xff <N>µs <N>ns <N>h<N>m<N>s 4GB /v<N>/test/<N>"},
	} {
		f := fields{"_msg": tc.src, "other": tc.src, "k": "ok"}
		if got := transformOne(t, "collapse_nums", f)["_msg"]; got != tc.collapsed {
			t.Errorf("got %q want %q", got, tc.collapsed)
		}
		if got := transformOne(t, "collapse_nums if (k:ok) at other prettify", f)["other"]; got != tc.pretty {
			t.Errorf("got %q want %q", got, tc.pretty)
		}
		if got := transformOne(t, "collapse_nums if (k:no) prettify", f)["_msg"]; got != tc.src {
			t.Error(got)
		}
	}
}
