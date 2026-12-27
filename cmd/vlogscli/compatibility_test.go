package main

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestFileCredentials(t *testing.T) {
	t.Chdir(t.TempDir())
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer synthetic-value" {
			t.Error("missing bearer authentication")
		}
		http.Error(w, "echo synthetic-value", http.StatusBadRequest)
	}))
	defer ts.Close()
	env := environment{"VLOGSCLI_URL": ts.URL}
	for _, data := range []string{"synthetic-value\r\n", "", "synthetic-value\nextra", strings.Repeat("x", 65537)} {
		if err := os.WriteFile("fixture", []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		code, out, diag := invoke(t, env, "", "-bearerToken=file://./fixture", "*")
		want := 2
		if data == "synthetic-value\r\n" {
			want = 1
			if !strings.Contains(diag, "[redacted]") {
				t.Error("missing redaction")
			}
		}
		if code != want || out != "" || strings.Contains(diag, "synthetic-value") || strings.Contains(diag, "fixture") {
			t.Errorf("unexpected exit %d or credential disclosure", code)
		}
	}
	for _, ref := range []string{"file://host/fixture", "file://./missing", "file://./", "file://"} {
		code, _, diag := invoke(t, env, "", "-bearerToken="+ref, "*")
		if code != 2 || strings.Contains(diag, "host/fixture") || strings.Contains(diag, "./missing") {
			t.Errorf("expected private setup error, got %d", code)
		}
	}
}

func TestTCP6Selection(t *testing.T) {
	ln, err := net.Listen("tcp6", "[::1]:0")
	if err != nil {
		t.Skip("IPv6 loopback unavailable")
	}
	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintln(w, `{"_msg":"ipv6"}`)
	}))
	ts.Listener.Close()
	ts.Listener = ln
	ts.Start()
	defer ts.Close()
	env := environment{"VLOGSCLI_URL": ts.URL}
	code, out, diag := invoke(t, env, "", "-enableTCP6", "*")
	if code != 0 || !strings.Contains(out, "ipv6") || diag != "" {
		t.Fatal(code, out, diag)
	}
	code, out, diag = invoke(t, env, "", "-enableTCP6=false", "*")
	if code != 1 || out != "" || !strings.Contains(diag, "request failed") {
		t.Fatal(code, out, diag)
	}
}

func TestReleaseCommands(t *testing.T) {
	var diag bytes.Buffer
	s := session{diagnostics: &diag}
	for _, cmd := range []string{"?", "\\h", "\\?", "\\help"} {
		diag.Reset()
		if handled, quit, err := s.control(cmd); !handled || quit || err != nil || !strings.Contains(diag.String(), "\\tail") {
			t.Fatalf("%q: %q %v", cmd, diag.String(), err)
		}
	}
	diag.Reset()
	for _, cmd := range []string{"\\enable_colors", "\\disable_colors", "\\c"} {
		if handled, quit, err := s.control(cmd); !handled || quit || err != nil {
			t.Fatalf("%q: %v", cmd, err)
		}
	}
	if s.config.colors || diag.Len() != 0 {
		t.Fatal("unexpected colors or batch status")
	}
	for line, want := range map[string]string{
		`{"_time":"now","_msg":"one"}`:    "now\tone\n",
		`{"_msg":"one two","app":"shop"}`: "_msg=\"one two\" app=shop\n",
		`{"_msg":"one"}`:                  "one\n",
	} {
		got, err := s.render([]byte(line))
		if err != nil || string(got) != want {
			t.Fatalf("got %q, want %q: %v", got, want, err)
		}
	}
}
