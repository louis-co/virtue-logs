package credential

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReference(t *testing.T) {
	secret := rand.Text()
	v, err := Value("env:OV_CREDENTIAL_TEST")
	if err != nil || !v.Configured() {
		t.Fatal("missing reference")
	}
	t.Setenv("OV_CREDENTIAL_TEST", secret)
	if s, err := v.Read(); err != nil || s != secret {
		t.Fatal("environment lookup failed")
	}
	t.Setenv("OV_CREDENTIAL_TEST", "")
	if _, err := v.Read(); err == nil {
		t.Fatal("accepted an empty environment value")
	}
	if _, err := Value("env:"); err == nil {
		t.Fatal("accepted an empty name")
	}
	v, err = Value(secret)
	if s, err2 := v.Read(); err != nil || err2 != nil || s != secret {
		t.Fatal("literal changed")
	}
	v.File = filepath.Join(t.TempDir(), "synthetic")
	if _, err := v.Read(); err == nil {
		t.Fatal("mixed sources")
	}
	v = Source{File: v.File}
	if _, err := v.Read(); err == nil || strings.Contains(err.Error(), v.File) {
		t.Fatal("missing file leaked its path")
	}
	for _, s := range []string{"", secret + "\r\n", secret + "\n" + secret, secret + "\x00", strings.Repeat("x", 65537)} {
		if err := os.WriteFile(v.File, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
		value, err := v.Read()
		if s == secret+"\r\n" {
			if err != nil || value != secret {
				t.Fatal("file lookup failed")
			}
		} else if err == nil || value != "" || strings.Contains(err.Error(), secret) {
			t.Fatal("invalid credential accepted or leaked")
		}
	}
}
