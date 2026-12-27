package backup

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMutualTLS(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	check(t, err)
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		KeyUsage:    x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	check(t, err)
	key, err := x509.MarshalPKCS8PrivateKey(priv)
	check(t, err)
	t.Setenv("OVTEST_CLIENT_CERT", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})))
	t.Setenv("OVTEST_CLIENT_KEY", string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})))
	client, err := x509.ParseCertificate(der)
	check(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(client)
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(r.TLS.VerifiedChains) == 0 || !r.TLS.VerifiedChains[0][0].Equal(client) {
			t.Error("unverified client")
			w.WriteHeader(401)
			return
		}
		json.NewEncoder(w).Encode([]string{"20260511"})
	}))
	s.TLS = &tls.Config{MinVersion: tls.VersionTLS12, ClientCAs: roots, ClientAuth: tls.RequireAndVerifyClientCert}
	s.StartTLS()
	defer s.Close()
	dir := t.TempDir()
	ca := filepath.Join(dir, "test.crt")
	check(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0600))
	src := Source{URL: s.URL, StorageDataPath: dir, CAFile: ca, ClientCertEnv: "OVTEST_CLIENT_CERT", ClientKeyEnv: "OVTEST_CLIENT_KEY"}
	days, err := src.request(t.Context(), "", true)
	check(t, err)
	if len(days) != 1 || days[0] != "20260511" {
		t.Fatalf("unexpected selection %v", days)
	}
	for _, keyEnv := range []string{"", "OVTEST_CLIENT_CERT"} {
		src.ClientKeyEnv = keyEnv
		if _, err := src.request(t.Context(), "", true); err == nil {
			t.Fatal("accepted invalid client certificate and key")
		}
	}
}

func TestLocalSnapshotServer(t *testing.T) {
	paths, o := fixture(t)
	root := filepath.Dir(filepath.Dir(filepath.Dir(paths[0])))
	t.Setenv("OVTEST_USER", rand.Text())
	t.Setenv("OVTEST_PASSWORD", rand.Text())
	t.Setenv("OVTEST_TOKEN", rand.Text())
	var live, planned atomic.Int32
	s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.RawQuery != "" || r.FormValue("partition_prefix") != "20260511" {
			t.Error("expected a POST with the selected partition prefix")
			w.WriteHeader(400)
			return
		}
		switch r.URL.Path {
		case "/logs/internal/partition/list":
			user, password, ok := r.BasicAuth()
			if !ok || user != os.Getenv("OVTEST_USER") || password != os.Getenv("OVTEST_PASSWORD") {
				w.WriteHeader(401)
				return
			}
			planned.Add(1)
			json.NewEncoder(w).Encode([]string{"20260512", "20260511"})
		case "/logs/internal/partition/snapshot/create":
			if r.Header.Get("Authorization") != "Bearer "+os.Getenv("OVTEST_TOKEN") {
				w.WriteHeader(403)
				return
			}
			live.Add(1)
			json.NewEncoder(w).Encode(paths[:1])
		default:
			w.WriteHeader(404)
		}
	}))
	defer s.Close()
	ca := filepath.Join(t.TempDir(), "test.crt")
	check(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw}), 0600))
	src := &Source{URL: s.URL + "/logs/", StorageDataPath: root, CAFile: ca, UsernameEnv: "OVTEST_USER", PasswordEnv: "OVTEST_PASSWORD"}
	o.DryRun, o.Prefix = true, "20260511"
	report, err := Create(t.Context(), CreateOptions{Options: o, Source: src})
	check(t, err)
	if len(report.Partitions) != 1 || report.Partitions[0].Day != o.Prefix || report.Verified || !report.DryRun || len(report.Warnings) == 0 || live.Load() != 0 || planned.Load() != 1 {
		t.Fatal(report)
	}
	b, err := json.Marshal(report)
	check(t, err)
	for _, name := range []string{"selected_bytes", "selected_rows", "archive_bytes", "created", "rows"} {
		if bytes.Contains(b, []byte("\""+name+"\":")) {
			t.Fatalf("unexpected field %s in a plan with unknown counts", name)
		}
	}
	if _, err := os.Lstat(o.Archive); !os.IsNotExist(err) {
		t.Fatal("dry-run created a file")
	}
	src.UsernameEnv, src.PasswordEnv, src.BearerTokenEnv = "", "", "OVTEST_TOKEN"
	o.DryRun = false
	report, err = Create(t.Context(), CreateOptions{Options: o, Source: src})
	check(t, err)
	if report.Rows != 4 || len(report.Partitions) != 1 || report.SHA256 == "" || !report.Verified {
		t.Fatal(report)
	}
	if _, err := Create(t.Context(), CreateOptions{Options: o, Source: src}); err == nil || live.Load() != 1 {
		t.Fatal("existing destination must fail before requesting another snapshot")
	}
	o.ExpectedSHA256 = report.SHA256
	_, err = Verify(t.Context(), o)
	check(t, err)
}

func TestSourceConfigValidation(t *testing.T) {
	dir := t.TempDir()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected request"); w.WriteHeader(403) }))
	defer s.Close()
	t.Setenv("OVTEST_INVALID", "line\nbreak")
	t.Setenv("OVTEST_MISSING", "")
	for _, src := range []Source{
		{URL: "https://example.invalid"},
		{URL: "file:///tmp"},
		{URL: ""},
		{URL: s.URL + "?key=value"},
		{URL: s.URL + "#x"},
		{URL: strings.Replace(s.URL, "//", "//bad@", 1)},
		{URL: s.URL, Timeout: -time.Minute},
		{URL: s.URL, CAFile: filepath.Join(dir, "missing")},
		{URL: s.URL, UsernameEnv: "OVTEST_USER"},
		{URL: s.URL, PasswordEnv: "OVTEST_PASSWORD"},
		{URL: s.URL, BearerTokenEnv: "OVTEST_MISSING"},
		{URL: s.URL, BearerTokenEnv: "OVTEST_INVALID"},
		{URL: s.URL, BearerTokenEnv: "ONE", UsernameEnv: "TWO", PasswordEnv: "THREE"},
	} {
		src.StorageDataPath = dir
		if _, err := src.request(t.Context(), "", false); err == nil {
			t.Error("invalid server configuration accepted")
		}
	}
}

func TestUntrustedResponses(t *testing.T) {
	paths, o := fixture(t)
	root := filepath.Dir(filepath.Dir(filepath.Dir(paths[0])))
	reply := func(paths ...string) string { data, err := json.Marshal(paths); check(t, err); return string(data) }
	var redirected atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Store(true) }))
	defer other.Close()
	for _, tc := range []struct {
		name, body string
		code       int
		dry        bool
	}{
		{"malformed", "{", 200, false},
		{"not array", "{}", 200, false},
		{"empty", "null", 200, false},
		{"invalid day", reply("20260230"), 200, true},
		{"duplicate day", reply("20260511", "20260511"), 200, true},
		{"unmatched dry prefix", reply("20260512"), 200, true},
		{"relative path", reply("snapshots/20260511/" + filepath.Base(paths[0])), 200, false},
		{"other root", reply(filepath.Join(t.TempDir(), "snapshots", "20260511", filepath.Base(paths[0]))), 200, false},
		{"unsafe path", reply(root + "/../original/snapshots/20260511/" + filepath.Base(paths[0])), 200, false},
		{"invalid snapshot", reply(filepath.Join(root, "snapshots", "20260511", "other")), 200, false},
		{"wrong prefix", reply(paths[1]), 200, false},
		{"duplicate", reply(paths[0], paths[0]), 200, false},
		{"redirect", reply(paths[0]), 307, false},
		{"unauthorized", reply(paths[0]), 401, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Location", other.URL)
				w.WriteHeader(tc.code)
				io.WriteString(w, tc.body)
			}))
			defer s.Close()
			o.DryRun = tc.dry
			o.Prefix = "20260511"
			if _, err := Create(t.Context(), CreateOptions{Options: o, Source: &Source{URL: s.URL, StorageDataPath: root}}); err == nil {
				t.Fatal("unsafe response accepted")
			}
			if _, err := os.Lstat(o.Archive); !os.IsNotExist(err) {
				t.Fatal("published a backup")
			}
		})
	}
	if redirected.Load() {
		t.Fatal("credentials could have followed a redirect")
	}
}

func FuzzBackupMetadata(f *testing.F) {
	m := manifest{Format: formatName, Version: version, Created: now, Partitions: []partition{{Day: "20260511", Snapshot: "20260512100203-1", Rows: 0, Files: []entry{{Name: "manifest.json", Size: 36, Sum: sumBytes(nil)}}}}}
	b, err := json.Marshal(m)
	check(f, err)
	f.Add(b)
	f.Add([]byte("{\"Format\":1,\"Sealed\":4,\"Parts\":[\"part-01.ovl\"]}"))
	f.Add([]byte("{\"Format\":1,\"Sealed\":4,\"Parts\":[\"../part-02.ovl\"]}"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > 65536 {
			return
		}
		var got manifest
		if canonical(raw, &got) == nil {
			if r, err := got.summary(Options{}, len(raw)); err == nil {
				if r.Bytes < 1 || r.ArchiveBytes < r.Bytes || len(r.Partitions) == 0 {
					t.Fatal("invalid bounds accepted")
				}
			}
		}
		if day, err := parseDay(raw); err == nil {
			names := slices.Clone(day.Parts)
			slices.Sort(names)
			if len(slices.Compact(names)) != len(day.Parts) {
				t.Fatal("duplicate parts")
			}
			for _, s := range day.Parts {
				if filepath.Base(s) != s || filepath.Ext(s) != ".ovl" {
					t.Fatal("invalid storage file")
				}
			}
		}
	})
}
