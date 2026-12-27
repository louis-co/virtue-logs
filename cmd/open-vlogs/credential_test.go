package main

import (
	"bytes"
	"crypto/rand"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/louis-co/open-vlogs/internal/app"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func TestServerCredentialReference(t *testing.T) {
	t.Setenv("OPEN_VLOGS_USER", "")
	t.Setenv("OPEN_VLOGS_PASSWORD", "")
	pw, key := rand.Text(), rand.Text()
	dir := t.TempDir()
	file := func(name, value string) string {
		f := filepath.Join(dir, name)
		if err := os.WriteFile(f, []byte(value+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		return "file://" + f
	}
	pwRef, keyRef := file("p", pw), file("m", key)
	flags := []string{"-httpAuth.username=admin", "-httpAuth.password=" + pwRef, "-metricsAuthKey=" + keyRef}
	check := func(t *testing.T, base string, client *http.Client) {
		t.Helper()
		checkGet := func(path, pass string, want bool) {
			t.Helper()
			r, err := http.NewRequestWithContext(t.Context(), "GET", base+path, nil)
			if err != nil {
				t.Fatal("request build failed")
			}
			if pass != "" {
				r.SetBasicAuth("admin", pass)
			}
			res, err := client.Do(r)
			if err != nil {
				t.Fatal("request failed")
			}
			defer res.Body.Close()
			b, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
			if err != nil || want && res.StatusCode != 200 || !want && res.StatusCode != 401 && res.StatusCode != 403 {
				t.Fatalf("unexpected status %d for %s, authorized %t", res.StatusCode, r.URL.Path, want)
			}
			for _, v := range []string{pw, key, pwRef, keyRef} {
				if bytes.Contains(b, []byte(v)) {
					t.Fatal("credential leaked in response")
				}
			}
		}
		checkGet("/flags", pw, true)
		checkGet("/flags", pwRef, false)
		checkGet("/flags", "", false)
		checkGet("/metrics?authKey="+url.QueryEscape(key), "", true)
		checkGet("/metrics?authKey="+url.QueryEscape(keyRef), "", false)
		checkGet("/metrics", pw, false)
	}
	t.Run("local", func(t *testing.T) {
		o, err := parseOptions(flags...)
		if err != nil {
			t.Fatal(err)
		}
		if o.config.Flags["metricsAuthKey"] != "<redacted>" || o.config.Flags["httpAuth.password"] != "<redacted>" {
			t.Fatal("flag not masked")
		}
		db, err := store.Open(t.TempDir(), store.Options{DisableBackground: true})
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		o.config.DB = db
		a, err := app.New(o.config)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		s := httptest.NewServer(a)
		defer s.Close()
		check(t, s.URL, s.Client())
	})
	t.Run("released", func(t *testing.T) {
		base, client := testoracle.StartWithFlags(t, flags...)
		check(t, base, client)
	})
}

func TestCredentialFlagErrors(t *testing.T) {
	missing := rand.Text()
	for _, name := range []string{"httpAuth.password", "metricsAuthKey", "flagsAuthKey", "forceFlushAuthKey", "forceMergeAuthKey", "logNewStreamsAuthKey", "partitionAuthKey", "partitionManageAuthKey", "deleteAuthKey", "pprofAuthKey"} {
		for _, raw := range []string{"file://" + filepath.Join(t.TempDir(), missing), "env:" + missing, "http://192.0.2.1/" + missing, "file:" + missing, ""} {
			o := &options{}
			fs := flag.NewFlagSet("test", flag.ContinueOnError)
			var out bytes.Buffer
			fs.SetOutput(&out)
			o.flags(fs)
			err := o.parse(fs, []string{"-" + name + "=" + raw})
			if err == nil || strings.Contains(err.Error()+out.String(), missing) {
				t.Errorf("accepted or leaked invalid -%s", name)
			}
		}
	}
	key := rand.Text()
	t.Setenv("OV_CREDENTIAL_KEY", key)
	t.Setenv("OV_TEST_metricsAuthKey", "env:OV_CREDENTIAL_KEY")
	t.Setenv("OV_TEST_httpAuth_password", "%{OV_CREDENTIAL_KEY}")
	o, err := parseOptions("-envflag.enable", "-envflag.prefix=OV_TEST_", "-flagsAuthKey=OV_CREDENTIAL_KEY")
	if err != nil || o.access.Password != key || o.access.EndpointKeys["/metrics"] != key || o.access.EndpointKeys["/flags"] != key {
		t.Fatal("env/reference compatibility")
	}
}

func TestPartitionAuthKeyAliasPrecedence(t *testing.T) {
	var reads atomic.Int32
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		io.WriteString(w, "not-selected")
	}))
	defer s.Close()
	key := rand.Text()
	t.Setenv("OV_TEST_REQUIRED_KEY", key)
	for _, names := range [][2]string{{"partitionAuthKey", "partitionManageAuthKey"}, {"partitionManageAuthKey", "partitionAuthKey"}} {
		t.Run(names[0], func(t *testing.T) {
			t.Setenv("OV_ALIAS_"+names[1], s.URL)
			o, err := parseOptions("-envflag.enable", "-envflag.prefix=OV_ALIAS_", "-"+names[0]+"=env:OV_TEST_REQUIRED_KEY")
			if err != nil || o.access.EndpointKeys["/internal/partition"] != key || reads.Load() != 0 {
				t.Fatal("environment alias displaced explicit partition key")
			}
		})
	}
}
