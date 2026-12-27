package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/louis-co/open-vlogs/internal/cluster"
)

func TestClusterControls(t *testing.T) {
	o, err := parseOptions("-storageNode=localhost:9450", "-insert.concurrency=3", "-insert.disableCompression", "-select.disableCompression", "-internalinsert.maxRequestSize=2MiB")
	if err != nil {
		t.Fatal(err)
	}
	if o.nodes.config.InsertConcurrency != 3 || !o.nodes.config.DisableInsertCompression || !o.nodes.config.DisableSelectCompression || o.config.RPCMaxInsertBytes != 2<<20 {
		t.Fatal("cluster controls not propagated")
	}
	for _, arg := range []string{"-insert.concurrency=0", "-insert.concurrency=8193", "-internalinsert.maxRequestSize=0", "-internalselect.maxConcurrentRequests=-1"} {
		if _, err := parseOptions(arg); err == nil {
			t.Errorf("accepted %s", arg)
		}
	}
}

func TestNodeCredentials(t *testing.T) {
	var wantA, wantB atomic.Value
	var callsA, callsB atomic.Int64
	serve := func(want *atomic.Value, calls *atomic.Int64) *httptest.Server {
		mux := http.NewServeMux()
		(&cluster.Server{}).Register(mux)
		s := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if r.Header.Get("Authorization") != want.Load().(string) {
				http.Error(w, "unexpected identity", 401)
				return
			}
			mux.ServeHTTP(w, r)
		}))
		t.Cleanup(s.Close)
		return s
	}
	dir := t.TempDir()
	write := func(name, data string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	a, b := serve(&wantA, &callsA), serve(&wantB, &callsB)
	ca := write("authority.pem", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.Certificate().Raw})))
	user, pw, token := rand.Text(), rand.Text(), rand.Text()
	u, p, k := write("name", user+"\n"), write("password", pw+"\r\n"), write("token", token+"\n")
	wantA.Store("Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pw)))
	wantB.Store("Bearer " + token)
	o, err := parseOptions("-storageNode="+a.URL, "-storageNode="+b.URL, "-storageNode.tls=true,true", "-storageNode.tlsCAFile="+ca,
		"-storageNode.usernameFile="+u+",", "-storageNode.passwordFile="+p+",", "-storageNode.bearerTokenFile=,"+k)
	if err != nil {
		t.Fatal(err)
	}
	c, err := o.nodes.open()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Probe(t.Context()); err != nil {
		t.Fatal(err)
	}
	// The same pooled TLS connection should see new request credentials.
	newUser, newPW, newToken := rand.Text(), rand.Text(), rand.Text()
	write("name", newUser)
	write("password", newPW)
	write("token", newToken)
	wantA.Store("Basic " + base64.StdEncoding.EncodeToString([]byte(newUser+":"+newPW)))
	wantB.Store("Bearer " + newToken)
	if err := c.Probe(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(k); err != nil {
		t.Fatal(err)
	}
	if err := c.Probe(t.Context()); err == nil {
		t.Fatal("stale token reused")
	}
	if callsA.Load() != 3 || callsB.Load() != 2 {
		t.Fatal(callsA.Load(), callsB.Load())
	}
	status := fmt.Sprint(c.Nodes(), o.config.Flags)
	for _, s := range []string{user, pw, token, newUser, newPW, newToken, p, k} {
		if strings.Contains(status, s) {
			t.Fatal("credential disclosure")
		}
	}
}

func TestStorageProfiles(t *testing.T) {
	const nodes = "-storageNode=one,two,three"
	token := rand.Text()
	t.Setenv("OV_TEST_PW", token)
	t.Setenv("OV_TEST_PASSFLAG_httpAuth_password", token)
	t.Setenv("OV_TEST_PASSFLAG_storageNode_bearerToken", token)
	args := []string{nodes, "-envflag.enable", "-envflag.prefix=OV_TEST_PASSFLAG_", "-httpAuth.username=admin"}
	o, err := parseOptions(args...)
	if err != nil {
		t.Fatal(err)
	}
	if o.access.Password != token || o.config.Flags["storageNode.bearerToken"] != "<redacted>" || o.config.Flags["httpAuth.password"] != "<redacted>" {
		t.Fatal("invalid password config")
	}
	c, err := o.nodes.open()
	if err != nil {
		t.Fatal(err)
	}
	c.Close()
	o, err = parseOptions(nodes, "-storageNode.tls=,true,", "-httpAuth.password=env:OV_TEST_PW", "-storageNode.username=user1,user2,user3", "-storageNode.password=env:OV_TEST_PW")
	if err != nil || o.access.Password != token {
		t.Fatal("reference parsing")
	}
	c, err = o.nodes.open()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i, a := range []string{"http://one:9428", "https://two:9428", "http://three:9428"} {
		if c.Nodes()[i].Address != a {
			t.Fatal(c.Nodes())
		}
	}
	for _, args := range [][]string{
		{"-storageNode.tls=true,false"},
		{"-storageNode.username=foo,bar"},
		{"-storageNode.bearerToken=env:OV_MISSING"},
		{"-storageNode.bearerToken=env:OV_TEST_PW", "-storageNode.bearerTokenFile=unused"},
		{"-storageNode.username=user", "-storageNode.passwordEnv=OV_TEST_PW", "-storageNode.bearerTokenEnv=OV_TEST_PW"},
		{"-storageNode.tlsInsecureSkipVerify", "-storageNode.bearerTokenEnv=OV_TEST_PW"},
		{"-storageNode.tlsKeyFile=missing-key"},
		{"-storageNode.tlsCAFile=missing-ca"},
		{"-storageNode.password=\"" + token},
		{"-storageNode.password=env:OV_TEST_PW"},
	} {
		o, err := parseOptions(append(args, nodes)...)
		if err == nil {
			_, err = o.nodes.open()
		}
		if err == nil || strings.Contains(err.Error(), token) {
			t.Fatal("accepted invalid profile or leaked value")
		}
	}
	for _, v := range []string{"env:", "env:OV_MISSING", ""} {
		if _, err := parseOptions("-httpAuth.password=" + v); err == nil {
			t.Fatal("missing password accepted")
		}
	}
}

func TestIsolatedStorageTLS(t *testing.T) {
	mux := http.NewServeMux()
	(&cluster.Server{}).Register(mux)
	s := httptest.NewTLSServer(mux)
	defer s.Close()
	for _, tc := range []struct {
		args []string
		ok   bool
	}{
		{[]string{"-storageNode=" + s.URL}, false},
		{[]string{"-storageNode=" + s.URL, "-storageNode.tlsInsecureSkipVerify"}, true},
		{[]string{"-storageNode=" + s.URL, "-storageNode=" + s.URL + "/two", "-storageNode.tlsInsecureSkipVerify=true,false"}, false},
	} {
		o, err := parseOptions(tc.args...)
		if err != nil {
			t.Fatal(err)
		}
		c, err := o.nodes.open()
		if err != nil {
			t.Fatal(err)
		}
		err = c.Probe(t.Context())
		c.Close()
		if (err == nil) != tc.ok {
			t.Fatal("unexpected TLS verification outcome")
		}
	}
}
