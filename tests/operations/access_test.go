package operations_test

import (
	"crypto/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func (e engine) rotatePolicy(t *testing.T) {
	for _, periodic := range []bool{false, true} {
		mode := "signal"
		if periodic {
			mode = "interval"
		}
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			policy, token := filepath.Join(dir, "policy.json"), filepath.Join(dir, "writer")
			put := func(name, text string) {
				t.Helper()
				if err := os.WriteFile(name+".new", []byte(text), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(name+".new", name); err != nil {
					t.Fatal(err)
				}
			}
			e.adminToken = rand.Text()
			first, second := rand.Text(), rand.Text()
			put(token, first+"\n")
			put(policy, `[{"token_env":"OV_TEST_ADMIN","admin":true},{"token_file":"writer","write":true,"tenant":{"account_id":93,"project_id":8}}]`)
			args := []string{"-auth.file=" + policy, "-demo.disable"}
			if periodic {
				args = append(args, "-auth.reloadInterval=1s")
			}
			s := e.start(t, dir, args...)
			reload := func() {
				if !periodic {
					if err := s.cmd.Process.Signal(syscall.SIGHUP); err != nil {
						t.Fatal(err)
					}
				}
			}
			probe := func(credential string) int {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), "POST", s.base+"/insert/native?version=v1", nil)
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Authorization", "Bearer "+credential)
				req.Header.Set("AccountID", "999")
				res, err := s.client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				if res.StatusCode == 200 && (res.Header.Get("AccountID") != "93" || res.Header.Get("ProjectID") != "8") {
					t.Fatal("credential lost tenant boundary")
				}
				return res.StatusCode
			}
			if probe(first) != 200 || probe(second) != 401 {
				t.Fatal("bad initial policy")
			}
			put(token, "")
			reload()
			poll(t, "failed reload", func() bool { return strings.Contains(string(s.get(t, "/api/access")), `"last_success":false`) })
			if probe(first) != 200 || probe(second) != 401 || probe("") != 401 {
				t.Fatal("invalid file affected active policy")
			}
			put(token, second)
			reload()
			poll(t, "rotated writer", func() bool { return probe(second) == 200 })
			if probe(first) != 401 || probe("") != 401 {
				t.Fatal("old writer still permitted")
			}
			if st := string(s.get(t, "/api/access")); !strings.Contains(st, `"generation":2`) || !strings.Contains(st, `"last_success":true`) {
				t.Fatal("policy status mismatch")
			}
			s.stop(t)
			s.logs.mu.Lock()
			defer s.logs.mu.Unlock()
			for _, value := range []string{first, second, e.adminToken} {
				if strings.Contains(s.logs.buf.String(), value) {
					t.Fatal("credential found in process logs")
				}
			}
		})
	}
}
