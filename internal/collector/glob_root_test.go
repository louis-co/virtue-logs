package collector

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGlobRootReadiness(t *testing.T) {
	for _, after := range []bool{false, true} {
		name := "initial"
		if after {
			name = "replaced"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			actual, root := filepath.Join(dir, "target"), filepath.Join(dir, "logs")
			appendFile(t, filepath.Join(actual, "danger.log"), "unrelated\n")
			path := filepath.Join(root, "expected.log")
			separate := filepath.Join(dir, "fallback.log")
			cfg := fileConfig(t, filepath.Join(root, "*.log"))
			cfg.Rules = append(cfg.Rules, FileRule{Glob: separate})
			if after {
				appendFile(t, path, "before\n")
				cfg.SkipExisting = true
			} else if err := os.Symlink(actual, root); err != nil {
				t.Fatal(err)
			}
			sink := newFileSink()
			f := openFiles(t, cfg, sink.server())
			h, err := Handler(&Queue{}, sink.server(), Auth{}, f)
			if err != nil {
				t.Fatal(err)
			}
			if after {
				poll(t, f)
				moveLog(t, root, root+".old")
				if err := os.Symlink(actual, root); err != nil {
					t.Fatal(err)
				}
			}
			appendFile(t, separate, "independent\n")
			check := func(discover bool, status int) {
				t.Helper()
				_, err := f.scan(t.Context(), discover, false)
				if status == 503 && (!errors.Is(err, errGlobRoot) || strings.Contains(err.Error(), dir)) || status == 200 && err != nil {
					t.Fatalf("unexpected glob status %v", err)
				}
				f.reportStatus(err)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/ready", nil))
				if w.Code != status {
					t.Fatalf("ready returned %d, want %d", w.Code, status)
				}
			}
			check(true, 503)
			check(false, 503)
			sink.messages(t, "independent")
			if err := os.Remove(root); err != nil {
				t.Fatal(err)
			}
			appendFile(t, path, "restored\n")
			check(true, 200)
			sink.messages(t, "independent", "restored")
		})
	}
}
