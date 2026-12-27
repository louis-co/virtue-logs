package cluster

import (
	"crypto/rand"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
	"github.com/louis-co/open-vlogs/internal/testoracle"
)

func vlDeleteRows(t *testing.T, db *store.DB, id logdata.Tenant, want []logdata.Row) {
	t.Helper()
	var got []logdata.Row
	err := db.Scan(t.Context(), id, store.ScanOptions{}, func(batch []logdata.Row) error {
		got = append(got, batch...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(got, func(a, b logdata.Row) int { return strings.Compare(a.Fields["_msg"], b.Fields["_msg"]) })
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("tenant %s got %v, want %v", id, got, want)
	}
}

// Use only the isolated release and a private, disposable Open VLogs node.
// Verify rows independently of the release's public task acknowledgement.
func TestVictoriaDeleteReference(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(map[bool]string{false: "pending", true: "flushedTLS"}[secure], func(t *testing.T) {
			dir := t.TempDir()
			open := func() *store.DB {
				db, err := store.Open(dir, store.Options{DisableBackground: true})
				if err != nil {
					t.Fatal(err)
				}
				return db
			}
			db := open()
			defer func() {
				if err := db.Close(); err != nil {
					t.Error(err)
				}
			}()
			start := time.Now().UTC().Truncate(time.Second).Add(-time.Minute + 123456789*time.Nanosecond).UnixNano()
			a := logdata.Tenant{Account: 258, Project: 7}
			b := logdata.Tenant{Account: 258, Project: 8}
			c := logdata.Tenant{Account: 259, Project: 7}
			seed := func(id logdata.Tenant) []logdata.Row {
				var rows []logdata.Row
				add := func(msg string, delta int64, value string) {
					row := vlDiscoveryRow(id, start+delta, msg)
					row.Fields["other"] = "red"
					if value != "" {
						row.Fields["job_id"] = value
					}
					rows = append(rows, row)
				}
				add("a", -1, "red")
				add("b", 0, "red")
				add("b", 0, "red")
				add("c", 1, "red")
				add("d", 2, "red")
				add("e", 0, "redder")
				add("f", 1, "Red")
				add("g", 1, "")
				if err := db.WriteStrict(t.Context(), id, rows); err != nil {
					t.Fatal(err)
				}
				return rows
			}
			all, other, neighbor := seed(a), seed(b), seed(c)
			if secure {
				if err := db.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			token := rand.Text()
			handler := NewVictoriaDelete(db, func(r *http.Request) bool { return r.Header.Get("Authorization") == "Bearer "+token })
			mux := http.NewServeMux()
			(&Server{Delete: DeleteLocal(db), VictoriaDelete: handler}).Register(mux)
			var calls atomic.Int32
			edge := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					t.Logf("released storage transport %s", r.Proto)
				}
				mux.ServeHTTP(w, r)
			}))
			flags := []string{"-insert.disable", "-delete.enable", "-search.allowPartialResponse=false", "-storageNode.bearerToken=" + token}
			if secure {
				edge.EnableHTTP2 = true
				edge.StartTLS()
				ca := filepath.Join(t.TempDir(), "ca.pem")
				if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: edge.Certificate().Raw}), 0600); err != nil {
					t.Fatal(err)
				}
				flags = append(flags, "-storageNode.tls", "-storageNode.tlsCAFile="+ca)
			} else {
				edge.Start()
			}
			defer edge.Close()
			flags = append(flags, "-storageNode="+edge.Listener.Addr().String())
			front, client := testoracle.StartWithFlags(t, flags...)
			filter := "_time:[" + logdata.FormatTime(start) + "," + logdata.FormatTime(start+2) + ") AND job_id:=red"
			submit := func(project, expression string, want int) []byte {
				t.Helper()
				prev := calls.Load()
				form := url.Values{"filter": {expression}}
				req, err := http.NewRequestWithContext(t.Context(), "POST", front+"/delete/run_task", strings.NewReader(form.Encode()))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("AccountID", "258")
				if project != "" {
					req.Header.Set("ProjectID", project)
				}
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				resp, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				body, err := io.ReadAll(resp.Body)
				if err != nil || resp.StatusCode != want || calls.Load() != prev+1 || strings.Contains(string(body), token) {
					t.Fatalf("got HTTP %d, want %d and one RPC, got %d calls", resp.StatusCode, want, calls.Load()-prev)
				}
				return body
			}
			// Both a missing project and a second constraint that cannot
			// safely be dropped must fail before touching local rows.
			submit("", filter, 502)
			submit("7", filter+" AND other:=blue", 502)
			vlDeleteRows(t, db, a, all)
			data := submit("7", filter, 200)
			var response struct {
				ID string `json:"task_id"`
			}
			if json.Unmarshal(data, &response) != nil || response.ID == "" {
				t.Fatal("missing task ID")
			}
			edge.Close()
			check := func() {
				vlDeleteRows(t, db, a, slices.Concat(all[:1], all[4:]))
				vlDeleteRows(t, db, b, other)
				vlDeleteRows(t, db, c, neighbor)
			}
			check()
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			db = open()
			check()
		})
	}
}
