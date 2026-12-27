package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Use public query responses from two disposable databases as the oracle for
// the CLI. No assumptions about the database-specific part of either ID.
func TestStreamMapReference(t *testing.T) {
	if os.Getenv("OPEN_VLOGS_TEST_REFERENCE_BINARY") == "" {
		t.Skip("set OPEN_VLOGS_TEST_REFERENCE_BINARY to a local VictoriaLogs v1.57 executable")
	}
	dir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-mod=readonly", "-buildvcs=false", "-o", dir, "./cmd/open-vlogs", "./cmd/ovmigrate")
	build.Dir = "../.."
	build.Env = append(os.Environ(), "GOPROXY=off")
	if b, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, b)
	}
	src, client := testoracle.Start(t)
	// Reuse the same isolated loopback process harness for Open VLogs.
	t.Setenv("OPEN_VLOGS_TEST_REFERENCE_BINARY", filepath.Join(dir, "open-vlogs"))
	dst, _ := testoracle.Start(t)
	const insert = "/insert/jsonline?_stream_fields=app,zone"
	const selectPath = "/select/logsql/query"
	post := func(base, tenant, path, body string) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", base+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/stream+json")
		if path == selectPath {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		account, project, _ := strings.Cut(tenant, ":")
		req.Header.Set("AccountID", account)
		req.Header.Set("ProjectID", project)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != 200 {
			t.Fatal("fixture failed", res.StatusCode, err)
		}
		return b
	}
	const subset = `{"_time":"2026-06-01T12:00:00Z","_msg":"private-event","app":"private-app"}` + "\n"
	const full = `{"_time":"2026-06-01T12:59:59.999999999Z","_msg":"private-event","app":"private-app","zone":"Ω \"\n\\,} |#","ovlabels":"private-shadow"}` + "\n"
	const empty = `{"_time":"2026-06-01T12:00:00Z","_msg":"private-event"}` + "\n"
	post(src, "8:2", insert, subset+full+full+empty)
	post(dst, "8:2", insert, full+full+empty+empty+strings.Replace(subset, mapStart, mapEnd, 1))
	post(dst, "9:2", insert, subset)
	post(src, "7:9", insert, subset+empty)
	post(dst, "8:10", insert, subset)
	post(dst, "7:9", insert, subset+empty) // same labels under the default tenant
	post(src, "8:2", "/internal/force_flush", "")
	ids := func(base, tenant string) map[string]string {
		form := url.Values{"query": {"* | fields _stream_id,_stream"}, "start": {mapStart}, "end": {mapEnd}, "allow_partial_response": {"0"}}
		body := post(base, tenant, selectPath, form.Encode())
		dec := json.NewDecoder(bytes.NewReader(body))
		byName := make(map[string]string)
		for {
			var row map[string]string
			if err := dec.Decode(&row); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal("invalid fixture data")
			}
			byName[row["_stream"]] = row["_stream_id"]
		}
		return byName
	}
	a, b := ids(src, "8:2"), ids(dst, "8:2")
	if len(a) != 3 || len(b) != 2 || b["{}"] == "" || b[`{app="private-app"}`] != "" {
		t.Fatal("unexpected fixture streams")
	}
	var selected []string
	want := make(map[string]string)
	for labels, id := range a {
		if id == "" || id == b[labels] {
			t.Fatal("expected distinct public identifiers")
		}
		want[id] = b[labels]
		if b[labels] != "" {
			selected = append(selected, id)
		}
	}
	run := func(wantExit int, args ...string) []byte {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), filepath.Join(dir, "ovmigrate"), args...)
		cmd.Dir = dir
		cmd.Env = []string{"HOME=" + dir, "TZ=UTC", "GOMAXPROCS=2"}
		var diag bytes.Buffer
		cmd.Stderr = &diag
		out, err := cmd.Output()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != wantExit || diag.Len() != 0 || bytes.Contains(out, []byte("private")) || bytes.Contains(out, []byte("zone")) {
			t.Fatalf("unexpected CLI result or disclosure: %v", err)
		}
		return out
	}
	text := string(run(0, append(streamArgs(src, dst, "8:2", selected...), "-json=false")...))
	for _, id := range selected {
		if !strings.Contains(text, "source_id="+id+" status=mapped destination_id="+want[id]+"\n") {
			t.Fatal("wrong plain-text mapping")
		}
	}
	selected = append(selected, a[`{app="private-app"}`])
	dec := json.NewDecoder(bytes.NewReader(run(2, streamArgs(src, dst, "8:2", selected...)...)))
	for _, id := range selected {
		var row streamMapping
		status := "mapped"
		if want[id] == "" {
			status = "destination_not_found"
		}
		if err := dec.Decode(&row); err != nil || row.Source != id || row.Status != status || row.Destination != want[id] {
			t.Fatal("incorrect stream mapping")
		}
	}
	// Both streams exist on the destination under 7:9. Only one exists under 8:10.
	const app = `{app="private-app"}`
	source, target, decoy := ids(src, "7:9"), ids(dst, "8:10"), ids(dst, "7:9")
	if len(source) != 2 || len(target) != 1 || source[app] == "" || source["{}"] == "" || target[app] == "" ||
		decoy[app] == "" || decoy[app] == target[app] || decoy["{}"] == "" {
		t.Fatal("unexpected remap fixture streams")
	}
	args := append(streamArgs(src, dst, "7:9", source[app]), "-destination-tenant", "8:10")
	if !bytes.Contains(run(0, args...), []byte(`"destination_id":"`+target[app]+`"`)) {
		t.Fatal("wrong remapped destination ID")
	}
	dec = json.NewDecoder(bytes.NewReader(run(2, append(args, "-map-stream-id", source["{}"])...)))
	var mapped, missing streamMapping
	if dec.Decode(&mapped) != nil || mapped.Source != source[app] || mapped.Status != "mapped" || mapped.Destination != target[app] ||
		dec.Decode(&missing) != nil || missing.Source != source["{}"] || missing.Status != "destination_not_found" || missing.Destination != "" {
		t.Fatal("wrong tenant mapping or fallback to source tenant")
	}

	// Compare only the two identical duplicate events. The database-local
	// IDs still differ, and strict replay must report it without printing IDs.
	const manifest = `{"tenant":"8:2","requests":[{"name":"private","api":"query","order":"unordered","query":"zone:* | fields _stream_id","start":"2026-06-01T12:00:00Z","end":"2026-06-01T13:00:00Z"}]}`
	path := filepath.Join(dir, "manifest.json")
	if err := os.WriteFile(path, []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}
	out := string(run(2, "-source", src, "-destination", dst, "-replay-queries", path, "-json"))
	if !strings.Contains(out, `"different":1`) || !strings.Contains(out, `"source_items":2,"destination_items":2`) {
		t.Fatal("missing strict replay difference")
	}
	for id, to := range want {
		if strings.Contains(out, id) || (to != "" && strings.Contains(out, to)) {
			t.Fatal("replay leaked stream IDs")
		}
	}
}
