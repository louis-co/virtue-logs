package migrate

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
)

const replayCollisionRow = `{"_stream":"{service.name=\"edge\"}","service.name":"edge","service.name":"checkout"}`
const replayCollisionMessage = "ambiguous duplicate JSON key in query row (possible resource/event field collision)"

func TestReplayCollision(t *testing.T) {
	r := replayRequest{api: "query"}
	for _, line := range []string{
		replayCollisionRow,
		`{"service.name":"edge","_msg":"private","service\u002ename":"checkout","_stream":"{zone=\"east\",service.name=\"edge\"}"}`,
		`{"a,b":"x\"y","a,b":"z","_stream":"{\"a,b\"=\"x\\\"y\"}"}`,
	} {
		body := "{}\n" + line + "\r\n{}\n"
		rows, err := r.results(t.Context(), []byte(body))
		if rows != nil || err != errReplayCollision || err.Error() != replayCollisionMessage {
			t.Fatal("expected only the fixed diagnostic")
		}
	}
	// A merge or projection may leave only the event value. It must
	// still compare verbatim, even if it differs from the stream label.
	single := strings.Replace(replayCollisionRow, `"service.name":"edge",`, "", 1)
	rows, err := r.results(t.Context(), []byte(single+"\n"))
	if err != nil || len(rows) != 1 || rows[0] != single {
		t.Fatal("changed a unique field")
	}
}

func TestReplayCollisionGuards(t *testing.T) {
	const prefix = `{"_stream":"{k=\"a\"}","k":"a","k":"b"`
	const line = prefix + "}"
	r := replayRequest{api: "query"}
	for i, bad := range []string{
		`{"k":"a","k":"b"}`, `{"_stream":"{}","k":"","k":"b"}`,
		`{"_stream":"{k=\"b\"}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\"}","k":"a","k":"\u0061"}`,
		`{"_stream":"{k=\"a\"}","k":"a","k":null}`,
		`{"_stream":"{k=\"a\"}","k":true,"k":"b"}`,
		`{"_stream":"{k=\"a\"}","k":"a","k":"\ud800"}`,
		`{"_stream":"{k=\"a\",k=\"b\"}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\",}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\",z=\"\"}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\",z=\"\\xff\"}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\",z=\"\\ufffd\"}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\",\"\\xff\"=\"b\"}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\",_time=\"b\"}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\",\\bad}","k":"a","k":"b"}`,
		`{"_stream":"{k=\"a\"}","_stream":"{}","k":"a","k":"b"}`,
		prefix, prefix + `,"k":"c"}`, prefix + `,"x":"a","x":"b"}`,
		prefix + `,"":"x"}`, prefix + `,"x":3}`, prefix + `,"x":[]}`,
		prefix + `,"x":"\ufffd"}`, prefix + `,"x":"` + "\xff" + `"}`,
		prefix + `,"x":{}}`, prefix + `,"x":}`, line + "{}", line + "!",
		`{"nested":` + line + "}", "[" + line + "]", line + "\n{",
		line + "\n" + `{"k":"a","k":"b"}`,
		strings.Repeat("{}\n", replayResultLimit) + line,
		line + strings.Repeat("\n{}", replayResultLimit),
	} {
		if rows, err := r.results(t.Context(), []byte(bad+"\n")); rows != nil || err != errReplayFormat {
			t.Errorf("case %d: expected generic format failure", i)
		}
	}
	for _, key := range []string{"_time", "_msg", "_stream_id", "_stream"} {
		bad := strings.ReplaceAll(line, "k", key)
		if _, err := r.results(t.Context(), []byte(bad+"\n")); err != errReplayFormat {
			t.Errorf("reserved field %s", key)
		}
	}
	if _, err := r.results(t.Context(), []byte(line)); err == nil || err == errReplayCollision {
		t.Fatal("unterminated stream")
	}
	if _, err := replayObject(t.Context(), []byte(line)); err != errReplayFormat {
		t.Fatal("non-query object received query diagnostic")
	}
	for api, body := range map[string]string{
		"hits":              strings.Replace(replayHits, `{"service":"checkout"}`, line, 1),
		"stats_query":       strings.Replace(replayVector, `"region":"west"`, line[1:len(line)-1], 1),
		"stats_query_range": strings.Replace(replayMatrix, `"__name__":"events"`, line[1:len(line)-1], 1),
	} {
		if _, err := (replayRequest{api: api}).results(t.Context(), []byte(body)); err != errReplayFormat {
			t.Errorf("unexpected diagnostic for %s", api)
		}
	}
}

func TestReplayCollisionBudget(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := (replayRequest{api: "query"}).results(ctx, []byte(replayCollisionRow+"\n")); err != context.Canceled {
		t.Fatal(err)
	}
	// Count the object and both occurrences, even across row boundaries.
	for left, want := range map[int]error{4: errReplayFormat, 5: errReplayCollision} {
		d := replayDecoder{t.Context(), left}
		if _, err := d.queryRow([]byte("{}")); err != nil {
			t.Fatal(err)
		}
		if row, err := d.queryRow([]byte(replayCollisionRow)); row != nil || err != want {
			t.Errorf("budget %d: unexpected result", left)
		}
	}
	var labels strings.Builder
	for i := range 2000 {
		fmt.Fprintf(&labels, `,k%d="v"`, i)
	}
	for _, suffix := range []string{
		labels.String(),
		"," + strings.Repeat("k", 129) + `="v"`,
		`,other="` + strings.Repeat("v", maxRecordBytes) + `"`,
	} {
		if replayLabelMatches(`{k="a"`+suffix+"}", "k", "a") {
			t.Fatal("oversized stream labels")
		}
	}
}

func TestReplayCollisionCLI(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the replay CLI")
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "ovmigrate")
	build := exec.CommandContext(t.Context(), filepath.Join(runtime.GOROOT(), "bin", "go"), "build", "-mod=readonly", "-buildvcs=false", "-o", bin, "../../cmd/ovmigrate")
	build.Env = append(os.Environ(), "GOPROXY=off")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v %s", err, out)
	}
	path := replayPath(t, replayFile)
	for _, tc := range []struct {
		name, side, row, message string
		wantCalls                int32
	}{
		{"source", "source", replayCollisionRow, replayCollisionMessage, 2},
		{"destination", "destination", replayCollisionRow, replayCollisionMessage, 4},
		{"invalid labels", "source", `{"_stream":"{private=\"a\",private=\"b\"}","private":"a","private":"b"}`, errReplayFormat.Error(), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := func(name string) string {
				s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					calls.Add(1)
					if req.Method != "POST" || req.URL.Path != "/select/logsql/query" || req.FormValue("query") != "private-query" {
						t.Error("unexpected request")
					}
					replayHeaders(w.Header())
					w.Header().Set("X-Open-VLogs-Query-Scope", "full")
					w.Header().Set("X-Open-VLogs-Tenant", "8:2")
					io.WriteString(w, "{}\n")
					if tc.side == name {
						fmt.Fprintln(w, tc.row)
					}
				}))
				t.Cleanup(s.Close)
				return s.URL
			}
			src, dst := server("source"), server("destination")
			for _, json := range []bool{false, true} {
				cmd := exec.CommandContext(t.Context(), bin, "-source="+src, "-destination="+dst, "-replay-queries="+path, fmt.Sprintf("-json=%t", json))
				cmd.Env = []string{"HOME=" + dir}
				var diag bytes.Buffer
				cmd.Stderr = &diag
				out, err := cmd.Output()
				want := "replay complete=false equal=false compared=0 different=0\n"
				if json {
					want = `{"type":"summary","mode":"replay","complete":false,"equal":false,"compared":0,"different":0}` + "\n"
				}
				wantDiag := "ovmigrate: request 1 " + tc.side + ": " + tc.message + "\n"
				if err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 1 || string(out) != want || diag.String() != wantDiag {
					t.Fatalf("unexpected CLI result or disclosure (json=%t)", json)
				}
			}
			if calls.Load() != tc.wantCalls {
				t.Fatal("unexpected number of requests")
			}
		})
	}
}
