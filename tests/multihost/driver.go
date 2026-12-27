// Command multihost is the synthetic writer and independent verifier inside the relay VM.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const (
	source  = "http://192.0.2.2:9428"
	replica = "http://192.0.2.3:9428"
	relay   = "http://127.0.0.1:9429"
	total   = 64
)

var (
	start   time.Time
	tenants = []string{"7:9", "7:10"}
	client  = &http.Client{Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func require(ok bool, format string, values ...any) {
	if !ok {
		panic(fmt.Sprintf(format, values...))
	}
}

func waitFor(condition func() bool, desc string) {
	deadline := time.Now().Add(30 * time.Second)
	for !condition() {
		require(time.Now().Before(deadline), "timeout: %s", desc)
		time.Sleep(100 * time.Millisecond)
	}
}

func ready(url string) bool {
	resp, err := client.Get(url + "/ready")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == 200
}

func post(url, tenant, media, body string) ([]byte, http.Header) {
	req, err := http.NewRequest("POST", url, strings.NewReader(body))
	check(err)
	account, project, _ := strings.Cut(tenant, ":")
	req.Header.Set("AccountID", account)
	req.Header.Set("ProjectID", project)
	req.Header.Set("Content-Type", media)
	resp, err := client.Do(req)
	check(err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	check(err)
	h := resp.Header
	require(resp.StatusCode == 200 && h.Get("AccountID") == account && h.Get("ProjectID") == project &&
		h.Get("VL-Partial-Response") != "true" && h.Get("X-Open-VLogs-Error") == "",
		"%s: %s %v %.300s", url, resp.Status, h, data)
	return data, h
}

type row map[string]string

func encode(r row) string {
	b, err := json.Marshal(r)
	check(err)
	return string(b)
}

func event(tenant string, i int) row {
	return row{
		"_time": start.Add(time.Duration(i) * time.Nanosecond).Format(time.RFC3339Nano),
		"_msg":  fmt.Sprintf("synthetic %s\norder \"%d\" ⚙", tenant, i),
		"app":   "lab", "id": strconv.Itoa(i),
	}
}

func copies(i int) int {
	if i%4 == 0 {
		return 3
	}
	return 1
}

func insert(url, tenant string, i, n int) {
	body := strings.Repeat(encode(event(tenant, i))+"\n", n)
	_, h := post(url+"/insert/jsonline?_stream_fields=app", tenant, "application/stream+json", body)
	require(h.Get("X-Open-VLogs-Ingested") == strconv.Itoa(n) && h.Get("X-Open-VLogs-Skipped") == "0",
		"bad ACK for %s %d: %v", tenant, i, h)
}

// Never retry a writer request. Each recorded range consists entirely of confirmed inserts.
func write(first, end int) {
	ack := 0
	for i := first; i < end; i++ {
		for _, tenant := range tenants {
			insert(relay, tenant, i, copies(i))
			ack += copies(i)
		}
		time.Sleep(70 * time.Millisecond)
	}
	fmt.Printf("ACK ids=[%d,%d) tenants=%v occurrences=%d\n", first, end, tenants, ack)
}

func pending(want int) {
	var a, b int
	waitFor(func() bool {
		resp, err := client.Get(relay + "/metrics")
		check(err)
		defer resp.Body.Close()
		require(resp.StatusCode == 200, "metrics: %s", resp.Status)
		data, err := io.ReadAll(resp.Body)
		check(err)
		read := func(id string) int {
			key := "vlagent_remotewrite_pending_packets{url=\"" + id + ":secret-url\"} "
			_, value, ok := strings.Cut(string(data), key)
			require(ok, "missing %s", key)
			n, err := strconv.Atoi(strings.Fields(value)[0])
			check(err)
			return n
		}
		a, b = read("1"), read("2")
		return a == 0 && b == want
	}, fmt.Sprintf("pending packets 0/%d", want))
	fmt.Printf("PENDING source=%d replica=%d\n", a, b)
}

type dataset int

const (
	original dataset = iota
	seeded
	repaired
)

// Compare the entire tenant, including any unexpected events outside the repair window.
// Only the opaque server-assigned stream ID is excluded, after checking it is present.
func verify(url string, end int, state dataset) {
	for _, tenant := range []string{"7:9", "7:10", "8:9", "0:0"} {
		want := map[string]int{}
		add := func(i, n int) {
			r := event(tenant, i)
			r["_stream"] = `{app="lab"}`
			want[encode(r)] += n
		}
		if tenant == tenants[0] || tenant == tenants[1] {
			for i := 0; i < end; i++ {
				n := copies(i)
				if state == seeded && i == 0 {
					n--
				}
				add(i, n)
			}
			if state != original {
				add(total, 1)
			}
		}
		data, _ := post(url+"/select/logsql/query", tenant, "application/x-www-form-urlencoded", "query=*&allow_partial_response=0")
		got := map[string]int{}
		n := 0
		for line := range bytes.SplitSeq(bytes.TrimSpace(data), []byte("\n")) {
			if len(line) == 0 {
				continue
			}
			var r row
			check(json.Unmarshal(line, &r))
			require(r["_stream_id"] != "", "missing stream ID: %s", line)
			delete(r, "_stream_id")
			got[encode(r)]++
			n++
		}
		require(maps.Equal(got, want), "mismatch %s %s: got %d distinct, want %d; first rows %.400s", url, tenant, len(got), len(want), data)
		fmt.Printf("MATCH %s tenant=%s rows=%d distinct=%d\n", url, tenant, n, len(got))
	}
}

func migrate(tenant string, missing, ack int, options ...string) {
	args := []string{"-reconcile", "-require-source-scope", "-json", "-source", source, "-destination", replica,
		"-source-tenant", tenant, "-destination-tenant", tenant, "-start", start.Format(time.RFC3339Nano),
		"-end", start.Add(time.Minute).Format(time.RFC3339Nano), "-state", "/data/repair-" + tenant + ".json"}
	cmd := exec.Command("/bin/ovmigrate", append(args, options...)...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	check(err)
	lines := bytes.Split(bytes.TrimSpace(out), []byte("\n"))
	var s struct {
		Type                          string
		Complete                      bool
		Missing, Excess, Acknowledged int
	}
	check(json.Unmarshal(lines[len(lines)-1], &s))
	require(s.Type == "summary" && s.Complete && s.Missing == missing && s.Excess == 1 && s.Acknowledged == ack,
		"unexpected recovery %v: %s", options, out)
	fmt.Printf("RECONCILE %s %v missing=%d excess=%d appended=%d\n", tenant, options, s.Missing, s.Excess, s.Acknowledged)
}

func main() {
	require(len(os.Args) == 3 && os.Getppid() == 1 && os.Getenv("LAB_GUEST") == "relay", "guest-only command")
	epoch, err := strconv.ParseInt(os.Args[2], 10, 64)
	check(err)
	start = time.Unix(epoch, 123456789).UTC()
	phase := os.Args[1]
	for _, url := range []string{relay, source, replica} {
		if phase == "recover" && url == replica {
			continue
		}
		waitFor(func() bool { return ready(url) }, url)
	}
	switch phase {
	case "new":
		write(0, 8)
		pending(0)
		verify(source, 8, original)
		verify(replica, 8, original)
		fmt.Println("ARM_REPLICA_CRASH")
		time.Sleep(70 * time.Millisecond)
		write(8, 32)
		pending(48)
		verify(source, 32, original)
		fmt.Println("CUT_RELAY")
	case "recover":
		pending(48)
		write(32, 40)
		pending(64)
		verify(source, 40, original)
		fmt.Println("RESTORE_REPLICA")
		write(40, total)
		pending(0)
		verify(source, total, original)
		verify(replica, total, original)
	case "repair":
		pending(0)
		verify(source, total, original)
		verify(replica, 0, original)
		for _, tenant := range tenants {
			insert(replica, tenant, 0, 2)
			for i := 1; i < 16; i++ {
				insert(replica, tenant, i, copies(i))
			}
			insert(replica, tenant, total, 1)
		}
		verify(replica, 16, seeded)
		for _, tenant := range tenants {
			migrate(tenant, 73, 0)
			migrate(tenant, 0, 73, "-write")
		}
		verify(replica, total, repaired)
	case "verify":
		pending(0)
		verify(replica, total, repaired)
		for _, tenant := range tenants {
			_, err := os.Stat("/data/repair-" + tenant + ".json")
			check(err)
			migrate(tenant, 0, 0, "-write", "-resume")
			migrate(tenant, 0, 0, "-verify")
		}
		verify(source, total, original)
		verify(replica, total, repaired)
	default:
		panic(phase)
	}
}
