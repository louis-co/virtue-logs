package cluster

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

func TestBridgeStrictCompletion(t *testing.T) {
	o := store.ScanOptions{Start: 123456789, End: 123456790, AllowPartial: true}
	stamp := logdata.FormatTime(o.Start)
	streamID := logdata.StreamID(tenant, `{k="label"}`)
	row := fmt.Sprintf(`{"_time":%q,"_msg":"event","_stream":"{k=\"label\"}","_stream_id":%q,"k":"label","k":"value"}`+"\n", stamp, streamID)
	const count = "{\"bridge_count\":\"1\"}\n"
	key := "Bearer " + rand.Text()
	handler := func(failure string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			q := r.FormValue("query")
			if r.Method != "POST" || r.URL.Path != "/prefix/select/logsql/query" || r.Header.Get("Authorization") != key || r.Header.Get("AccountID") != "4" || r.Header.Get("ProjectID") != "14" || r.FormValue("allow_partial_response") != "0" || r.FormValue("start") != stamp || r.FormValue("end") != logdata.FormatTime(o.End) || (q != "*" && q != bridgeCount) || len(r.Form) != 5 {
				t.Error("unexpected bridge request")
			}
			h := w.Header()
			h.Set("Content-Type", "application/stream+json")
			h.Set("VL-Partial-Response", "false")
			tenant.SetHeaders(h)
			if failure != "unmarked" {
				h.Set("X-Open-VLogs-Query-Scope", "full")
				h.Set("X-Open-VLogs-Tenant", tenant.String())
			}
			if q == bridgeCount {
				switch failure {
				case "count-mismatch":
					fmt.Fprintln(w, `{"bridge_count":"2"}`)
				case "count-duplicate":
					fmt.Fprintln(w, `{"bridge_count":"0","bridge_count":"1"}`)
				case "count-error":
					fmt.Fprintln(w, `{"error":"failed"}`)
				case "count-limit":
					fmt.Fprintln(w, `{"bridge_count":"50000"}`)
				case "count-partial":
					h.Set("VL-Partial-Response", "true")
					io.WriteString(w, count)
				case "count-trailer":
					h.Add("Trailer", "X-Open-VLogs-Error")
					io.WriteString(w, count)
					h.Set("X-Open-VLogs-Error", "incomplete")
				default:
					io.WriteString(w, count)
				}
				return
			}
			data := row
			switch failure {
			case "missing":
				h.Del("VL-Partial-Response")
			case "partial":
				h.Set("VL-Partial-Response", "true")
			case "unknown":
				h.Set("VL-Partial-Response", "unknown")
			case "ambiguous":
				h.Add("VL-Partial-Response", "false")
			case "range":
				h.Set("Content-Range", "bytes 0-9/100")
			case "scope":
				h.Set("X-Open-VLogs-Query-Scope", "restricted")
			case "scope-tenant":
				h.Set("X-Open-VLogs-Tenant", "3:14")
			case "tenant":
				h.Set("ProjectID", "9")
			case "duplicate-tenant":
				h.Add("AccountID", "4")
			case "no-tenant":
				h.Del("AccountID")
			case "html":
				h.Set("Content-Type", "text/html")
			case "trailer", "partial-trailer", "tenant-trailer":
				k := map[string]string{"trailer": "X-Open-VLogs-Error", "partial-trailer": "VL-Partial-Response", "tenant-trailer": "ProjectID"}[failure]
				h.Add("Trailer", k)
				io.WriteString(w, row)
				h.Set(k, "failed")
				return
			case "redirect":
				http.Redirect(w, r, "/unexpected", 307)
				return
			case "error":
				http.Error(w, "sensitive upstream error", 500)
				return
			case "timeout":
				w.WriteHeader(504)
				return
			case "stalled":
				w.WriteHeader(200)
				w.(http.Flusher).Flush()
				<-r.Context().Done()
				return
			case "malformed":
				data = "{\n"
			case "truncated":
				h.Set("Content-Length", "4096")
			case "unterminated":
				data = strings.TrimSuffix(row, "\n")
			case "end":
				data = strings.Replace(row, stamp, logdata.FormatTime(o.End), 1)
			case "precision":
				data = strings.Replace(row, stamp, strings.TrimSuffix(stamp, "Z")+"1Z", 1)
			case "wrong-id":
				data = strings.Replace(row, streamID, logdata.StreamID(logdata.Tenant{}, "{}"), 1)
			case "duplicate":
				data = strings.Replace(row, `"k":"label"`, `"k":"unrelated"`, 1)
			case "extra":
				data += row
			case "missing-row":
				data = ""
			}
			io.WriteString(w, data)
		}
	}
	first := httptest.NewServer(handler(""))
	defer first.Close()
	for _, failure := range strings.Fields("success count-mismatch count-duplicate count-error count-limit count-partial count-trailer unmarked missing partial unknown ambiguous range scope scope-tenant tenant duplicate-tenant no-tenant html trailer partial-trailer tenant-trailer redirect error timeout stalled malformed truncated unterminated end precision wrong-id duplicate extra missing-row") {
		t.Run(failure, func(t *testing.T) {
			second := httptest.NewServer(handler(failure))
			defer second.Close()
			p := Profile{Authorization: func() (string, error) { return key, nil }}
			cfg := BridgeConfig{VictoriaLogs: []string{first.URL + "/prefix"}, OpenVLogs: []string{second.URL + "/prefix"}, Profiles: []Profile{p, p}}
			if failure == "stalled" {
				cfg.Timeout = 150 * time.Millisecond
			}
			b, err := NewReadBridge(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer b.Close()
			var rows []logdata.Row
			err = b.Scan(t.Context(), tenant, o, func(batch []logdata.Row) error { rows = append(rows, batch...); return nil })
			switch failure {
			case "success":
				if err != nil || len(rows) != 2 || rows[0].Fields["k"] != "value" || rows[1].Fields["_stream"] != `{k="label"}` {
					t.Fatal(err, rows)
				}
				return
			case "count-limit":
				if !errors.Is(err, errBridgeLimit) {
					t.Fatal(err)
				}
			case "timeout", "stalled":
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatal(err)
				}
			default:
				if !errors.Is(err, errBridgeResponse) {
					t.Fatal(err)
				}
			}
			if len(rows) != 0 {
				t.Error("released rows from an incomplete read")
			}
		})
	}
}
