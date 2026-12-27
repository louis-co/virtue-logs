package ingest

import (
	"bytes"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// TestJSONReferenceCompatibility is opt-in. It exercises a supplied release
// binary through HTTP, without importing source, contacting an existing
// database or downloading anything. All inputs are the synthetic fixtures.
func TestJSONReferenceCompatibility(t *testing.T) {
	base, client := testoracle.Start(t)
	for i, tc := range jsonSenderCases(t) {
		t.Run(tc.Name, func(t *testing.T) {
			headers := maps.Clone(tc.Headers)
			headers["AccountID"] = strconv.Itoa(i + 1)
			headers["ProjectID"] = "7"
			body := tc.body(t)
			h := newJSONReceiver(&Server{})
			w := h.request(t, "POST", tc.Path, string(body), headers)
			ref := func(method, path string, src []byte, headers map[string]string) (int, []byte) {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), method, base+path, bytes.NewReader(src))
				if err != nil {
					t.Fatal(err)
				}
				for k, v := range headers {
					req.Header.Set(k, v)
				}
				res, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer res.Body.Close()
				content, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
				if err != nil {
					t.Fatal(err)
				}
				return res.StatusCode, content
			}
			status, reply := ref("POST", tc.Path, jsonCompressed(t, body, headers["Content-Encoding"]), headers)
			if status != tc.Status || w.Code != status || len(h.rows) != 1 {
				t.Fatalf("reference HTTP %d %s, local HTTP %d %s, %d local rows", status, reply, w.Code, w.Body.String(), len(h.rows))
			}
			if !strings.Contains(tc.Path, "/_bulk") && !bytes.Equal(bytes.TrimSpace(reply), bytes.TrimSpace(w.Body.Bytes())) {
				t.Fatalf("reference reply %q, local %q", reply, w.Body.String())
			}
			if code, reply := ref("POST", "/internal/force_flush", nil, nil); code/100 != 2 {
				t.Fatalf("reference flush %d %s", code, reply)
			}
			status, data := ref("GET", "/select/logsql/query?query=%2A", nil, map[string]string{"AccountID": headers["AccountID"], "ProjectID": headers["ProjectID"]})
			var want map[string]string
			// Unmarshaling exactly one object rejects both missing and duplicate rows.
			if status != 200 || json.Unmarshal(data, &want) != nil {
				t.Fatalf("reference query: HTTP %d %s", status, data)
			}
			got := maps.Clone(h.rows[0].Fields)
			// Identifiers are opaque and local to each database.
			delete(got, "_stream_id")
			delete(want, "_stream_id")
			if !maps.Equal(got, want) {
				t.Fatalf("reference row %v, local row %v", want, got)
			}
		})
	}
}
