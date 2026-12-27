package ql

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/testoracle"
)

// Compare both endpoints of a field against the released HTTP implementation
// on ordinary synthetic inputs. Invalid syntax and arbitrary fuzz bytes are
// exercised only locally in compare_test.go.
func TestCompareExtremaReference(t *testing.T) {
	base, client := testoracle.StartWithFlags(t, "-inmemoryDataFlushInterval=1h")
	post := func(t *testing.T, path string, body io.Reader) []byte {
		t.Helper()
		res, err := client.Post(base+path, "application/stream+json", body)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(io.LimitReader(res.Body, 1<<20))
		if err != nil || res.StatusCode/100 != 2 {
			t.Fatalf("%s: %s %s %v", path, res.Status, data, err)
		}
		return data
	}
	fixtures := compareFixtures()
	const n = 256
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for i := range n {
		row := make(map[string]string, len(fixtures))
		for _, tc := range fixtures {
			row[tc.name] = tc.sample(i)
		}
		if err := enc.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	post(t, "/insert/jsonline", &body)
	// Wait for normal publication to readers before issuing a forced
	// flush. A newly inserted batch can be accepted but not yet visible.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var fields map[string]string
		data := post(t, "/select/logsql/query?query="+url.QueryEscape("* | stats count() n"), nil)
		if err := json.Unmarshal(data, &fields); err != nil {
			t.Fatal(err)
		}
		if fields["n"] == strconv.Itoa(n) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected %d rows before flush, read %s", n, data)
		}
		time.Sleep(50 * time.Millisecond)
	}
	check := func(t *testing.T) {
		for _, tc := range fixtures {
			t.Run(tc.name, func(t *testing.T) {
				lo, hi := tc.sample(0), tc.sample(0)
				for i := 1; i < n; i++ {
					s := tc.sample(i)
					if Compare(s, lo) < 0 {
						lo = s
					}
					if Compare(s, hi) > 0 {
						hi = s
					}
				}
				q := fmt.Sprintf("* | stats min(%s) lo, max(%s) hi, count() n", tc.name, tc.name)
				var fields map[string]string
				data := post(t, "/select/logsql/query?query="+url.QueryEscape(q), nil)
				if err := json.Unmarshal(data, &fields); err != nil {
					t.Fatal(err)
				}
				// Two differences from v1.56.0 predate the optimization. Pin
				// both results explicitly, without rewriting response values.
				wantLo, wantHi := lo, hi
				switch tc.name {
				case "IPv6":
					if hi != "2001:db8:8::100" {
						t.Fatalf("local address maximum changed: %q", hi)
					}
					wantHi = "2001:db8:8::ff"
				case "Float":
					if lo != "0.000" {
						t.Fatalf("local float spelling changed: %q", lo)
					}
					wantLo = "0"
				}
				if fields["n"] != strconv.Itoa(n) || fields["lo"] != wantLo || fields["hi"] != wantHi {
					t.Errorf("local [%q, %q], expected v1.56.0 [%q, %q], got %s", lo, hi, wantLo, wantHi, data)
				}
				if lo != wantLo || hi != wantHi {
					t.Logf("known difference: local [%q, %q], release [%q, %q]", lo, hi, wantLo, wantHi)
				}
			})
		}
	}
	t.Run("before_force_flush", check)
	post(t, "/internal/force_flush", nil)
	t.Run("after_force_flush", check)
}
