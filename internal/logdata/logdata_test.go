package logdata

import (
	"encoding/json"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestPrecision(t *testing.T) {
	now := time.Unix(420, 0)
	for raw, want := range map[string]int64{
		"1798200000.123456789": 1798200000123456789, "1798200000123.456789": 1798200000123456789,
		"1798200000123456.789": 1798200000123456789, "1798200000123456789": 1798200000123456789,
		"2026-12-25T12:00:00.123456789Z": 1798200000123456789, "2026-12-25 14:00:00.123456789+02:00": 1798200000123456789,
		"2026-12-25T13:00:00.123456789+0100": 1798200000123456789,
		"0":                                  now.UnixNano(), "-": now.UnixNano(), "": now.UnixNano(), "-1.5": -1500000000,
	} {
		got, err := ParseTime(raw, now)
		if err != nil || got != want {
			t.Errorf("%s: got %d, %v, want %d", raw, got, err, want)
		}
	}
	for _, bad := range []string{"oops", "1798200000.1f", "3031-12-25T02:00:00Z", "9999999999999999999", "9999-99-99", "123."} {
		if _, err := ParseTime(bad, now); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

func TestFlatten(t *testing.T) {
	got, err := FlattenJSON([]byte(`{"client":{"id":1234567890123456789,"os":{"name":"a"}},"list":[false, 2, 3],"x":null,"ok":false,"no":"","aa":1e-6}`), map[string]bool{"client.os": true})
	want := map[string]string{"client.id": "1234567890123456789", "client.os": `{"name":"a"}`, "list": "[false,2,3]", "ok": "false", "aa": "1e-6"}
	if err != nil || !maps.Equal(got, want) {
		t.Fatalf("%#v %v", got, err)
	}
	for _, bad := range []string{`{"a.b":1,"a":{"b":2}}`, `{"q":"ok"}true`, "null", "[]", "{}{}", "{}x"} {
		if _, err := FlattenJSON([]byte(bad), nil); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestStreamIdentity(t *testing.T) {
	labels := map[string]string{"job": "payments", "host.name": "api-2", "ns": "a\"b\n", "with=equal": "x"}
	keys := []string{"ns", "host.name", "job", "ns", "with=equal", "absent"}
	s := Stream(labels, keys)
	m, err := ParseStream(s)
	if err != nil || !maps.Equal(labels, m) {
		t.Fatalf("%s %#v %v", s, m, err)
	}
	if keys[0] != "ns" || !strings.HasPrefix(s, "{host.name=") {
		t.Fatal(s, keys)
	}
	x := StreamID(Tenant{5, 9}, s)
	if len(x) != 48 || x == StreamID(Tenant{5, 10}, s) || !strings.HasPrefix(x, "0000000500000009") {
		t.Fatal(x)
	}
	for _, bad := range []string{"", "{}", "bad", "{x=4}", "{x=}", `{x="a",x="b"}`, `{z="a",}`} {
		_, err := ParseStream(bad)
		if (err == nil) != (bad == "{}") {
			t.Errorf("%q => %v", bad, err)
		}
	}
}

func TestTenants(t *testing.T) {
	h := http.Header{}
	for _, s := range []string{"-1", "1.2", "4294967296", "abcd"} {
		h.Set("AccountID", s)
		if _, err := TenantFromHeader(h); err == nil {
			t.Error("accepted", s)
		}
	}
	want := Tenant{4294967295, 0}
	want.SetHeaders(h)
	got, err := TenantFromHeader(h)
	if err != nil || got != want {
		t.Fatal(got, err)
	}
	h.Add("ProjectID", "2")
	if _, err := TenantFromHeader(h); err == nil {
		t.Error("accepted duplicate tenant")
	}
	b, _ := json.Marshal(got)
	if string(b) != `{"account_id":4294967295,"project_id":0}` {
		t.Fatal(string(b))
	}
}

func FuzzStream(f *testing.F) {
	f.Add("a,b", "abc\nxyz")
	f.Fuzz(func(t *testing.T, key, value string) {
		if key == "" || value == "" {
			return
		}
		out := Stream(map[string]string{key: value}, []string{key})
		got, err := ParseStream(out)
		if err != nil || got[key] != value {
			t.Fatalf("%q %q %v", out, got, err)
		}
	})
}
