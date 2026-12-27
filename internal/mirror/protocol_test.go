package mirror

import "testing"

func TestTargets(t *testing.T) {
	for _, pair := range [][2]string{
		{"https://logs.example", "https://LOGS.example.:0443/"},
		{"http://logs.example:80/prefix", "http://logs.example/prefix/"},
		{"http://[0:0::1]", "http://[::1]:80"},
		{"https://[::ffff:127.0.0.1]:443", "https://127.0.0.1"},
		{"https://täst.example", "https://xn--tst-qla.example"},
	} {
		if _, err := Targets(pair[0], pair[1]); err == nil {
			t.Fatalf("equivalent roots accepted %q", pair)
		}
	}
	for _, bad := range []string{"ftp://server", "//server", "http://a:b@server", "http://server:65536", "http://server:0", "http://server:", "https://host/../prefix", "https://host/a%2Fb", "http://host?key", "http://host#part", "http://[fe80::1%25eth0]"} {
		if _, err := Targets("https://receiver", bad); err == nil {
			t.Fatalf("invalid receiver %s", bad)
		}
	}
	first, err := Targets("https://a:444", "https://b:443/proxy")
	second, err2 := Targets("https://B/proxy/", "https://a:444")
	if err != nil || err2 != nil || first != second || first[0] == first[1] {
		t.Fatal("pair identity", err, err2)
	}
}
