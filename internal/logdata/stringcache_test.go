package logdata

import (
	"bytes"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestStringCacheBounds(t *testing.T) {
	small := NewStringCache(3)
	if small.intern([]byte("four")) != "four" || small.used != 0 {
		t.Fatalf("max len was ignored: %d", small.used)
	}
	if small.intern([]byte("abc")) != "abc" || small.used != 3 {
		t.Fatalf("boundary rejected: %d", small.used)
	}
	if small.intern([]byte("abc")) != "abc" || small.used != 3 {
		t.Fatalf("counted a hit twice: %d", small.used)
	}
	small.StreamIdentity(Tenant{}, nil, nil)
	if small.used != 3 {
		t.Fatalf("cached oversize stream ID: %d", small.used)
	}

	c := NewStringCache(1 << 20)
	value := strings.Repeat("long", 1024)
	for i := range 1024 {
		v := fmt.Sprintf("%d-%s", i, value)
		if c.intern([]byte(v)) != v {
			t.Fatal("cached string mismatch")
		}
		fields := map[string]string{"service": v}
		tenant := Tenant{Account: uint32(i % 7)}
		labels, id := c.StreamIdentity(tenant, fields, []string{"service"})
		if labels != Stream(fields, []string{"service"}) || id != StreamID(tenant, labels) {
			t.Fatalf("stale identity on iteration %d", i)
		}
		if c.used > maxCachedBytes {
			t.Fatalf("unbounded cache: %d", c.used)
		}
	}
	assertCacheSize(t, c)
}

func assertCacheSize(t *testing.T, c *StringCache) {
	t.Helper()
	actual := 0
	for _, s := range c.values {
		actual += len(s)
	}
	for _, s := range c.streams {
		actual += len(s.labels) + len(s.id)
	}
	if actual != c.used || actual > maxCachedBytes || actual == 0 {
		t.Fatalf("retained %d bytes, accounted %d", actual, c.used)
	}
}

func TestStringCacheChangingPaths(t *testing.T) {
	c := NewStringCache(4096)
	inputs := []string{
		`{"aa":{"name":"00","type":"09"},"_msg":"03"}`,
		`{"bb":{"name":"10","type":"99"},"_msg":"07"}`,
		`{"bb":{"type":"changed","name":"04"},"_msg":"case"}`,
		`{"bb.name":"flat","bb":{"type":"red"}}`,
		`{"a.b":{"c":"nested"},"x":"value"}`,
		`{"a":{"b.c":"dotted"},"x":"next"}`,
		`{"🧪":{"名":"🙂","é":"combined"},"tag":"é"}`,
		`{"🚦":{"名":"汉字","é":"composed"},"tag":"é"}`,
	}
	inputs = append(inputs, sampleObjects...)
	for i := range 3 * len(inputs) {
		raw := []byte(inputs[i%len(inputs)])
		if !utf8.Valid(raw) {
			continue
		}
		want, wantErr := decodeJSON(raw, nil)
		got, stats, err := c.FlattenMeasured(raw, nil)
		clear(raw)
		if (err == nil) != (wantErr == nil) || !maps.Equal(got, want) {
			t.Fatalf("iteration %d: got %v, %v, want %v, %v", i, got, err, want, wantErr)
		}
		if stats.MaxNameLen > 0 {
			length := 0
			for k := range want {
				length = max(length, len(k))
			}
			if stats.MaxNameLen != length {
				t.Fatalf("longest name is %d bytes, got %d", length, stats.MaxNameLen)
			}
		}
		assertCacheSize(t, c)
	}
	// Fill the name half with long paths, then replace the same positions
	// with short keys. The byte limit must cover all slots at the same time.
	for _, width := range []int{3600, 2, 4090} {
		var b bytes.Buffer
		b.WriteByte('{')
		for i := range scalarMembers {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `"%s%d":true`, strings.Repeat("x", width), i)
		}
		b.WriteByte('}')
		got, err := c.FlattenJSON(b.Bytes(), nil)
		if err != nil || len(got) != scalarMembers {
			t.Fatalf("got %d fields of width %d: %v", len(got), width, err)
		}
		assertCacheSize(t, c)
	}
}

func TestStreamCacheChurn(t *testing.T) {
	cache := NewStringCache(500)
	keys := []string{"region", "service", "node", "名", "service"}
	fields := map[string]string{"service": "café", "名": "☕"}
	for i := range 2048 {
		tenant := Tenant{uint32(i % 13), uint32(i % 7)}
		if i%3 == 0 {
			delete(fields, "node")
		} else {
			fields["node"] = fmt.Sprintf("☁️-%03d", i%65)
		}
		if i%5 == 0 {
			delete(fields, "region")
		} else {
			fields["region"] = "Zürich"
		}
		selected := keys[:i%(len(keys)+1)]
		want := referenceStream(fields, selected)
		for range 2 {
			labels, id := cache.StreamIdentity(tenant, fields, selected)
			if labels != want || id != StreamID(tenant, want) {
				t.Fatalf("stale labels or wrong tenant on iteration %d: %s %s", i, labels, id)
			}
		}
		assertCacheSize(t, cache)
	}
}

// Reference spelling before appendStream. Match sorted order, key quoting,
// duplicate suppression and long labels byte-for-byte.
func referenceStream(fields map[string]string, keys []string) string {
	keys = slices.Clone(keys)
	slices.Sort(keys)
	parts := []string{}
	for i, k := range keys {
		v := fields[k]
		if v == "" || k == "" || i > 0 && keys[i-1] == k {
			continue
		}
		if strings.ContainsAny(k, ",={}\"\\\n\r") || strings.TrimSpace(k) != k {
			k = strconv.Quote(k)
		}
		parts = append(parts, k+"="+strconv.Quote(v))
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func TestStreamCacheRoundtrip(t *testing.T) {
	c := NewStringCache(500)
	fields := map[string]string{"": "ignored", "a=b": "\r\n", " b": "à", "node": "\x00x", "h": strings.Repeat("x", 700), "q": "", "region": "eu"}
	for _, keys := range [][]string{nil, {"b", "region", "region"}, {"node", "a=b", " b", "", "q", "missing"}, {"h"}, {"b", "h", "a=b", "region", "", "node", "q", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o"}} {
		copyOfKeys := slices.Clone(keys)
		want := referenceStream(fields, keys)
		if s := Stream(fields, keys); s != want {
			t.Errorf("got %q, want %q", s, want)
		}
		for _, tenant := range []Tenant{{}, {}, {Account: 2}, {Account: 2, Project: 3}, {}} {
			s, id := c.StreamIdentity(tenant, fields, keys)
			if s != want || id != StreamID(tenant, want) {
				t.Fatalf("wrong stream or tenant: %s %s", s, id)
			}
		}
		if !slices.Equal(keys, copyOfKeys) {
			t.Fatal("modified original stream fields")
		}
	}
}
