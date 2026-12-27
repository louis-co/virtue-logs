package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

type packingTest struct {
	body      []byte
	query     string
	configure func(*Server, *http.Request)
	failAt    int
}

type packingOutcome struct {
	header     http.Header
	body       string
	code       int
	tenants    []logdata.Tenant
	writes     [][]logdata.Row
	debug      []logdata.Row
	metrics    Metrics
	flushCount uint64
	clocks     int
}

func verifyPackedBatch(t *testing.T, tenant logdata.Tenant, p *logdata.PackedRows) []logdata.Row {
	t.Helper()
	names := make(map[string]bool)
	if len(p.Names) > 65535 || len(p.Rows) == 0 || len(p.Rows) > 1024 {
		t.Fatalf("invalid packed batch, %d names for %d rows", len(p.Names), len(p.Rows))
	}
	for _, name := range p.Names {
		if name == "" || len(name) > 128 || name == "_time" || name == "_stream_id" || !utf8.ValidString(name) || names[name] {
			t.Fatalf("bad dictionary entry %q", name)
		}
		names[name] = true
	}
	var field, offset uint32
	var size int
	for i, r := range p.Rows {
		if r.End <= field || r.End-field > 2004 || int(r.End) > len(p.Fields) || r.Size > 2<<20 || size >= 4<<20 {
			t.Fatalf("invalid row %d boundaries %+v", i, r)
		}
		size += int(r.Size)
		seen := make(map[string]bool)
		for _, f := range p.Fields[field:r.End] {
			if int(f.Name) >= len(p.Names) || seen[p.Names[f.Name]] ||
				f.End <= offset || int(f.End) > len(p.Data) || !utf8.Valid(p.Data[offset:f.End]) {
				t.Fatalf("invalid span in row %d: %+v, start %d", i, f, offset)
			}
			seen[p.Names[f.Name]] = true
			offset = f.End
		}
		if !seen["_stream"] || !seen["_msg"] {
			t.Fatalf("row %d missing a canonical field", i)
		}
		field = r.End
	}
	if int(field) != len(p.Fields) || int(offset) != len(p.Data) {
		t.Fatal("trailing partial row")
	}
	rows := p.Expand(tenant)
	for i, r := range rows {
		if got := r.Size(); got != int(p.Rows[i].Size) {
			t.Fatalf("row %d size %d, want %d", i, p.Rows[i].Size, got)
		}
	}
	return rows
}

func (c packingTest) run(t *testing.T, packed bool) (packingOutcome, []int) {
	t.Helper()
	var out packingOutcome
	s := &Server{}
	s.Now = func() time.Time {
		out.clocks++
		return time.Unix(1798200000, int64(out.clocks))
	}
	s.Debug = func(_ logdata.Tenant, r logdata.Row) { out.debug = append(out.debug, r) }
	var captured []*logdata.PackedRows
	sink := func(tenant logdata.Tenant, rows []logdata.Row, p *logdata.PackedRows) error {
		out.tenants = append(out.tenants, tenant)
		out.writes = append(out.writes, rows)
		captured = append(captured, p)
		if c.failAt == len(captured) {
			return errors.New("durability failure")
		}
		return nil
	}
	s.Write = func(_ context.Context, tenant logdata.Tenant, rows []logdata.Row) error {
		return sink(tenant, rows, nil)
	}
	if packed {
		s.WritePacked = func(_ context.Context, tenant logdata.Tenant, p *logdata.PackedRows) error {
			return sink(tenant, nil, p)
		}
	}
	data := bytes.Clone(c.body)
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/insert/jsonline"+c.query, bytes.NewReader(data))
	logdata.Tenant{Account: 35, Project: 42}.SetHeaders(r.Header)
	if c.configure != nil {
		c.configure(s, r)
	}
	mux := http.NewServeMux()
	s.RegisterJSON(mux)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)

	// Wait until every write has completed before dereferencing any returned
	// batch. Buffers aliased to the next read or flush would be corrupted.
	clear(data)
	var packedSizes []int
	for i, p := range captured {
		if p != nil {
			out.writes[i] = verifyPackedBatch(t, out.tenants[i], p)
			packedSizes = append(packedSizes, len(p.Rows))
		}
	}
	out.metrics = s.Metrics()["jsonline"]
	out.flushCount, _ = s.FlushStats("jsonline")
	out.code, out.header, out.body = w.Code, w.Header(), w.Body.String()
	return out, packedSizes
}

func (c packingTest) compare(t *testing.T, packedSizes ...int) packingOutcome {
	t.Helper()
	want, _ := c.run(t, false)
	got, actualPacked := c.run(t, true)
	if !slices.Equal(actualPacked, packedSizes) {
		t.Fatalf("packed write sizes %v, want %v", actualPacked, packedSizes)
	}
	if len(want.writes) != len(got.writes) {
		t.Fatalf("got %d writes, expected %d", len(got.writes), len(want.writes))
	}
	for i, rows := range want.writes {
		if len(rows) != len(got.writes[i]) {
			t.Fatalf("write %d has %d rows, expected %d", i, len(got.writes[i]), len(rows))
		}
		for j, r := range rows {
			other := got.writes[i][j]
			if r.Time != other.Time || !maps.Equal(r.Fields, other.Fields) {
				t.Fatalf("write %d row %d differs, got %.1024v want %.1024v", i, j, other, r)
			}
		}
	}
	save := got.writes
	want.writes, got.writes = nil, nil
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("HTTP response, counters, or timestamps changed: got %+v, want %+v", got, want)
	}
	got.writes = save
	return got
}

func TestPackedJSONWorkloads(t *testing.T) {
	for _, kind := range []string{"Service", "Sparse", "Wide", "WidePlus"} {
		t.Run(kind, func(t *testing.T) {
			c := packingTest{body: jsonWorkload(kind, 1107), query: "?_stream_fields=service,region"}
			c.compare(t, 1024, 83)
		})
	}
}

func TestPackedJSONAliases(t *testing.T) {
	const body = `{"@timestamp":"1969-12-31T23:59:59.999999900Z","event":{"body":"こんにちは"},"service":"🦦","site":"Zürich","node":"n1","n":-1.234e-5}
{"event":{"body":"ok"},"service":"tracing","site":"東京","@timestamp":1798200000.123456789,"node":true,"n":9007199254740993}
{"_time":1798200000123456789,"_msg":"fallback","a":{"b":1},"node":null}
{"event":{"body":false},"x":{"b":2},"node":"","same.path":3,"service":"line separator"}
{"@timestamp":"-","event":{"body":""},"n":-0}
{"n":0,"bad=key":"é","site":1.20e+20,"n2":null}
{"@timestamp":"bad","bad":1}
{"@timestamp":"0000-01-01T00:00:00Z"}
{"@timestamp":null,"_time":0,"service":"r","event":{"body":null}}
{}
`
	c := packingTest{
		body:  []byte(body),
		query: "?_stream_fields=service,site,node&_stream_fields=service,event.body,%40timestamp,bad%3Dkey",
		configure: func(s *Server, r *http.Request) {
			s.DefaultMsg = "fallback 🌎"
			r.Header.Set("VL-Msg-Field", "event.body")
			r.Header.Set("VL-Time-Field", "@timestamp")
			r.ContentLength = -1
		},
	}
	got := c.compare(t, 8)
	if got.metrics.Invalid != 2 || got.metrics.Ingested != 8 {
		t.Fatalf("wrong counts %+v", got.metrics)
	}
}

func TestPackedJSONChangingSchema(t *testing.T) {
	// Change nesting, parent name, value types and leaf order. No two lines
	// need the same field order, even after a position held an object.
	rng := rand.New(rand.NewPCG(326, 2))
	var buf bytes.Buffer
	for i := range 2101 {
		parts := []string{
			fmt.Sprintf(`"svc":"s%d"`, rng.IntN(50)),
			fmt.Sprintf(`"ts":%d`, int64(1_650_000_000_000_000_000)+int64(i)*1000),
			fmt.Sprintf(`"body":"log №%d"`, i),
			fmt.Sprintf(`"k%d":%d`, rng.IntN(250), rng.IntN(200)),
			fmt.Sprintf(`"p%d":{"k":%d,"child":{"name":"é"}}`, rng.IntN(8), i),
			[]string{`"d.e":true`, `"d":{"e":"01"}`, `"d":{"e":null}`, `"d":"42"`, `"d":{"e":""}`}[rng.IntN(5)],
		}
		rng.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })
		fmt.Fprintf(&buf, "{%s}\n", strings.Join(parts, ","))
	}
	c := packingTest{body: buf.Bytes(), query: "?_msg_field=body&_time_field=ts&_stream_fields=p1.child.name,d.e,svc"}
	c.compare(t, 1024, 1024, 53)
}

func TestPackedJSONFallback(t *testing.T) {
	base := []byte("{\"_msg\":\"first\",\"api\":\"edge\"}\n")
	pair := bytes.Repeat(base, 2)
	query := "?_stream_fields=service,site,api"
	for _, suffix := range []string{
		"&extra_fields=api=forced", "&preserve_json_keys=api", "&ignore_fields=api",
		"&decolorize_fields=_msg", "&_msg_field=a,b", "&_time_field=a,b", "&_stream_fields=_msg",
		"&_msg_field=_time", "&_time_field=_msg", "&_msg_field=a&_time_field=a",
		"&_stream_fields=" + strings.Repeat("x,", 40) + "y",
	} {
		t.Run(suffix, func(t *testing.T) {
			c := packingTest{body: pair, query: query + suffix}
			c.compare(t)
		})
	}
	for _, second := range []string{
		`{"a":[1,{"nested":true}],"b":"new"}`, `{"a":"first","a":"last"}`,
		`{"obj":{"old":1},"obj":{"new":2}}`, `{"obj":1,"obj":null}`,
		`{"a":"1","\u0061":"2"}`, `{"b\u006fdy":"hi"}`,
		`{"a":[[1,2]]}`, `{"":"dropped","ok":true}`, `{"_stream_id":"not_trusted"}`,
		`{"_stream":"{}","_msg":"replayed"}`, `{"_msg":"before","body":"after"}`,
		`{"a":{"b":{"c":{"d":{"e":{"f":{"g":{"h":{"i":true}}}}}}}}}`,
	} {
		t.Run(second, func(t *testing.T) {
			c := packingTest{body: []byte(string(base) + second + "\n" + string(base)), query: query + "&_msg_field=body&_time_field=ts"}
			got := c.compare(t)
			if got.metrics.Ingested != 3 {
				t.Fatalf("fallback lost rows: %+v", got.metrics)
			}
		})
	}
	debug := packingTest{body: pair, query: "?debug=1"}
	if got := debug.compare(t); got.metrics.Debug != 2 || len(got.debug) != 2 {
		t.Fatal("debug was not isolated")
	}
	policy := packingTest{body: pair, query: query, configure: func(_ *Server, r *http.Request) {
		*r = *r.WithContext(WithWritePolicy(r.Context(), logdata.Tenant{Project: 9}, map[string]string{"api": "forced"}))
	}}
	if got := policy.compare(t); got.tenants[0].Project != 9 || got.writes[0][0].Fields["api"] != "forced" {
		t.Fatal("write policy was not applied")
	}
}

func TestPackedJSONInvalidRows(t *testing.T) {
	for _, invalid := range []string{
		`{"a.b":"one","a":{"b":"two"}}`, `{"a":{"b":2},"a.b":1}`,
		`{"a":1,"a":1,}`, `{"ts":"bad"}`,
		`{"` + strings.Repeat("x", 129) + `":true}`, `{"a":{"` + strings.Repeat("x", 127) + `":true}}`,
		`{"msg":"` + string([]byte{0xff}) + `"}`, `{"value":-0.}`, `{}{}`,
		`{"a":1,"b":2,"c":3}`,
	} {
		t.Run(invalid, func(t *testing.T) {
			c := packingTest{body: []byte(invalid), query: "?_time_field=ts", configure: func(s *Server, r *http.Request) { s.MaxFields = 2; r.ContentLength = -1 }}
			got := c.compare(t)
			if got.code != 400 || got.metrics.Invalid != 1 {
				t.Fatalf("expected one error, got %+v", got)
			}
		})
	}
}

func TestPackedJSONBoundaries(t *testing.T) {
	const good = "{\"_msg\":\"ok\"}\n"
	for _, test := range []struct {
		name   string
		body   string
		failAt int
		packed []int
	}{
		{"lateArray", strings.Repeat(good, 1023) + "{\"a\":[1,2]}\n" + strings.Repeat(good, 1025), 0, []int{1024, 1024, 1}},
		{"lateNestedArray", strings.Repeat(good, 1023) + "{\"a\":[[1,2]]}\n" + strings.Repeat(good, 1025), 0, []int{1024, 1}},
		{"skippedLine", strings.Repeat(good, 1023) + "{\n" + good + good, 0, []int{1024, 1}},
		{"sticky", strings.Repeat(good, 3000), 2, []int{1024, 1024}},
		{"stickyAfterExpansion", strings.Repeat(good, 2011) + "{\"a\":[{}]}\n" + strings.Repeat(good, 2010), 2, []int{1024}},
		{"failedFinal", strings.Repeat(good, 17), 1, []int{17}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := packingTest{body: []byte(test.body), failAt: test.failAt}
			got := c.compare(t, test.packed...)
			if test.failAt > 0 && (got.code != 503 || got.metrics.Failures == 0 || len(got.writes) != test.failAt) {
				t.Fatalf("failed write was not sticky, metrics %+v", got.metrics)
			}
		})
	}
	t.Run("bytes", func(t *testing.T) {
		line := `{"_msg":"` + strings.Repeat("x", 128<<10) + `"}` + "\n"
		c := packingTest{body: []byte(strings.Repeat(line, 34))}
		c.compare(t, 32, 2)
	})
	t.Run("lineLimit", func(t *testing.T) {
		c := packingTest{body: []byte(good + strings.Repeat("x", 260000) + "\n" + good), configure: func(s *Server, _ *http.Request) { s.MaxLineBytes = 64 }}
		if got := c.compare(t, 2); got.metrics.Invalid != 1 {
			t.Fatal(got.metrics)
		}
	})
	t.Run("normalizedLimit", func(t *testing.T) {
		line := `{"_msg":"hi","service":"` + strings.Repeat("x", 1<<20) + `"}` + "\n"
		c := packingTest{body: []byte(good + line + good), query: "?_stream_fields=service", configure: func(s *Server, _ *http.Request) { s.MaxLineBytes = 2 << 20 }}
		if got := c.compare(t, 2); got.metrics.Invalid != 1 {
			t.Fatal(got.metrics)
		}
	})
	t.Run("dictionary", func(t *testing.T) {
		var buf bytes.Buffer
		for i := range 1031 {
			buf.WriteByte('{')
			for j := range 5 {
				if j != 0 {
					buf.WriteByte(',')
				}
				fmt.Fprintf(&buf, `"field_%d":true`, i*5+j)
			}
			buf.WriteString("}\n")
		}
		c := packingTest{body: buf.Bytes()}
		c.compare(t, 7)
	})
}

func TestPackedJSONCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := &Server{WritePacked: func(context.Context, logdata.Tenant, *logdata.PackedRows) error {
		t.Fatal("canceled batch was written")
		return nil
	}}
	b := s.NewBatch(ctx, "jsonline", logdata.Tenant{}, Options{})
	b.packer = b.jsonPacker(-1)
	if err := b.addJSONLine([]byte(`{"body":"ok"}`)); err != nil {
		t.Fatal(err)
	}
	cancel()
	err := b.addJSONLine([]byte(`{"body":"late"}`))
	if !errors.Is(err, context.Canceled) || !errors.Is(b.Flush(), context.Canceled) || s.Metrics()["jsonline"].Ingested != 0 {
		t.Fatalf("unexpected write on cancellation: %v", err)
	}
}

func TestPackedJSONNoAliasesAfterReturn(t *testing.T) {
	tenant := logdata.Tenant{Account: 3, Project: 4}
	var saved []*logdata.PackedRows
	s := &Server{WritePacked: func(_ context.Context, _ logdata.Tenant, p *logdata.PackedRows) error {
		saved = append(saved, p)
		return nil
	}}
	b := s.NewBatch(t.Context(), "jsonline", tenant, Options{StreamFields: []string{"svc"}})
	b.packer = b.jsonPacker(-1)
	var buf [256]byte
	for i := range 2200 {
		line := fmt.Appendf(buf[:0], `{"svc":"svc%d","_msg":"row%d","k%d":"v"}`, i, i, i%21)
		if err := b.addJSONLine(line); err != nil {
			t.Fatal(err)
		}
		clear(line)
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	if len(saved) != 3 {
		t.Fatalf("unexpected writes %d", len(saved))
	}
	n := 0
	for _, p := range saved {
		for _, r := range verifyPackedBatch(t, tenant, p) {
			if r.Fields["_msg"] != "row"+strconv.Itoa(n) || r.Fields["k"+strconv.Itoa(n%21)] != "v" ||
				r.Fields["_stream"] != fmt.Sprintf(`{svc="svc%d"}`, n) {
				t.Fatalf("row %d was modified: %v", n, r)
			}
			n++
		}
	}
}

func TestPackedJSONFraming(t *testing.T) {
	for _, ending := range []string{"", "\n", "\r\n"} {
		c := packingTest{body: []byte(`{"_msg":"hi"}` + ending)}
		c.compare(t) // no plan for a known one-record request
		c.configure = func(_ *Server, r *http.Request) { r.ContentLength = -1 }
		c.compare(t, 1)
	}
	body := jsonWorkload("Service", 2090)
	c := packingTest{body: telemetryGzip(t, body), query: "?_stream_fields=region,service", configure: func(_ *Server, r *http.Request) { r.Header.Set("Content-Encoding", "gzip") }}
	c.compare(t, 1024, 1024, 42)
	// A missing final newline or misleading transfer length must not change
	// the total number of accepted events.
	c = packingTest{body: bytes.TrimSuffix(body, []byte{'\n'}), configure: func(_ *Server, r *http.Request) { r.ContentLength = 1 }}
	c.compare(t, 1024, 1024, 42)
}

func TestPackedJSONPreviewIsWriteFree(t *testing.T) {
	s := &Server{
		Write: func(context.Context, logdata.Tenant, []logdata.Row) error { t.Fatal("preview wrote rows"); return nil },
		WritePacked: func(context.Context, logdata.Tenant, *logdata.PackedRows) error {
			t.Fatal("preview wrote a packed batch")
			return nil
		},
	}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/preview/jsonline?_stream_fields=region,service", bytes.NewReader(jsonWorkload("Service", 3)))
	r.SetPathValue("source", "jsonline")
	w := httptest.NewRecorder()
	s.PreviewHandler(nil)(w, r)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"parsed":3`) || len(s.Metrics()) != 0 {
		t.Fatalf("unexpected preview: HTTP %d %.512s metrics %+v", w.Code, w.Body.String(), s.Metrics())
	}
}

func TestPackedJSONKeyHints(t *testing.T) {
	valid := []string{
		`{"service":"edge","a":{"b":1},"attrs":{"node":"n1"}}`,
		`{"service2":"new","a.b":2,"other":{"node":"n2"}}`,
		`{"service":"x","a":{"b":3},"attrs":{"node":"n3"}}`,
		`{"service":"y","b":{"b":4},"attrs":{"zone":"n4"}}`,
		`{"service":"z","b":{"b":5},"attrs":{"zone":"n5"}}`,
		`{"service":"w","b":{"b":6},"attrs":{"zone":"n6"}}`,
	}
	body := strings.Join(valid, "\n")
	c := packingTest{body: []byte(body), query: "?_stream_fields=service,a.b,attrs.node,other.node"}
	c.compare(t, len(valid))
	for _, late := range []string{
		`{"service":"w","service":"last"}`,
		`{"service":"w","b":{"b":null},"b":{}}`,
		`{"service":"w","b":{"b":null,"b":true}}`,
		`{"service":"w","\u0073ervice":"last"}`,
		`{"service":"w","b":{"b":""},"b":{"c":1}}`,
	} {
		c.body = []byte(body + "\n" + late)
		if got := c.compare(t); got.metrics.Ingested != uint64(len(valid)+1) {
			t.Fatalf("unexpected counts: %+v", got.metrics)
		}
	}
	for _, malformed := range []string{
		`{"serviceX:"w"}`, `{"service\"w"}`, `{"service":"w","b":{"b":true},"b.b":true}`,
		`{"service":"w","b":{"b":true},"attrs":{"zone":"n6"}X}`,
		`{"service":"w","b":{"b":true},"attrs":{"zone":"n6"}`,
	} {
		c.body = []byte(body + "\n" + malformed)
		if got := c.compare(t, len(valid)); got.metrics.Invalid != 1 {
			t.Fatalf("unexpected counts: %+v", got.metrics)
		}
	}
}

func TestPackedJSONSmallTail(t *testing.T) {
	body := jsonWorkload("Service", 1025)
	var writes int
	s := &Server{WritePacked: func(_ context.Context, _ logdata.Tenant, p *logdata.PackedRows) error {
		writes++
		if writes == 2 && (len(p.Rows) != 1 || cap(p.Rows) > 4 || cap(p.Data) > 4096 || cap(p.Fields) > 64) {
			t.Fatalf("one event retained a full reservation: rows %d/%d bytes %d/%d fields %d/%d",
				len(p.Rows), cap(p.Rows), len(p.Data), cap(p.Data), len(p.Fields), cap(p.Fields))
		}
		return nil
	}}
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/insert/jsonline?_stream_fields=region,service", bytes.NewReader(body))
	w := httptest.NewRecorder()
	s.HTTP("jsonline", jsonLines)(w, r)
	if writes != 2 || w.Code != http.StatusOK || s.Metrics()["jsonline"].Ingested != 1025 {
		t.Fatalf("unexpected status %d, %d writes, metrics %+v", w.Code, writes, s.Metrics())
	}
}

func TestPackedJSONTimeSelector(t *testing.T) {
	for _, header := range []bool{false, true} {
		c := packingTest{
			query: "?_time_field=ts",
			body: []byte(`{"_time":"bad"}
{"_time":"2026-06-01T00:00:00Z"}
{"ts":1780315200123456789,"_time":"bad"}
{"_time":2,"ts":1780315200123456789}
{"ts":"bad","_time":2}
`),
		}
		if header {
			c.query = ""
			c.configure = func(_ *Server, r *http.Request) { r.Header.Set("VL-Time-Field", "ts") }
		}
		got := c.compare(t, 4)
		if got.code != 200 || got.metrics.Invalid != 1 || got.metrics.Ingested != 4 {
			t.Fatalf("header=%t: HTTP %d, metrics %+v", header, got.code, got.metrics)
		}
		for i, want := range []int64{1798200000000000001, 1798200000000000002, telemetryTime, telemetryTime} {
			row := got.writes[0][i]
			if row.Time != want || row.Fields["_time"] != logdata.FormatTime(want) || row.Fields["ts"] != "" {
				t.Fatalf("header=%t: row %d = %+v, want time %d", header, i, row, want)
			}
		}
	}
}

func TestPackedJSONDocumentTimeOverrides(t *testing.T) {
	// Compare with a packed-capable sink even when options require fallback.
	// The second row must use receipt time, and the invalid third row must
	// never be repaired by an extra field or an ignore pattern.
	const body = `{"ts":1780315200123456789,"_msg":"sent"}
{"_time":"bad","_msg":"received"}
{"ts":"bad","_msg":"invalid"}
`
	for _, tc := range []struct {
		query, replacement string
		packed             []int
	}{
		{"?_time_field=ts", "", []int{2}},
		{"?_time_field=ts&extra_fields=ts=bad", "bad", nil},
		{"?_time_field=ts&ignore_fields=t*", "", nil},
		{"?_time_field=missing,ts&extra_fields=ts=1780315200123456789", "1780315200123456789", nil},
	} {
		t.Run(tc.query, func(t *testing.T) {
			got := (packingTest{body: []byte(body), query: tc.query}).compare(t, tc.packed...)
			if got.code != 200 || got.metrics.Invalid != 1 || got.metrics.Ingested != 2 || len(got.writes) != 1 || len(got.writes[0]) != 2 {
				t.Fatalf("unexpected outcome %+v", got)
			}
			var size int
			for i, stamp := range []int64{telemetryTime, 1798200000000000002} {
				row := got.writes[0][i]
				if row.Time != stamp || row.Fields["_time"] != logdata.FormatTime(stamp) || row.Fields["ts"] != tc.replacement {
					t.Fatalf("row %d: %+v, want time %d", i, row, stamp)
				}
				size += row.Size()
			}
			if int(got.metrics.Bytes) != size {
				t.Fatalf("accounted %d bytes, want %d", got.metrics.Bytes, size)
			}
		})
	}
}
