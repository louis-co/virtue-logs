package ingest

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/pierrec/lz4/v4"
)

func TestBatchProtocolOverrides(t *testing.T) {
	q := httptest.NewRequest("POST", "/insert/jsonline?_stream_fields=app,region,secret&_msg_field=title,log.text&_time_field=ts&extra_fields=region=eu&preserve_json_keys=host.os", nil)
	q.Header.Set("VL-Msg-Field", "wrong")
	q.Header.Set("VL-Ignore-Fields", "sec*")
	q.Header.Set("VL-Decolorize-Fields", "log.*")
	opts, err := ParseOptions(q)
	if err != nil {
		t.Fatal(err)
	}
	var rows []logdata.Row
	s := Server{Write: func(ctx context.Context, t logdata.Tenant, r []logdata.Row) error {
		rows = append(rows, r...)
		return nil
	}}
	b := s.NewBatch(t.Context(), "mock", logdata.Tenant{Account: 16}, opts)
	f, err := b.Fields([]byte(`{"app":"worker","log":{"text":"\u001b[31mred\u001b[0m"},"ts":1798200000123456789,"region":"us","secret":"no","host":{"os":{"version":"2"}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if err = b.Add(Record{Fields: f, StreamFields: []string{"wrong"}}); err != nil {
		t.Fatal(err)
	}
	if err = b.Flush(); err != nil {
		t.Fatal(err)
	}
	got := rows[0].Fields
	if got["_stream"] != `{app="worker",region="eu"}` || got["_msg"] != "red" || got["host.os"] != `{"version":"2"}` || rows[0].Time != 1798200000123456789 {
		t.Fatal(got)
	}
	for _, k := range []string{"secret", "ts", "log.text"} {
		if _, ok := got[k]; ok {
			t.Errorf("leaked %s", k)
		}
	}
	if !strings.HasPrefix(got["_stream_id"], "0000001000000000") {
		t.Fatal(got)
	}
}

func TestBatchStreamDefaultsDebugAndReimport(t *testing.T) {
	var rows []logdata.Row
	s := Server{Now: func() time.Time { return time.Unix(5, 0) }, Debug: func(_ logdata.Tenant, r logdata.Row) { rows = append(rows, r) }}
	b := s.NewBatch(t.Context(), "mock", logdata.Tenant{}, Options{Debug: true, IgnoreFields: []string{"secret"}})
	if err := b.Add(Record{Fields: map[string]string{"app": "cart", "_msg": "test"}, StreamFields: []string{"app", "secret"}, StreamLabels: map[string]string{"app": "worker", "secret": "hide"}}); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(Record{Fields: map[string]string{"_stream": `{a="b"}`, "a": "b", "_stream_id": "spoofed"}}); err != nil {
		t.Fatal(err)
	}
	if err := b.Add(Record{Fields: map[string]string{"_stream": `{a="c"}`, "a": "b"}}); err == nil {
		t.Fatal("accepted inconsistent labels")
	}
	if b.Flush() != nil || len(rows) != 2 || rows[0].Fields["_stream"] != `{app="worker"}` || rows[0].Fields["app"] != "cart" || rows[1].Fields["_stream_id"] == "spoofed" || rows[1].Time != 5e9 {
		t.Fatal(rows)
	}
	if s.Metrics()["mock"].Debug != 2 {
		t.Fatal(s.Metrics())
	}
}

func TestHTTPCommitOrdering(t *testing.T) {
	fail := true
	committed := false
	s := &Server{Write: func(ctx context.Context, tenant logdata.Tenant, r []logdata.Row) error {
		if fail {
			return errors.New("simulated storage fault")
		}
		committed = true
		return nil
	}}
	h := s.HTTP("bulk", func(b *Batch, w http.ResponseWriter, r *http.Request) error {
		if err := b.Add(Record{Fields: map[string]string{"_msg": "hello"}}); err != nil {
			return err
		}
		b.AfterCommit(func(w http.ResponseWriter) {
			if !committed {
				t.Error("premature success")
			}
			io.WriteString(w, "saved")
		})
		return nil
	})
	for _, status := range []int{503, 200} {
		w := httptest.NewRecorder()
		h(w, httptest.NewRequest("POST", "/", nil))
		if w.Code != status || strings.Contains(w.Body.String(), "saved") != committed {
			t.Fatal(w.Code, w.Body.String())
		}
		fail = false
	}
}

func TestHTTPCompressionAndLimits(t *testing.T) {
	for _, kind := range []string{"gzip", "zlib", "deflate", "snappy", "zstd", "lz4"} {
		t.Run(kind, func(t *testing.T) {
			var buf bytes.Buffer
			var w io.WriteCloser
			switch kind {
			case "gzip":
				w = gzip.NewWriter(&buf)
			case "zlib":
				w = zlib.NewWriter(&buf)
			case "deflate":
				w, _ = flate.NewWriter(&buf, 1)
			case "snappy":
				w = snappy.NewBufferedWriter(&buf)
			case "zstd":
				w, _ = zstd.NewWriter(&buf)
			case "lz4":
				w = lz4.NewWriter(&buf)
			}
			io.WriteString(w, "compressed")
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			for _, limit := range []int64{10, 9} {
				s := Server{MaxRequestBytes: limit}
				h := s.HTTP("mock", func(b *Batch, w http.ResponseWriter, r *http.Request) error {
					data, err := b.ReadAll(r.Body)
					if err != nil {
						return err
					}
					if string(data) != "compressed" {
						t.Error(string(data))
					}
					return nil
				})
				req := httptest.NewRequest("POST", "/", bytes.NewReader(buf.Bytes()))
				req.Header.Set("Content-Encoding", kind)
				rec := httptest.NewRecorder()
				h(rec, req)
				if (rec.Code == 200) != (limit == 10) {
					t.Fatal(rec.Code, rec.Body.String())
				}
			}
		})
	}
}
