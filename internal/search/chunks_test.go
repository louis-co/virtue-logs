package search

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net/url"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

func unframe(b []byte) ([]byte, bool) {
	var out []byte
	for len(b) >= 4 {
		size := int(binary.BigEndian.Uint32(b))
		b = b[4:]
		if size == 0 {
			return out, len(b) == 0
		}
		if size < 0 || size > len(b) {
			break
		}
		out = append(out, b[:size]...)
		b = b[size:]
	}
	return out, false
}
func TestDownloadFramingExactBytes(t *testing.T) {
	f := setup(t)
	for _, format := range []string{"ndjson", "csv"} {
		for _, q := range []string{"* | sort by (_time)", "level:=absent", "* | stats by (app) count() events | sort by (app)"} {
			v := url.Values{"format": {format}, "query": {q}}
			usual := f.request(t, "query", v)
			v.Set("stream_framing", "1")
			w := f.request(t, "query", v)
			body, ok := unframe(w.Body.Bytes())
			if !ok || w.Code != 200 || usual.Code != 200 || w.Header().Get("X-Open-VLogs-Framing") != "chunks-v1" || usual.Header().Get("X-Open-VLogs-Framing") != "" || !bytes.Equal(body, usual.Body.Bytes()) {
				t.Fatalf("%s %s %d %q", q, format, w.Code, w.Body.Bytes())
			}
			for n := 0; n < w.Body.Len(); n++ {
				if _, ok = unframe(w.Body.Bytes()[:n]); ok {
					t.Fatal("accepted a truncated download", n)
				}
			}
		}
	}
	var b bytes.Buffer
	payload := bytes.Repeat([]byte{0, 1, 0, 2, 0, 3}, 1<<19)
	chunks := chunkWriter{&b}
	if n, err := chunks.Write(payload); err != nil || n != len(payload) {
		t.Fatal(n, err)
	}
	if n, err := chunks.Write(nil); n != 0 || err != nil {
		t.Fatal(n, err)
	}
	if _, ok := unframe(b.Bytes()); ok {
		t.Fatal("unexpected success")
	}
	if err := writeLength(&b, 0); err != nil {
		t.Fatal(err)
	}
	if body, ok := unframe(b.Bytes()); !ok || !bytes.Equal(body, payload) {
		t.Fatal("large frame mismatch")
	}
}

type lateFailure struct {
	Source
	partial bool
}

func (f lateFailure) Scan(ctx context.Context, tenant logdata.Tenant, o store.ScanOptions, emit func([]ql.Row) error) error {
	if o.AllowPartial {
		return errors.New("expected a strict scan")
	}
	if err := f.Source.Scan(ctx, tenant, o, emit); err != nil {
		return err
	}
	if f.partial {
		o.Stats.Partial = true
		return nil
	}
	return errors.New("storage disconnected after sending data")
}
func TestDownloadRejectsPartialAndLateErrors(t *testing.T) {
	f := setup(t)
	f.srv.AllowPartial = true
	params := url.Values{"query": {"*"}, "stream_framing": {"1"}}
	for _, partial := range []bool{false, true} {
		f.srv.Source = lateFailure{f.db, partial}
		w := f.request(t, "query", params)
		body, ok := unframe(w.Body.Bytes())
		if w.Code != 200 || ok || !bytes.Contains(body, []byte("order")) || w.Result().Trailer.Get("X-Open-VLogs-Error") == "" {
			t.Fatalf("partial=%t %d %q %v", partial, w.Code, w.Body.Bytes(), w.Header())
		}
	}
	f.srv.Source = f.db
	for _, q := range []string{"options(allow_partial_response=true) *", "app:in(options(allow_partial_response=true) * | fields app)"} {
		params.Set("query", q)
		w := f.request(t, "query", params)
		if w.Code != 400 || !bytes.Contains(w.Body.Bytes(), []byte("strict query")) {
			t.Fatal(q, w.Code, w.Body.String())
		}
	}
}
