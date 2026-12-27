package ingest

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestJSONLineReadPool(t *testing.T) {
	p := jsonLineReadPool{size: 1024, idle: make(chan *bufio.Reader, 1)}
	// A loan must never take ownership of the caller's buffer. Leave a
	// complete record unread along with a pending non-EOF error.
	source := bufio.NewReaderSize(strings.NewReader("front\ntrailing\n"), 4096)
	if r := p.get(source); r == source {
		t.Fatal("borrowed caller's reader")
	} else {
		p.put(r)
	}
	data := iotest.DataErrReader(io.MultiReader(strings.NewReader("one\ntwo\n"), iotest.ErrReader(io.ErrClosedPipe)))
	first, other := p.get(data), p.get(strings.NewReader("excess\n"))
	if first == other {
		t.Fatal("shared active reader")
	}
	if s, err := first.ReadString('\n'); err != nil || s != "one\n" || first.Buffered() != 4 {
		t.Fatalf("first line %q buffered %d err %v", s, first.Buffered(), err)
	}
	p.put(first)
	p.put(other) // pool full
	if len(p.idle) != 1 || first.Buffered() != 0 {
		t.Fatal("unbounded or dirty idle reader")
	}
	next := p.get(strings.NewReader("new"))
	defer p.put(next)
	if next != first {
		t.Fatal("expected reuse")
	}
	if s, err := io.ReadAll(next); err != nil || string(s) != "new" {
		t.Fatalf("stale data or error: %q %v", s, err)
	}

	for _, hint := range []int64{-1, 0, 1, 4096, 4097, 32768, 32769, 128 << 10, 256 << 10, 1 << 62} {
		pool := jsonLineReadBuffer(hint)
		if pool.size > 256<<10 || int64(pool.size) < min(256<<10, hint) {
			t.Fatalf("content length %d, buffer %d", hint, pool.size)
		}
	}
}

// Compare each buffer class with independently split lines. The wire limit
// counts any CR/LF terminator. A larger size hint cannot relax that limit.
func TestJSONLineReadAcrossBuffers(t *testing.T) {
	for _, hint := range []int64{1, -1, 100 << 10, 1 << 62} {
		pool := jsonLineReadBuffer(hint)
		for _, limit := range []int{7, pool.size, pool.size + 1} {
			body := "\n\r\nx\n" + strings.Repeat("a", limit-2) + "\r\n" + strings.Repeat("b", limit) + "\n" + strings.Repeat("x", pool.size*3) + "\nend\r\n" + strings.Repeat("z", limit)
			in := pool.get(iotest.DataErrReader(strings.NewReader(body)))
			lr := jsonLineReader{reader: in, limit: limit}
			count := 0
			for raw := range strings.Lines(body) {
				count++
				got, err := lr.next()
				expected := strings.TrimSuffix(strings.TrimSuffix(raw, "\n"), "\r")
				if len(raw) > limit {
					if !errors.Is(err, errJSONLineLimit) || got != nil {
						t.Fatalf("hint %d limit %d oversize %d: %d bytes, %v", hint, limit, count, len(got), err)
					}
				} else if err != nil || string(got) != expected {
					t.Fatalf("hint %d limit %d line %d: %d bytes, want %d, err %v", hint, limit, count, len(got), len(expected), err)
				}
			}
			if line, err := lr.next(); err != io.EOF || len(line) != 0 || lr.line != count {
				t.Fatalf("end of input: %d bytes, %v, count %d", len(line), err, lr.line)
			}
			pool.put(in)
		}
	}
}

func TestJSONLineReadPendingErrors(t *testing.T) {
	const line = `{"_msg":"complete"}` + "\n"
	const body = line + `{"_msg":"tail"}`
	var compressed bytes.Buffer
	zw := gzip.NewWriter(&compressed)
	if _, err := io.WriteString(zw, strings.Repeat(line, 900)); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		source     io.Reader
		code, rows int
	}{
		{"data-and-eof", iotest.DataErrReader(strings.NewReader(body)), 200, 2},
		{"data-and-error", iotest.DataErrReader(io.MultiReader(strings.NewReader(body), iotest.ErrReader(io.ErrUnexpectedEOF))), 400, 1},
		{"limited", io.LimitReader(strings.NewReader(body), int64(len(line))), 200, 1},
		{"capped", http.MaxBytesReader(nil, io.NopCloser(strings.NewReader(body)), int64(len(line)+2)), 400, 1},
		{"gzip", bytes.NewReader(compressed.Bytes()), 200, 900},
		{"gzip-truncated", bytes.NewReader(compressed.Bytes()[:compressed.Len()-4]), 400, 900},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newJSONReceiver(&Server{})
			req := httptest.NewRequest("POST", "/insert/jsonline", tc.source)
			if strings.HasPrefix(tc.name, "gzip") {
				req.Header.Set("Content-Encoding", "gzip")
			} else {
				req.ContentLength = 1 << 40 // deliberately inaccurate hint
			}
			w := httptest.NewRecorder()
			h.mux.ServeHTTP(w, req)
			if w.Code != tc.code || len(h.rows) != tc.rows || w.Header().Get("X-Open-VLogs-Ingested") != strconv.Itoa(tc.rows) {
				t.Fatalf("HTTP %d received %d rows, headers %v, error %s", w.Code, len(h.rows), w.Header(), w.Body.String())
			}
		})
	}
}

type cancelReadTail struct {
	cancel context.CancelFunc
	err    error
}

func (r cancelReadTail) Read(p []byte) (int, error) {
	r.cancel()
	if r.err == nil {
		p[0] = '\n'
		return 1, io.EOF
	}
	return 0, r.err
}

func TestJSONLineReadCancellation(t *testing.T) {
	for _, terminal := range []error{io.EOF, io.ErrUnexpectedEOF, nil} {
		ctx, cancel := context.WithCancel(t.Context())
		h := newJSONReceiver(&Server{WritePacked: func(_ context.Context, _ logdata.Tenant, p *logdata.PackedRows) error {
			t.Errorf("published %d canceled rows", len(p.Rows))
			return nil
		}})
		body := io.MultiReader(strings.NewReader(`{"_msg":"pending"}`+"\n"), cancelReadTail{cancel, terminal})
		req := httptest.NewRequestWithContext(ctx, "POST", "/insert/jsonline", body)
		w := httptest.NewRecorder()
		h.mux.ServeHTTP(w, req)
		cancel()
		if w.Code != 503 || len(h.rows) != 0 || w.Header().Get("X-Open-VLogs-Ingested") != "0" {
			t.Fatalf("terminal %v: HTTP %d headers %v", terminal, w.Code, w.Header())
		}
	}
}

func TestJSONLineReadSlowStream(t *testing.T) {
	total := 0
	h := newJSONReceiver(&Server{WritePacked: func(_ context.Context, _ logdata.Tenant, p *logdata.PackedRows) error {
		total += len(p.Rows)
		return nil
	}})
	first := strings.Repeat(`{"_msg":"first"}`+"\r\n", 1024)
	tail := `{"_msg":"` + strings.Repeat("x", 160<<10) + `"}`
	body := io.MultiReader(iotest.OneByteReader(strings.NewReader(first)), jsonReadGate{&total, strings.NewReader(tail)})
	r := httptest.NewRequest("POST", "/insert/jsonline", body)
	r.ContentLength = int64(len(first) + len(tail))
	w := httptest.NewRecorder()
	h.mux.ServeHTTP(w, r)
	if w.Code != 200 || total != 1025 {
		t.Fatalf("HTTP %d, rows %d: %s", w.Code, total, w.Body.String())
	}
}

func TestJSONLineReadParallel(t *testing.T) {
	s := &Server{WritePacked: func(_ context.Context, tenant logdata.Tenant, p *logdata.PackedRows) error {
		msg := fmt.Sprint(tenant.Account)
		for _, row := range p.Expand(tenant) {
			if row.Fields["_msg"] != msg {
				return fmt.Errorf("tenant %s read %q", msg, row.Fields["_msg"])
			}
		}
		return nil
	}}
	s.Write = func(context.Context, logdata.Tenant, []logdata.Row) error {
		return errors.New("expected packed input")
	}
	h := newJSONReceiver(s)
	for id := range 16 {
		t.Run(strconv.Itoa(id), func(t *testing.T) {
			t.Parallel()
			tenant := logdata.Tenant{Account: uint32(id)}
			body := strings.Repeat(fmt.Sprintf("{\"_msg\":\"%d\"}\n", id), 64)
			for _, hint := range []int64{1 << 30, 1, -1, 1 << 30} {
				req := httptest.NewRequest("POST", "/insert/jsonline", strings.NewReader(body))
				tenant.SetHeaders(req.Header)
				req.ContentLength = hint
				w := httptest.NewRecorder()
				h.mux.ServeHTTP(w, req)
				if w.Code != 200 || w.Header().Get("X-Open-VLogs-Ingested") != "64" {
					t.Fatalf("HTTP %d headers %v", w.Code, w.Header())
				}
			}
		})
	}
}
