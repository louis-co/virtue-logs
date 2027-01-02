package ingest

import (
	"bufio"
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/pierrec/lz4/v4"
)

func decodeBody(body io.ReadCloser, encoding, protocol string) (io.ReadCloser, error) {
	switch strings.ToLower(strings.TrimSpace(encoding)) {
	case "", "identity":
		return body, nil
	case "gzip", "x-gzip":
		return gzip.NewReader(body)
	case "deflate", "zlib":
		buf := bufio.NewReader(body)
		header, _ := buf.Peek(2)
		if len(header) == 2 && header[0]&15 == 8 && (int(header[0])*256+int(header[1]))%31 == 0 {
			return zlib.NewReader(buf)
		}
		return flate.NewReader(buf), nil
	case "zstd":
		d, err := zstd.NewReader(body, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(128<<20))
		if err != nil {
			return nil, err
		}
		return d.IOReadCloser(), nil
	case "lz4":
		return io.NopCloser(lz4.NewReader(body)), nil
	case "snappy", "x-snappy":
		if strings.Contains(strings.ToLower(protocol), "loki") {
			return body, nil
		}
		return io.NopCloser(snappy.NewReader(body)), nil
	default:
		return nil, fmt.Errorf("unsupported Content-Encoding")
	}
}

// Delay a producer's success response until its final batch is committed. This
// matters for network errors and low disk space, where a 2xx loses retries.
type response struct {
	status int
	header http.Header
	body   bytes.Buffer
}

func (r *response) Header() http.Header { return r.header }
func (r *response) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}
func (r *response) Write(data []byte) (int, error) { r.WriteHeader(200); return r.body.Write(data) }

func (s *Server) HTTP(protocol string, handler func(*Batch, http.ResponseWriter, *http.Request) error) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := s.enter(r.Context()); err != nil {
			w.Header().Set("Retry-After", "1")
			http.Error(w, "too many concurrent inserts", http.StatusTooManyRequests)
			return
		}
		commitSlot := false
		defer func() {
			if commitSlot {
				<-s.smallCommits
			} else {
				s.gate.Leave()
			}
		}()
		t, err := logdata.TenantFromHeader(r.Header)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		opts, err := ParseOptions(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ctx, drops := logdata.TrackTimeDrops(r.Context())
		b := s.NewBatch(ctx, protocol, t, opts)
		// Only explicitly supported wire formats may acknowledge a field
		// drop. Native replication, receipts and forced fields stay strict.
		switch protocol {
		case "jsonline", "elasticsearch", "loki":
			b.dropExcessFields = s.DropExcessFields && (b.policy == nil || len(b.policy.fields) == 0)
		}
		b.stats.Requests.Add(1)
		body, err := decodeBody(r.Body, r.Header.Get("Content-Encoding"), protocol)
		if err != nil {
			b.Skip(err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer body.Close()
		r.Body = body
		reply := response{header: make(http.Header)}
		err = handler(b, &reply, r)
		if b.invalidLines != 0 {
			if recorder, ok := w.(interface{ SetInvalidLines(uint64) }); ok {
				recorder.SetInvalidLines(b.invalidLines)
			}
		}
		// Only the final flush can give up admission. No further parsing
		// or decompression can occur and the caller still waits for Flush.
		// If the bounded commit slots are full, keep the original slot.
		if s.smallCommits != nil && s.gate.Full() && protocol == "jsonline" && err == nil && b.received == 0 &&
			b.bytes > 0 && b.bytes <= 16<<10 && r.ContentLength > 0 && r.ContentLength <= 4096 &&
			len(r.URL.RawQuery) <= 4096 && (r.Header.Get("Content-Encoding") == "" ||
			strings.EqualFold(r.Header.Get("Content-Encoding"), "identity")) {
			select {
			case s.smallCommits <- struct{}{}:
				commitSlot = true
				s.gate.Leave()
			default:
			}
		}
		writeErr := b.Flush()
		if err != nil && writeErr == nil && b.skipped == 0 {
			b.Skip(err)
		}
		if protocol != "nativemultitenant" && protocol != "internalinsert" {
			b.Tenant.SetHeaders(w.Header())
		}
		dropped := int(drops.Load())
		w.Header().Set("X-Open-VLogs-Ingested", strconv.Itoa(b.received-dropped))
		w.Header().Set("X-Open-VLogs-Skipped", strconv.Itoa(b.skipped+dropped))
		if writeErr == ErrStreamConflict {
			http.Error(w, ErrStreamConflict.Error(), http.StatusServiceUnavailable)
			return
		}
		if writeErr != nil {
			http.Error(w, "log storage unavailable", http.StatusServiceUnavailable)
			return
		}
		if err != nil && reply.status < 400 {

			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for k, v := range reply.header {
			w.Header()[k] = v
		}
		if reply.status != 0 {
			w.WriteHeader(reply.status)
		}
		if b.afterCommit != nil && err == nil && reply.status < 400 {
			b.afterCommit(w)
			return
		}
		if reply.body.Len() != 0 {
			_, _ = w.Write(reply.body.Bytes())
		}
	}
}
