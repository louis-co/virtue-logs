package ingest

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// RegisterJSON installs insertion routes used by HTTP and bulk shippers. The
// handler for each wire format is shared across all of its URL aliases.
func (s *Server) RegisterJSON(mux *http.ServeMux) {
	mux.HandleFunc("/insert/jsonline", s.HTTP("jsonline", jsonLines))
	s.registerElastic(mux)
	s.registerDatadog(mux)
	s.registerSplunk(mux)
}

var errJSONLineLimit = errors.New("log line exceeds configured byte limit")

// jsonLineReader keeps working after an oversized record. Scanner with a
// MaxScanTokenSize would permanently stop, losing the remainder of the upload.
// The returned slice is valid only until the next call.
type jsonLineReader struct {
	reader  *bufio.Reader
	limit   int
	scratch []byte
	line    int
}

func newJSONLineReader(r io.Reader, limit int) *jsonLineReader {
	return &jsonLineReader{reader: bufio.NewReaderSize(r, min(limit, 32<<10)), limit: limit}
}

type jsonLineReadPool struct {
	size int
	idle chan *bufio.Reader
}

// Eight idle readers of each size retain at most 3,360 KiB of buffers.
// Each concurrent upload needs at most 256 KiB for read-ahead. Never pool
// line scratch or a caller-supplied *bufio.Reader. Reset detaches the
// body and any pending error before another request can borrow this reader.
var jsonLineReadPools = [...]jsonLineReadPool{
	{4 << 10, make(chan *bufio.Reader, 8)},
	{32 << 10, make(chan *bufio.Reader, 8)},
	{128 << 10, make(chan *bufio.Reader, 8)},
	{256 << 10, make(chan *bufio.Reader, 8)},
}

func jsonLineReadBuffer(contentLength int64) *jsonLineReadPool {
	// Content-Length is only a hint. Chunked uploads and decoded bodies
	// can outgrow it. The line limit applies across any number of fills.
	if contentLength < 0 {
		contentLength = 32 << 10
	}
	for i := range jsonLineReadPools {
		if contentLength <= int64(jsonLineReadPools[i].size) {
			return &jsonLineReadPools[i]
		}
	}
	return &jsonLineReadPools[len(jsonLineReadPools)-1]
}

func (p *jsonLineReadPool) get(body io.Reader) *bufio.Reader {
	var r *bufio.Reader
	select {
	case r = <-p.idle:
	default:
		r = bufio.NewReaderSize(nil, p.size)
	}
	r.Reset(body)
	return r
}

func (p *jsonLineReadPool) put(r *bufio.Reader) {
	r.Reset(nil)
	select {
	case p.idle <- r:
	default:
	}
}

func (lr *jsonLineReader) next() ([]byte, error) {
	lr.scratch = lr.scratch[:0]
	oversized := false
	for {
		chunk, err := lr.reader.ReadSlice('\n')
		if err != nil && err != bufio.ErrBufferFull && err != io.EOF {
			return nil, err
		}
		if err == io.EOF && len(chunk) == 0 && len(lr.scratch) == 0 && !oversized {
			return nil, io.EOF
		}
		if len(chunk) > lr.limit-len(lr.scratch) {
			oversized = true
		}
		if !oversized && (err == bufio.ErrBufferFull || len(lr.scratch) != 0) {
			lr.scratch = append(lr.scratch, chunk...)
			chunk = lr.scratch
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		lr.line++
		if oversized {
			return nil, errJSONLineLimit
		}
		return bytes.TrimSuffix(bytes.TrimSuffix(chunk, []byte{'\n'}), []byte{'\r'}), nil
	}
}

func jsonLines(b *Batch, w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return nil
	}
	pool := jsonLineReadBuffer(r.ContentLength)
	reader := jsonLineReader{reader: pool.get(r.Body), limit: b.LineLimit()}
	defer pool.put(reader.reader)
	tryPacked := b.server.WritePacked != nil
	var lastErr error
	accepted := false
	for {
		line, err := reader.next()
		// addJSONLine handles cancellation for complete events. A final
		// read can also observe a canceled request with no further events.
		// Keep the pending batch from being committed in that case.
		if err != nil || len(line) == 0 {
			if cause := b.ctx.Err(); cause != nil {
				b.failed = cause
				return cause
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil && err != errJSONLineLimit {
			return fmt.Errorf("reading JSON lines: %w", err)
		}
		if err == nil {
			if len(line) == 0 {
				continue
			}
			if tryPacked {
				// A known single uncompressed event cannot amortize its own
				// dictionary. Treat Content-Length only as an optimization
				// hint. Any remaining bytes will still be read and validated.
				tryPacked = false
				rest := r.ContentLength - int64(len(line))
				if b.server.Write == nil || rest < 0 || rest > 2 || r.Header.Get("Content-Encoding") != "" {
					if p := b.jsonPacker(r.ContentLength); p != nil {
						b.packer = p
					}
				}
			}
			err = b.addJSONLine(line)
		}
		if err != nil {
			if b.WriteError() != nil {
				return b.WriteError()
			}
			// Framing and field-limit drops have their own counters. Only
			// malformed records contribute per-line HTTP errors.
			if err != errJSONLineLimit && err != errTooManyFields {
				b.invalidLines++
			}
			if lastErr == nil {
				// A mixed upload has no error body. Bound diagnostics to one
				// line and never echo sender-controlled values into headers.
				reason := "invalid record"
				switch err {
				case errJSONLineLimit:
					reason = "line too long"
				case errTooManyFields:
					reason = "too many fields"
				}
				w.Header().Set("X-Open-VLogs-First-Invalid", fmt.Sprintf("line %d: %s", reader.line, reason))
			}
			lastErr = fmt.Errorf("jsonline line %d: %w", reader.line, err)
			b.Skip(lastErr)
			continue
		}
		accepted = true
	}
	if !accepted {
		return lastErr
	}
	return nil
}

func (b *Batch) jsonPacker(contentLength int64) *logdata.JSONPacker {
	o := b.Options
	if b.server.WritePacked == nil || b.policy != nil || b.strictWrite != nil || o.Debug ||
		len(o.ExtraFields)+len(o.IgnoreFields)+len(o.DecolorizeFields)+len(o.PreserveJSONKeys) != 0 ||
		len(o.MsgFields) > 1 || len(o.TimeFields) > 1 {
		return nil
	}
	cfg := logdata.JSONPackOptions{
		MaxFields: b.server.MaxFields, StreamFields: o.StreamFields,
		Clock: b.Clock, ContentLength: contentLength, DefaultMsg: b.server.DefaultMsg,
	}
	if cfg.DefaultMsg == "" {
		cfg.DefaultMsg = missingMessage
	}
	if len(o.MsgFields) != 0 {
		cfg.MsgField = o.MsgFields[0]
	}
	if len(o.TimeFields) != 0 {
		cfg.TimeField = o.TimeFields[0]
	}
	return logdata.NewJSONPacker(cfg)
}

func (b *Batch) addJSONLine(line []byte) error {
	if b.failed != nil {
		return b.failed
	}
	if p, ok := b.packer.(*logdata.JSONPacker); ok && len(b.pending) == 0 && b.ctx.Err() == nil {
		if size, handled, err := p.Append(line); handled {
			if err != nil {
				return err
			}
			return b.accountRow(size, p.Len())
		}
	}
	fields, measured, err := b.stringCache().FlattenMeasured(line, b.Options.PreserveJSONKeys)
	if err != nil {
		return err
	}
	return b.add(Record{Fields: fields}, &measured)
}

// Datadog and Splunk send bounded request envelopes. Validate the decompressed
// size and encoding before processing any of their records.
func jsonEnvelope(b *Batch, r io.Reader, limit int64) ([]byte, error) {
	if limit <= 0 {
		limit = b.RequestLimit()
	}
	body, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, fmt.Errorf("decoded body exceeds %d bytes", limit)
	}
	if !utf8.Valid(body) {
		return nil, errors.New("expected UTF-8 request body")
	}
	return body, nil
}
