package search

import (
	"context"
	"encoding/json"
	"io"
	"slices"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// ndjsonWriter owns scratch for a single request. It holds no references
// to input rows across batches or to scratch from other requests.
type ndjsonWriter struct {
	out   io.Writer
	buf   []byte
	keys  []string
	mixed bool
}

// Use the standard encoder for strings requiring escaping, HTML safety,
// invalid UTF-8 or non-ASCII handling. Plain ASCII needs only delimiters.
func appendJSONString(dst []byte, s string) []byte {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c >= 0x7f || c == '"' || c == '\\' || c == '&' || c == '<' || c == '>' {
			quoted, _ := json.Marshal(s)
			return append(dst, quoted...)
		}
	}
	dst = append(dst, '"')
	dst = append(dst, s...)
	return append(dst, '"')
}

func (w *ndjsonWriter) appendRow(fields map[string]string, columns []string) {
	keys := w.keys
	if len(columns) == 0 {
		// Adjacent events often have the same schema. A length check
		// alone is insufficient for sparse or dynamic fields.
		same := !w.mixed && len(keys) == len(fields)
		if same {
			for _, k := range keys {
				if _, ok := fields[k]; !ok {
					same = false
					w.mixed = true
					break
				}
			}
		}
		if !same {
			keys = slices.Grow(keys[:0], len(fields))
			for k := range fields {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			w.keys = keys
		}
	} else {
		keys = columnOrder(columns, fields)
	}
	line := w.buf
	start := len(line)
	for _, k := range keys {
		v := fields[k]
		if v == "" {
			continue
		}
		if len(line) == start {
			line = append(line, '{')
		} else {
			line = append(line, ',')
		}
		line = appendJSONString(line, k)
		line = append(line, ':')
		line = appendJSONString(line, v)
	}
	if len(line) > start {
		w.buf = append(line, '}', '\n')
	}
}

func (w *ndjsonWriter) flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	n, err := w.out.Write(w.buf)
	if err == nil && n != len(w.buf) {
		err = io.ErrShortWrite
	}
	if cap(w.buf) > 64<<10 {
		w.buf = nil
	} else {
		w.buf = w.buf[:0]
	}
	return err
}

func (w *ndjsonWriter) writeRows(ctx context.Context, rows []ql.Row, columns []string) error {
	defer func() {
		w.mixed = false
		// Names can be backed by the decoded block or a computed value.
		if cap(w.keys) > 256 {
			w.keys = nil
		} else {
			clear(w.keys[:cap(w.keys)])
			w.keys = w.keys[:0]
		}
	}()
	for i, r := range rows {
		if i%32 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if w.buf == nil {
			// Small reductions need only a few bytes. Reserve a single
			// bounded chunk for larger pages instead of growing once per
			// field. Cap both factors before multiplication on 32-bit CPUs.
			size := min(32<<10, min(1024, len(rows)-i)*min(128, len(r.Fields))*32)
			w.buf = make([]byte, 0, size)
		}
		w.appendRow(r.Fields, columns)
		if len(w.buf) >= 28<<10 {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := w.flush(); err != nil {
				return err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return w.flush()
}
