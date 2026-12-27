package search

import (
	"encoding/binary"
	"io"
)

// chunks-v1 frames raw response bytes, independently of HTTP chunking,
// compression or record boundaries. Only serveRows emits a zero length,
// and only after the whole strict query succeeds. A truncated CSV record
// or an interrupted NDJSON stream cannot masquerade as a finished file.
type chunkWriter struct{ out io.Writer }

func writeLength(w io.Writer, n int) error {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], uint32(n))
	wrote, err := w.Write(b[:])
	if err == nil && wrote != len(b) {
		return io.ErrShortWrite
	}
	return err
}
func (c chunkWriter) Write(b []byte) (int, error) {
	wrote := 0
	for len(b) > 0 {
		n := min(len(b), 1<<20)
		if err := writeLength(c.out, n); err != nil {
			return wrote, err
		}
		sent, err := c.out.Write(b[:n])
		wrote += sent
		if err != nil {
			return wrote, err
		}
		if sent != n {
			return wrote, io.ErrShortWrite
		}
		b = b[n:]
	}
	return wrote, nil
}
