package store

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestPackedWALInterruptedAppend(t *testing.T) {
	src := openTest(t, t.TempDir(), testOptions())
	requireOK(t, src.Write(t.Context(), tenantA, seqRows(0, 12)))
	p := src.days["20261225"]
	good := int(p.walSize)
	requireOK(t, src.WritePacked(t.Context(), tenantA, packTestRows(seqRows(12, 666))))
	raw, err := os.ReadFile(filepath.Join(p.dir, "active.wal"))
	requireOK(t, err)
	if !bytes.Equal(raw[good:good+4], []byte("OWL3")) || int(binary.LittleEndian.Uint32(raw[good+4:])) != len(raw)-good-walHeader {
		t.Fatal("planned layout not emitted")
	}
	for _, tc := range []struct {
		name        string
		tail        func([]byte) []byte
		recoverable bool
	}{
		{"truncated header", func(b []byte) []byte { return b[:walHeader-1] }, true},
		{"missing body", func(b []byte) []byte { return b[:walHeader] }, true},
		{"truncated body", func(b []byte) []byte { return b[:len(b)-1] }, true},
		{"header damage", func(b []byte) []byte { b[8] ^= 0x80; return b }, false},
		{"body damage", func(b []byte) []byte { b[len(b)-1] ^= 0x1; return b }, false},
		{"malformed body", func(b []byte) []byte { b[walHeader+8] = 0xff; return sealTestFrame(b, 2) }, false},
		{"reused sequence", func(b []byte) []byte { return sealTestFrame(b, 1) }, false},
		{"skipped sequence", func(b []byte) []byte { return sealTestFrame(b, 3) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			data := append(slices.Clone(raw[:good]), tc.tail(slices.Clone(raw[good:]))...)
			path := filepath.Join(dir, "active.wal")
			requireOK(t, os.WriteFile(path, data, 0600))
			next := &partition{day: p.day, dir: dir}
			err := next.recoverWAL()
			if next.wal != nil {
				defer next.wal.Close()
			}
			if tc.recoverable {
				requireOK(t, err)
				if next.walSize != int64(good) || next.seq != 1 || len(next.hot) != 1 || next.hot[0].count() != 12 {
					t.Fatal(next.walSize, next.seq, len(next.hot))
				}
				data = data[:good]
			} else if err == nil {
				t.Fatal("corruption accepted")
			}
			after, e := os.ReadFile(path)
			requireOK(t, e)
			if !bytes.Equal(after, data) {
				t.Fatal("changed last valid transaction or erased recovery evidence")
			}
		})
	}
}
