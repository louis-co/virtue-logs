package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

func syntheticPart(t *testing.T, size int) (*part, []byte) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "immutable.ovl")
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i*13 + i/4096)
	}
	requireOK(t, os.WriteFile(path, data, 0600))
	return &part{path: path, size: int64(size)}, data
}

func readRange(t *testing.T, f *lazyPart, data []byte, offset int64, size int) {
	t.Helper()
	b := make([]byte, size)
	n, err := f.ReadAt(b, offset)
	if err != nil || n != size || !bytes.Equal(b, data[offset:offset+int64(size)]) {
		t.Fatalf("read %d bytes at %d, got %d, error %v", size, offset, n, err)
	}
}

func exerciseWindow(t *testing.T, f *lazyPart, data []byte, off int64) {
	t.Helper()
	for i := 0; i <= mapWarmup; i++ {
		readRange(t, f, data, off+int64(i*27), 43)
	}
}

func TestReadWindowAndStream(t *testing.T) {
	part, data := syntheticPart(t, largeStream+3*pageSize+11)
	for _, mode := range []string{"auto", "random", "no-mincore", "pread", "stream", "stream-without-hints"} {
		t.Run(mode, func(t *testing.T) {
			cfg := DefaultReadOptions()
			cfg.DisableMmap = cfg.DisableMmap || mode == "pread"
			cfg.DisableMincore = mode == "no-mincore"
			cfg.DisableAdviseRandomRead = mode != "random"
			cfg.DisableFadvise = mode == "stream-without-hints"
			reads, err := newPartReads(&cfg)
			requireOK(t, err)
			f := &lazyPart{ctx: t.Context(), part: part, reads: reads, stream: strings.HasPrefix(mode, "stream")}
			defer f.close()
			if n, err := f.ReadAt(nil, 0); n != 0 || err != nil || f.file != nil {
				t.Fatal("empty read opened a file")
			}
			if _, err := f.ReadAt([]byte{0}, -1); err == nil {
				t.Fatal("negative read accepted")
			}
			readRange(t, f, data, 0, 5)
			if f.window != nil {
				t.Fatal("mapped an isolated read")
			}
			exerciseWindow(t, f, data, 0)
			wantMap := !cfg.DisableMmap && !f.stream
			if (f.window != nil) != wantMap || (f.pages != nil) != (wantMap && !cfg.DisableMincore) {
				t.Fatal("unexpected mapping", len(f.window), len(f.pages))
			}
			readRange(t, f, data, mapWindow-4, 11)
			readRange(t, f, data, 491, 128<<10)
			readRange(t, f, data, int64(pageSize)-2, 9)
			if len(f.pages) > 0 {
				// Force an advisory cold-page result for the fallback branch.
				f.pages[0] = 0
				readRange(t, f, data, 0, 1024)
			}
			exerciseWindow(t, f, data, mapWindow+17)
			if wantMap && (f.base != mapWindow || len(reads.mappings) != 1) {
				t.Fatal("window did not advance")
			}
			exerciseWindow(t, f, data, largeStream)
			if wantMap && len(f.window) != len(data)-largeStream {
				t.Fatal("mapped beyond end of file")
			}
			readRange(t, f, data, part.size-7, 7)
			if n, err := f.ReadAt(make([]byte, 12), part.size-7); n != 7 || !errors.Is(err, io.EOF) {
				t.Fatal("partial read", n, err)
			}
			if n, err := f.ReadAt(make([]byte, 3), part.size); n != 0 || !errors.Is(err, io.EOF) {
				t.Fatal("end of file", n, err)
			}
			f.close()
			if len(reads.active) != 0 || len(reads.mappings) != 0 || f.file != nil || f.window != nil {
				t.Fatal("leaked read resources")
			}
		})
	}
}

func TestReadMappingTruncation(t *testing.T) {
	if DefaultReadOptions().DisableMmap {
		t.Skip("mapping unsupported")
	}
	// Isolate the process so a future SIGBUS regression fails this test
	// without taking down the rest of the suite.
	const child = "OPEN_VLOGS_TEST_MAPPED_TRUNCATION"
	if os.Getenv(child) != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReadMappingTruncation$", "-test.count=1")
		cmd.Env = append(os.Environ(), child+"=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("truncated mapping killed a reader: %s\n%s", err, output)
		}
		return
	}
	cfg := DefaultReadOptions()
	cfg.DisableMincore = true
	reads, err := newPartReads(&cfg)
	requireOK(t, err)
	p, data := syntheticPart(t, 3*pageSize)
	f := &lazyPart{ctx: t.Context(), part: p, reads: reads}
	defer f.close()
	exerciseWindow(t, f, data, 0)
	if f.window == nil {
		t.Fatal("expected a mapped column")
	}
	requireOK(t, os.Truncate(p.path, 0))
	previous := debug.SetPanicOnFault(false)
	defer debug.SetPanicOnFault(previous)
	if _, err := f.ReadAt(make([]byte, 100), int64(2*pageSize)); !errors.Is(err, io.EOF) {
		t.Fatal("did not reject external truncate", err)
	}
	if debug.SetPanicOnFault(false) || len(reads.mappings) != 0 || !f.noMap {
		t.Fatal("failed to restore the caller fault policy or release a damaged mapping")
	}
}

func TestReadBoundsAndCancellation(t *testing.T) {
	p, data := syntheticPart(t, 3*pageSize)
	cfg := DefaultReadOptions()
	cfg.MaxConcurrency = 1
	reads, err := newPartReads(&cfg)
	requireOK(t, err)
	if cap(reads.active) != 1 || cap(reads.mappings) != 1 {
		t.Fatal("invalid limits")
	}
	first := &lazyPart{ctx: t.Context(), part: p, reads: reads}
	defer first.close()
	exerciseWindow(t, first, data, 0)
	// A callback may start a second scan while its outer scan is pinned.
	// The second reader must fall back to pread without waiting for a map.
	second := &lazyPart{ctx: t.Context(), part: p, reads: reads}
	defer second.close()
	exerciseWindow(t, second, data, 0)
	if second.window != nil {
		t.Fatal("exceeded mapping budget")
	}
	requireOK(t, reads.acquire(t.Context()))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	waiting := &lazyPart{ctx: ctx, part: p, reads: reads}
	defer waiting.close()
	if _, err := waiting.ReadAt(make([]byte, 1), 0); !errors.Is(err, context.DeadlineExceeded) || waiting.file != nil {
		t.Fatal("cancellation did not interrupt admission", err)
	}
	reads.release()
	if _, err := waiting.ReadAt(make([]byte, 1), 0); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("accepted canceled read", err)
	}
	first.close()
	requireOK(t, os.Truncate(p.path, 4))
	broken := &lazyPart{ctx: t.Context(), part: p, reads: reads}
	defer broken.close()
	if _, err := broken.ReadAt(make([]byte, 1), 0); err == nil {
		t.Fatal("accepted truncated part")
	}
	if len(reads.active) != 0 || len(reads.mappings) != 0 {
		t.Fatal("leaked file reservation")
	}
	cfg.MaxConcurrency = 0
	reads, err = newPartReads(&cfg)
	requireOK(t, err)
	if cap(reads.active) != min(256, 16*runtime.GOMAXPROCS(0)) || cap(reads.mappings)*mapWindow > maxMappedBytes {
		t.Fatal("unbounded defaults")
	}
	cfg.MaxConcurrency = -1
	o := testOptions()
	o.Reads = &cfg
	if db, err := Open(t.TempDir(), o); err == nil {
		db.Close()
		t.Fatal("negative concurrency accepted")
	}
}

func wideRows() []logdata.Row {
	rows := seqRows(0, 100)
	for i, r := range rows {
		for j := range 44 {
			r.Fields[fmt.Sprintf("sample.%03d", j)] = strconv.Itoa(1 + i*j + i)
		}
	}
	return rows
}

func TestReadPinnedColumnsDuringRewrite(t *testing.T) {
	for _, disable := range []bool{false, true} {
		t.Run(fmt.Sprintf("pread-%v", disable), func(t *testing.T) {
			cfg := DefaultReadOptions()
			cfg.DisableMmap = cfg.DisableMmap || disable
			cfg.MaxConcurrency = 1
			o := testOptions()
			o.Reads = &cfg
			o.CacheBytes = -1
			db := openTest(t, t.TempDir(), o)
			rows := wideRows()
			requireOK(t, db.Write(t.Context(), tenantA, rows))
			requireOK(t, db.Flush())
			p := db.days["20261225"].parts[0]
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			stats := &ScanStats{}
			requireOK(t, db.Scan(ctx, tenantA, ScanOptions{Details: true, Stats: stats}, func([]logdata.Row) error { return nil }))
			if len(stats.Columns) == 0 {
				t.Fatal("missing physical column diagnostics")
			}
			for _, col := range stats.Columns {
				if col.Part != filepath.Base(p.path) {
					t.Fatalf("wrong diagnostic part name %q", col.Part)
				}
			}
			stop := errors.New("stop")
			err := db.ScanBlocks(ctx, tenantA, ScanOptions{}, func(block *ColumnBlock) error {
				for j := range 22 {
					_, err := block.Column(fmt.Sprintf("sample.%03d", j))
					if err != nil {
						return err
					}
				}
				if (block.file.window == nil) != cfg.DisableMmap {
					t.Fatal("unexpected read mode")
				}
				if len(db.reads.active) != 0 || p.refs.Load() == 0 {
					t.Fatal("incorrect read slot or pin lifetime")
				}
				n, err := db.Delete(ctx, tenantA, func(r logdata.Row) bool { return r.Time == rows[12].Time })
				if err != nil {
					return err
				}
				if n != 1 || !p.remove.Load() {
					t.Fatal("old part not retired", n)
				}
				if _, err := os.Stat(p.path); err != nil {
					return err
				}
				sel, err := block.SelectTime(0, 0)
				if err != nil {
					return err
				}
				got, err := block.Rows(sel, nil, false)
				if err != nil {
					return err
				}
				if len(got) != len(rows) || !maps.Equal(got[12].Fields, rows[12].Fields) {
					t.Fatal("pinned snapshot changed")
				}
				return stop
			})
			if !errors.Is(err, stop) {
				t.Fatal(err)
			}
			if _, err := os.Stat(p.path); !os.IsNotExist(err) || p.refs.Load() != 0 || len(db.reads.mappings) != 0 {
				t.Fatal("old part still pinned", err)
			}
			if got := readTest(t, db, tenantA, ScanOptions{}); len(got) != 99 {
				t.Fatal("wrong replacement row count", len(got))
			}
			if len(db.reads.active) != 0 || len(db.reads.mappings) != 0 {
				t.Fatal("leaked query resources")
			}
		})
	}
}

func TestReadColumnChecksumWithMappings(t *testing.T) {
	for _, disable := range []bool{false, true} {
		cfg := DefaultReadOptions()
		cfg.DisableMmap = cfg.DisableMmap || disable
		o := testOptions()
		o.Reads = &cfg
		db := openTest(t, t.TempDir(), o)
		requireOK(t, db.Write(t.Context(), tenantA, wideRows()))
		requireOK(t, db.Flush())
		p := db.days["20261225"].parts[0]
		cols := p.blocks[0].Columns
		c := cols[len(cols)-1]
		f, err := os.OpenFile(p.path, os.O_RDWR, 0600)
		requireOK(t, err)
		var one [1]byte
		_, err = f.ReadAt(one[:], c.Offset)
		requireOK(t, err)
		one[0] ^= 1
		_, err = f.WriteAt(one[:], c.Offset)
		requireOK(t, err)
		requireOK(t, f.Close())
		err = db.Scan(t.Context(), tenantA, ScanOptions{}, func([]logdata.Row) error { t.Fatal("emitted corrupted row"); return nil })
		if err == nil || !strings.Contains(err.Error(), "checksum") || len(db.reads.mappings) != 0 {
			t.Fatal("checksum failed to protect read", err)
		}
	}
}
