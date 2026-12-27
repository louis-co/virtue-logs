package store

import (
	"context"
	"errors"
	"io"
	"os"
	"runtime"
	"runtime/debug"
	"strconv"
)

// ReadOptions controls immutable local part reads. Use DefaultReadOptions
// before overriding individual fields. Open copies these settings.
type ReadOptions struct {
	MaxConcurrency          int
	DisableMmap             bool
	DisableMincore          bool
	DisableAdviseRandomRead bool
	DisableFadvise          bool
}

func DefaultReadOptions() ReadOptions {
	return ReadOptions{
		MaxConcurrency:          min(256, 16*runtime.GOMAXPROCS(0)),
		DisableAdviseRandomRead: true,
		DisableMmap:             strconv.IntSize < 64 || !canMap,
	}
}

// A slot covers the filesystem operation only, never a visitor callback
// or an asynchronous handoff. Mapping reservations are separate so that a
// suspended scan can never prevent new readers from using pread.
type partReads struct {
	options  ReadOptions
	active   chan struct{}
	mappings chan struct{}
	// A database-wide allowance for additional automatic count readers.
	// Queries without a free slot do the work on the caller.
	countReaders chan struct{}
}

const (
	mapWindow      = 1 << 20
	maxMappedBytes = 64 << 20
	mapWarmup      = 16
	largeStream    = 4 << 20
	canMap         = runtime.GOOS == "linux" || runtime.GOOS == "darwin"
)

func newPartReads(options *ReadOptions) (*partReads, error) {
	cfg := DefaultReadOptions()
	if options != nil {
		cfg = *options
		if cfg.MaxConcurrency < 0 {
			return nil, errors.New("fs.maxConcurrency must be non-negative")
		}
		if cfg.MaxConcurrency == 0 {
			cfg.MaxConcurrency = DefaultReadOptions().MaxConcurrency
		}
	}
	if strconv.IntSize < 64 || !canMap {
		cfg.DisableMmap = true
	}
	return &partReads{
		options:      cfg,
		active:       make(chan struct{}, cfg.MaxConcurrency),
		mappings:     make(chan struct{}, min(cfg.MaxConcurrency, maxMappedBytes/mapWindow)),
		countReaders: make(chan struct{}, min(7, cfg.MaxConcurrency-1, runtime.GOMAXPROCS(0)-1)),
	}, nil
}

func (r *partReads) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case r.active <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (r *partReads) release() { <-r.active }

// lazyPart belongs to a single pinned part scan. No mapped bytes are exposed
// to decoders, column caches or application callbacks.
type lazyPart struct {
	ctx     context.Context
	part    *part
	reads   *partReads
	stream  bool
	file    *os.File
	noMap   bool
	window  []byte
	base    int64
	pages   []byte
	samples int
	buffer  []byte
}

// Diagnostics may request the logical part name even before the first
// physical read, for example when all requested columns are constants.
func (p *lazyPart) Name() string { return p.part.path }

func (p *lazyPart) open() error {
	file, err := os.Open(p.part.path)
	if err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != p.part.size {
		file.Close()
		if err != nil {
			return err
		}
		return errors.New("unexpected size or type of immutable part")
	}
	p.file = file
	cfg := p.reads.options
	p.noMap = cfg.DisableMmap || p.stream
	if p.stream {
		if !cfg.DisableFadvise && p.part.size >= largeStream {
			adviseStream(file)
		}
	} else if !cfg.DisableAdviseRandomRead {
		adviseRandom(file)
	}
	return nil
}

func (p *lazyPart) close() {
	p.unmap()
	if p.file != nil {
		_ = p.file.Close()
		p.file = nil
	}
}

func (p *lazyPart) unmap() {
	if p.window == nil {
		return
	}
	if unmapWindow(p.window) == nil {
		<-p.reads.mappings
	} else {
		// Preserve the reservation on failure. Even a broken filesystem
		// cannot cause unbounded growth through repeated map attempts.
		p.noMap = true
	}
	p.window = nil
	p.pages = nil
}

func (p *lazyPart) ReadAt(b []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("negative column offset")
	}
	if len(b) == 0 {
		return 0, nil
	}
	if off >= p.part.size {
		return 0, io.EOF
	}
	if data := p.part.resident; data != nil {
		if err := p.ctx.Err(); err != nil {
			return 0, err
		}
		n := copy(b, data[off:])
		if n != len(b) {
			return n, io.EOF
		}
		return n, nil
	}
	if err := p.reads.acquire(p.ctx); err != nil {
		return 0, err
	}
	defer p.reads.release()
	if p.file == nil {
		if err := p.open(); err != nil {
			return 0, err
		}
	}
	if p.stream && p.part.size >= largeStream && len(b) <= 32<<10 {
		return p.streamRead(b, off)
	}
	if p.noMap || len(b) > 16<<10 || int64(len(b)) > p.part.size-off {
		return p.file.ReadAt(b, off)
	}
	base := off / mapWindow * mapWindow
	if off-base+int64(len(b)) > mapWindow {
		return p.file.ReadAt(b, off)
	}
	if p.base != base {
		p.unmap()
		p.base, p.samples = base, 0
	}
	if p.window == nil {
		// Preparing and checking a mapping costs more than a few isolated
		// reads. A selective lookup should never pay that fixed cost.
		if p.samples < mapWarmup {
			p.samples++
			return p.file.ReadAt(b, off)
		}
		if !p.mapAt(base) {
			return p.file.ReadAt(b, off)
		}
	}
	start := int(off - p.base)
	if p.pages != nil {
		for i := start / pageSize; i <= (start+len(b)-1)/pageSize; i++ {
			if p.pages[i]&1 == 0 {
				// Cold storage goes through a blocking system call so Go can
				// schedule other work while waiting on disk.
				return p.file.ReadAt(b, off)
			}
		}
	}
	if !copyMapped(b, p.window[start:start+len(b)]) {
		p.unmap()
		p.noMap = true
		return p.file.ReadAt(b, off)
	}
	return len(b), nil
}

var pageSize = os.Getpagesize()

// Merges read every column in order. Coalesce short contiguous reads so
// disabling the OS cache does not turn each column into a disk operation.
func (p *lazyPart) streamRead(b []byte, off int64) (int, error) {
	if off < p.base || off-p.base > int64(len(p.buffer)-len(b)) {
		if p.buffer == nil {
			p.buffer = make([]byte, 128<<10)
		}
		p.base = off
		n, err := p.file.ReadAt(p.buffer[:cap(p.buffer)], off)
		p.buffer = p.buffer[:n]
		if err != nil && (err != io.EOF || n < len(b)) {
			return copy(b, p.buffer), err
		}
	}
	return copy(b, p.buffer[off-p.base:]), nil
}

func (p *lazyPart) mapAt(base int64) bool {
	if p.noMap {
		return false
	}
	select {
	case p.reads.mappings <- struct{}{}:
	default:
		return false
	}
	size := int(min(mapWindow, p.part.size-base))
	w, err := mapReadOnly(p.file, base, size, !p.reads.options.DisableAdviseRandomRead)
	if err != nil {
		<-p.reads.mappings
		p.noMap = true
		return false
	}
	p.window = w
	if !p.reads.options.DisableMincore {
		p.pages = residentPages(w)
		if p.pages == nil {
			p.unmap()
			p.noMap = true
			return false
		}
	}
	return true
}

// An external truncation between fstat and copying a mapped column can
// otherwise deliver a fatal SIGBUS. Convert only address faults in this
// goroutine's copy into a pread retry and keep all other panics visible.
func copyMapped(dst, src []byte) (ok bool) {
	defer debug.SetPanicOnFault(debug.SetPanicOnFault(true))
	defer func() {
		if fault := recover(); fault != nil {
			if _, ok := fault.(interface {
				runtime.Error
				Addr() uintptr
			}); !ok {
				panic(fault)
			}
		}
	}()
	copy(dst, src)
	return true
}
