package ingest

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// SyslogConfig describes one listener. Distinct listeners may use different
// tenant, transform, compression and TLS settings. TLS is limited to TCP.
type SyslogConfig struct {
	Network           string // tcp, udp, unix or unixgram
	Addr              string
	Compression       string // none, gzip, deflate or zstd
	Tenant            logdata.Tenant
	Options           Options
	Timezone          *time.Location
	UseLocalTimestamp bool
	UseRemoteIP       bool
	TLS               *tls.Config
	MaxConnections    int // zero defaults to 1024
}

// SyslogListener owns the listening socket and all connected streams.
type SyslogListener struct {
	cfg      SyslogConfig
	server   *Server
	ctx      context.Context
	cancel   context.CancelFunc
	addr     net.Addr
	stream   net.Listener
	packet   net.PacketConn
	socket   os.FileInfo
	once     sync.Once
	wg       sync.WaitGroup
	mu       sync.Mutex
	conns    map[net.Conn]struct{}
	closeErr error
}

// ListenSyslog binds synchronously and reads in the background until either
// ctx is canceled or Close is called. A failed bind leaves no running reader.
func (s *Server) ListenSyslog(ctx context.Context, cfg SyslogConfig) (*SyslogListener, error) {
	return s.listenSyslog(ctx, cfg, nil)
}

func (s *Server) listenSyslog(ctx context.Context, cfg SyslogConfig, ready <-chan struct{}) (*SyslogListener, error) {
	if cfg.Network == "unix" && strings.HasPrefix(cfg.Addr, "unixgram:") {
		cfg.Network, cfg.Addr = "unixgram", strings.TrimPrefix(cfg.Addr, "unixgram:")
	}
	if cfg.Addr == "" {
		return nil, errors.New("empty syslog address")
	}
	if cfg.TLS != nil && cfg.Network != "tcp" {
		return nil, errors.New("syslog TLS requires TCP")
	}
	if cfg.MaxConnections <= 0 {
		cfg.MaxConnections = 1024
	}
	switch cfg.Compression {
	case "none":
		cfg.Compression = ""
	case "", "zstd", "gzip", "deflate":
	default:
		return nil, fmt.Errorf("unknown syslog compression %q", cfg.Compression)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var lc net.ListenConfig
	l := &SyslogListener{cfg: cfg, server: s}
	switch cfg.Network {
	case "tcp", "unix":
		ln, err := lc.Listen(ctx, cfg.Network, cfg.Addr)
		if err != nil {
			return nil, err
		}
		l.stream, l.addr = ln, ln.Addr()
		l.conns = make(map[net.Conn]struct{})
		if unix, ok := ln.(*net.UnixListener); ok {
			unix.SetUnlinkOnClose(false)
		}
	case "udp", "unixgram":
		pc, err := lc.ListenPacket(ctx, cfg.Network, cfg.Addr)
		if err != nil {
			return nil, err
		}
		l.packet, l.addr = pc, pc.LocalAddr()
	default:
		return nil, fmt.Errorf("unsupported syslog network %q", cfg.Network)
	}
	if cfg.Network == "unix" || cfg.Network == "unixgram" {
		l.socket, _ = os.Lstat(cfg.Addr)
	}
	l.ctx, l.cancel = context.WithCancel(ctx)
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		if ready != nil {
			select {
			case <-l.ctx.Done():
				return
			case <-ready:
			}
		}
		if l.packet != nil {
			l.receivePackets()
		} else {
			l.accept()
		}
	}()
	context.AfterFunc(l.ctx, func() { _ = l.Close() })
	return l, nil
}

func (l *SyslogListener) Addr() net.Addr { return l.addr }

func (l *SyslogListener) Close() error {
	l.once.Do(func() {
		l.cancel()
		if l.packet != nil {
			l.closeErr = l.packet.Close()
		} else {
			l.closeErr = l.stream.Close()
			l.mu.Lock()
			for conn := range l.conns {
				_ = conn.Close()
			}
			l.mu.Unlock()
		}
		l.wg.Wait()
		// Never remove a pre-existing socket or a replacement bound after
		// our path was unlinked. Unix datagram sockets need explicit cleanup.
		if l.socket != nil {
			if fi, err := os.Lstat(l.cfg.Addr); err == nil && os.SameFile(l.socket, fi) {
				l.closeErr = errors.Join(l.closeErr, os.Remove(l.cfg.Addr))
			}
		}
	})
	return l.closeErr
}

func (l *SyslogListener) accept() {
	for {
		conn, err := l.stream.Accept()
		if err != nil {
			if l.ctx.Err() != nil {
				return
			}
			// A temporarily exhausted descriptor table must not spin.
			l.invalid(err)
			select {
			case <-l.ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
				continue
			}
		}
		l.mu.Lock()
		if l.ctx.Err() != nil || len(l.conns) >= l.cfg.MaxConnections {
			l.mu.Unlock()
			_ = conn.Close()
			l.invalid(errors.New("syslog connection limit reached"))
			continue
		}
		l.conns[conn] = struct{}{}
		l.wg.Add(1)
		l.mu.Unlock()
		go l.receiveStream(conn)
	}
}

func (l *SyslogListener) receiveStream(conn net.Conn) {
	defer func() {
		_ = conn.Close()
		l.mu.Lock()
		delete(l.conns, conn)
		l.mu.Unlock()
		l.wg.Done()
	}()
	var reader io.Reader = conn
	if l.cfg.TLS != nil {
		c := tls.Server(conn, l.cfg.TLS)
		ctx, cancel := context.WithTimeout(l.ctx, 10*time.Second)
		err := c.HandshakeContext(ctx)
		cancel()
		if err != nil {
			l.invalid(err)
			return
		}
		reader = c
	}
	l.receive(reader, conn.RemoteAddr(), bufio.NewReaderSize(nil, 32<<10))
}

func (l *SyslogListener) receivePackets() {
	size := 65536
	if l.cfg.Network == "unixgram" {
		size = max(size, l.server.LineLimit()+1)
	}
	packet := make([]byte, size)
	in := bufio.NewReaderSize(nil, 4096)
	for {
		n, from, err := l.packet.ReadFrom(packet)
		if err != nil {
			if l.ctx.Err() != nil {
				return
			}
			if l.cfg.Network != "unixgram" {
				l.server.udpErrors.Add(1)
			}
			l.invalid(err)
			continue
		}
		if l.cfg.Network != "unixgram" {
			l.server.udpPackets.Add(1)
		}
		if n == len(packet) {
			if l.cfg.Network != "unixgram" {
				l.server.udpErrors.Add(1)
			}
			l.invalid(errors.New("possibly truncated syslog datagram"))
			continue
		}
		l.receive(bytes.NewReader(packet[:n]), from, in)
	}
}

func (l *SyslogListener) invalid(err error) {
	l.server.NewBatch(l.ctx, "syslog", l.cfg.Tenant, l.cfg.Options).Skip(err)
}

// systemChunkReader flushes the current batch before a stream read can
// block. A persistent Syslog or journal sender can pause mid-record
// without holding back the preceding complete events.
type systemChunkReader struct {
	io.Reader
	b *Batch
}

func (r systemChunkReader) Read(p []byte) (int, error) {
	if err := r.b.Flush(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

func (l *SyslogListener) receive(src io.Reader, addr net.Addr, in *bufio.Reader) {
	b := l.server.NewBatch(l.ctx, "syslog", l.cfg.Tenant, l.cfg.Options)
	b.stats.Requests.Add(1)
	if l.packet != nil && l.cfg.Network != "unixgram" {
		defer func() {
			if b.skipped > 0 || b.failed != nil {
				l.server.udpErrors.Add(1)
			}
		}()
	}
	var remoteIP string
	if l.cfg.UseRemoteIP && addr != nil {
		remoteIP, _, _ = net.SplitHostPort(addr.String())
	}
	if l.cfg.Compression != "" {
		decoded, err := decodeBody(io.NopCloser(src), l.cfg.Compression, "syslog")
		if err != nil {
			b.Skip(err)
			return
		}
		defer decoded.Close()
		src = decoded
	}
	if l.packet == nil {
		src = systemChunkReader{src, b}
	} else if l.cfg.Compression != "" {
		// A datagram is a finite unit. Bound decompression independently of
		// the per-line limit, even if it contains many tiny events.
		plain, err := b.ReadAll(src)
		if err != nil {
			b.Skip(err)
			return
		}
		src = bytes.NewReader(plain)
	}
	in.Reset(src)
	for {
		line, err := syslogFrame(in, b.LineLimit())
		if err != nil {
			if err == errSyslogLongLine {
				b.Skip(err)
				continue // next delimited line is still usable
			}
			if err != io.EOF && b.WriteError() == nil && l.ctx.Err() == nil {
				b.Skip(err)
			}
			break
		}
		if line == "" {
			continue
		}
		now := b.Clock()
		fields, stamp := parseSyslog(line, now, l.cfg.Timezone, !l.cfg.UseLocalTimestamp)
		ts, err := logdata.ParseTime(stamp, now)
		if err != nil {
			b.Skip(err)
			continue
		}
		if fields["_msg"] == "" && fields["message"] != "" {
			fields["_msg"] = fields["message"]
		}
		delete(fields, "message")
		delete(fields, "_time") // embedded CEE cannot override the envelope timestamp
		if remoteIP != "" {
			fields["remote_ip"] = remoteIP
		}
		err = b.Add(Record{Fields: fields, Timestamp: ts, StreamFields: syslogStreamFields})
		if err != nil {
			if b.WriteError() != nil {
				return
			}
			b.Skip(err)
		}
	}
	// Syslog has no application-level acknowledgement. Flush accounts for
	// storage failures in the shared per-protocol metrics.
	_ = b.Flush()
}

var errSyslogLongLine = errors.New("syslog line exceeds size limit")

// syslogFrame supports RFC 6587 octet counting and LF or NUL delimiting.
// Counted records can contain arbitrary delimiters. Oversized counted frames
// terminate this input, since attempting to drain an untrusted length can
// block forever. Delimited records can safely resume after the next separator.
func syslogFrame(in *bufio.Reader, limit int) (string, error) {
	first, err := in.Peek(1)
	if err != nil {
		return "", err
	}
	if first[0] >= '0' && first[0] <= '9' {
		length := 0
		for i := 0; i <= 20; i++ {
			prefix, err := in.Peek(i + 1)
			if err != nil {
				break
			}
			c := prefix[i]
			if c == ' ' {
				if length <= 0 || length > limit {
					return "", fmt.Errorf("invalid syslog octet count")
				}
				_, _ = in.Discard(i + 1)
				frame := make([]byte, length)
				if _, err := io.ReadFull(in, frame); err != nil {
					return "", io.ErrUnexpectedEOF
				}
				return string(frame), nil
			}
			if c < '0' || c > '9' {
				break // plaintext or ISO date without a PRI prefix
			}
			if length <= limit {
				length = 10*length + int(c-'0')
			}
		}
	}
	var line []byte
	long := false
	for {
		if _, err := in.Peek(1); err != nil {
			if err == io.EOF && long {
				return "", errSyslogLongLine
			}
			if err == io.EOF && len(line) > 0 {
				return string(line), nil
			}
			return "", err
		}
		chunk, _ := in.Peek(in.Buffered())
		i := bytes.IndexAny(chunk, "\n\x00")
		n := len(chunk)
		if i >= 0 {
			n = i
		}
		long = long || len(line)+n > limit
		if i >= 0 {
			// A line may span several network reads. Copy the final
			// chunk before any operation which may refill the reader.
			var result string
			if !long {
				if line == nil {
					result = string(chunk[:n])
				} else {
					result = string(append(line, chunk[:n]...))
				}
			}
			_, _ = in.Discard(n + 1)
			if long {
				return "", errSyslogLongLine
			}
			return strings.TrimSuffix(result, "\r"), nil
		}
		if !long {
			line = append(line, chunk...)
		}
		_, _ = in.Discard(n)
	}
}
