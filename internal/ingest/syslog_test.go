package ingest

import (
	"bufio"
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

func TestSyslogSenderSchemas(t *testing.T) {
	data, err := os.ReadFile("testdata/syslog.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name, Wire string
		Want       map[string]string
	}
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 1, 2, 17, 0, 0, 0, time.UTC)
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			got := ParseSyslog(tc.Wire, now, time.UTC)
			systemFields(t, got, tc.Want)
			if tc.Want["cef.name"] != "" && got["message"] != "" {
				t.Fatal("raw CEF remained in message", got)
			}
			if tc.Want["message"] != "" && got["cef.version"] != "" {
				t.Fatal("partial CEF fields published", got)
			}
		})
	}
}

func syslogListen(t *testing.T, s *Server, cfg SyslogConfig) *SyslogListener {
	t.Helper()
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:0"
	}
	l, err := s.ListenSyslog(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := l.Close(); err != nil {
			t.Error(err)
		}
	})
	return l
}

func syslogDial(t *testing.T, l *SyslogListener) net.Conn {
	t.Helper()
	c, err := net.DialTimeout(l.Addr().Network(), l.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func syslogSend(t *testing.T, c net.Conn, data string) {
	t.Helper()
	if n, err := io.WriteString(c, data); err != nil || n != len(data) {
		t.Fatalf("sent %d of %d bytes: %v", n, len(data), err)
	}
}

func TestSyslogTCPFraming(t *testing.T) {
	s, events := systemReceiver(t)
	l := syslogListen(t, s, SyslogConfig{Network: "tcp", Tenant: logdata.Tenant{Account: 42, Project: 7}, UseRemoteIP: true})
	c := syslogDial(t, l)
	line := "<34>1 2026-01-02T02:03:04.123456789+01:00 worker api 509 X3 [a@18 env=\"prod\"] Grüße\nline two"
	prefix := fmt.Sprintf("%d ", len(line))
	// An octet-count header, a Unicode word and a payload may span writes.
	for _, part := range []string{prefix[:1], prefix[1:] + line[:8], line[8 : len(line)-6], line[len(line)-6:]} {
		syslogSend(t, c, part)
	}
	e := systemNext(t, events)
	if e.Tenant != l.cfg.Tenant {
		t.Fatal(e.Tenant)
	}
	systemFields(t, e.Fields, map[string]string{
		"_time": "2026-01-02T01:03:04.123456789Z", "_msg": "Grüße\nline two", "a@18.env": "prod",
		"remote_ip": "127.0.0.1", "_stream": "{app_name=\"api\",hostname=\"worker\",proc_id=\"509\"}",
	}, "message", "timestamp")
	syslogSend(t, c, prefix+line+prefix+line+"\r\n<13>Jan  1 08:35:30 router dns[543]: ready\n")
	for _, want := range []string{"Grüße\nline two", "Grüße\nline two", "ready"} {
		if got := systemNext(t, events).Fields["_msg"]; got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	syslogSend(t, c, "<12>1 - shaper sensor 42 M2 - final unframed")
	c.Close()
	if systemNext(t, events).Fields["_msg"] != "final unframed" {
		t.Fatal("dropped trailing event")
	}
}

func TestSyslogUDPBatchAndCEFFallback(t *testing.T) {
	s, events := systemReceiver(t)
	s.DefaultMsg = "no message"
	l := syslogListen(t, s, SyslogConfig{Network: "udp", Timezone: time.FixedZone("east", 19800), UseRemoteIP: true})
	c := syslogDial(t, l)
	syslogSend(t, c, "<189>Jan  1 08:35:30 gateway CEF:0|Acme|Firewall|1.5|101|Denied|7|src=192.0.2.1 msg=policy hit\n"+
		"<14>1 - server proxy 888 TX42 - @cee: {\"message\":\"GET /cart\",\"client\":{\"ip\":\"192.0.2.18\"},\"remote_ip\":\"fake\"}")
	e := systemNext(t, events)
	systemFields(t, e.Fields, map[string]string{
		"_time": "2026-01-01T03:05:30Z", "_msg": "no message", "cef.extension.msg": "policy hit", "remote_ip": "127.0.0.1",
		"_stream": "{app_name=\"CEF\",cef.device_event_class_id=\"101\",cef.device_product=\"Firewall\",cef.device_vendor=\"Acme\",hostname=\"gateway\"}",
	})
	e = systemNext(t, events)
	systemFields(t, e.Fields, map[string]string{
		"_time": logdata.FormatTime(s.Clock().UnixNano()), "_msg": "GET /cart", "client.ip": "192.0.2.18", "remote_ip": "127.0.0.1",
	}, "message")
}

func TestSyslogUnixSockets(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Unix-domain datagram sockets unavailable")
	}
	dir, err := os.MkdirTemp("/tmp", "ovlog-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	for _, network := range []string{"unix", "unixgram"} {
		t.Run(network, func(t *testing.T) {
			s, events := systemReceiver(t)
			path := filepath.Join(dir, network+".sock")
			addr := path
			if network == "unixgram" {
				addr = "unixgram:" + path
			}
			l := syslogListen(t, s, SyslogConfig{Network: "unix", Addr: addr, UseRemoteIP: true, Timezone: time.UTC})
			c := syslogDial(t, l)
			syslogSend(t, c, "<13>Jan  1 03:04:05 app[13]: from socket\x00")
			systemFields(t, systemNext(t, events).Fields, map[string]string{
				"_msg": "from socket", "_time": "2026-01-01T03:04:05Z", "proc_id": "13",
			}, "hostname", "remote_ip")
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Fatalf("owned socket remained after Close: %v", err)
			}
		})
	}
}

func TestSyslogCompression(t *testing.T) {
	for _, tc := range []struct{ network, format string }{
		{"tcp", "gzip"}, {"tcp", "zstd"}, {"udp", "deflate"}, {"udp", "zlib"}, {"udp", "zstd"},
	} {
		t.Run(tc.network+"/"+tc.format, func(t *testing.T) {
			var buf bytes.Buffer
			var w io.WriteCloser
			encoding := tc.format
			switch tc.format {
			case "gzip":
				w = gzip.NewWriter(&buf)
			case "zstd":
				w, _ = zstd.NewWriter(&buf)
			case "deflate":
				w, _ = flate.NewWriter(&buf, 3)
			case "zlib":
				encoding = "deflate"
				w = zlib.NewWriter(&buf)
			}
			io.WriteString(w, "<45>1 - localhost auditd - - - compressed\n")
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}
			s, events := systemReceiver(t)
			l := syslogListen(t, s, SyslogConfig{Network: tc.network, Compression: encoding})
			c := syslogDial(t, l)
			if tc.network == "udp" {
				syslogSend(t, c, "corrupt")
			}
			syslogSend(t, c, buf.String())
			c.Close()
			systemFields(t, systemNext(t, events).Fields, map[string]string{"_msg": "compressed", "app_name": "auditd"})
			if tc.network == "udp" && s.Metrics()["syslog"].Invalid == 0 {
				t.Fatal("corrupt packet did not increment invalid count")
			}
		})
	}
}

func TestSyslogRejectionAndRecovery(t *testing.T) {
	s, events := systemReceiver(t)
	s.MaxLineBytes = 80
	l := syslogListen(t, s, SyslogConfig{Network: "udp"})
	c := syslogDial(t, l)
	syslogSend(t, c, "99 short")
	syslogSend(t, c, "50 short")
	syslogSend(t, c, "<13>1 invalid h app 1 id - wrong timestamp\n")
	syslogSend(t, c, strings.Repeat("z", 4097)+"\n<13>1 - h app 1 id - next line\n")
	if got := systemNext(t, events); got.Fields["_msg"] != "next line" {
		t.Fatalf("unexpected partial event: %v", got)
	}
	if n := s.Metrics()["syslog"].Invalid; n != 4 {
		t.Fatalf("invalid frames = %d, want 4", n)
	}
}

func TestSyslogFrameLimits(t *testing.T) {
	tests := []struct {
		raw, want string
		err       error
	}{
		{"12 hello\nworld!", "hello\nworld!", nil},
		{"2026-01-03T01:02", "2026-01-03T01:02", nil},
		{"16 1234567890123456", "1234567890123456", nil},
		{"12345678901234567\n", "", errSyslogLongLine},
		{"12345678901234567", "", errSyslogLongLine},
		{"14 not complete", "", io.ErrUnexpectedEOF},
		{"", "", io.EOF},
	}
	for _, tc := range tests {
		got, err := syslogFrame(bufio.NewReaderSize(strings.NewReader(tc.raw), 16), 16)
		if !errors.Is(err, tc.err) || got != tc.want {
			t.Errorf("syslogFrame(%q) = %q, %v. Want %q, %v", tc.raw, got, err, tc.want, tc.err)
		}
	}
}

func TestSyslogOptionsAndFlagIsolation(t *testing.T) {
	fs := flag.NewFlagSet("system", flag.ContinueOnError)
	var flags SystemFlags
	flags.Register(fs)
	if err := fs.Parse([]string{
		"-journald.tenantID=19:5", "-journald.ignoreFields=GARBAGE*", "-journald.includeEntryMetadata",
		"-syslog.timezone=UTC", "-syslog.listenAddr.tcp=127.0.0.1:0,127.0.0.1:0", "-syslog.tenantID.tcp=32:1,73:9",
		"-syslog.streamFields.tcp=[\"hostname\",\"cluster\"]", "-syslog.ignoreFields.tcp=proc*,msg_id",
		"-syslog.extraFields.tcp={\"cluster\":\"ch1\"}", "-syslog.useRemoteIP.tcp", "-syslog.useLocalTimestamp.tcp",
		"-syslog.decolorizeFields.tcp=_msg",
	}); err != nil {
		t.Fatal(err)
	}
	s, events := systemReceiver(t)
	ls, err := flags.Start(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	defer ls.Close()
	if len(ls) != 2 || s.Journal.Tenant.String() != "19:5" || !s.Journal.IncludeEntryMetadata {
		t.Fatalf("listeners %d, journal %+v", len(ls), s.Journal)
	}
	line := "<13>1 2025-12-25T10:30:00Z worker app 12 M3 - \x1b[31mred\x1b[0m\n"
	for _, l := range ls {
		c := syslogDial(t, l)
		syslogSend(t, c, line)
		e := systemNext(t, events)
		if e.Tenant.String() != l.cfg.Tenant.String() {
			t.Fatal(e.Tenant)
		}
		switch e.Tenant.String() {
		case "32:1":
			if e.Time != s.Clock().UnixNano() {
				t.Fatal(e.Time)
			}
			systemFields(t, e.Fields, map[string]string{
				"_msg": "red", "timestamp": "2025-12-25T10:30:00Z", "remote_ip": "127.0.0.1",
				"_stream": "{cluster=\"ch1\",hostname=\"worker\"}",
			}, "proc_id", "msg_id")
		case "73:9":
			systemFields(t, e.Fields, map[string]string{"_msg": "\x1b[31mred\x1b[0m", "_time": "2025-12-25T10:30:00Z", "proc_id": "12"}, "cluster", "timestamp", "remote_ip")
		default:
			t.Fatal(e.Tenant)
		}
	}
}

func TestSyslogShutdownWithIdleConnections(t *testing.T) {
	s, events := systemReceiver(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	l, err := s.ListenSyslog(ctx, SyslogConfig{Network: "tcp", Addr: "127.0.0.1:0"})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	for range 8 {
		c := syslogDial(t, l)
		syslogSend(t, c, "<13>1 - h app - - - sent\n")
		systemNext(t, events)
	}
	cancel()
	done := make(chan error, 1)
	go func() { done <- l.Close() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Close blocked on idle streams")
	}
}

func FuzzSyslog(f *testing.F) {
	f.Add("<13>1 - host app 20 2 [bad key=")
	f.Add("<14>Jan  2 04:05:06 h CEF:0|v|p|1|id|name|9|a=ok b=c")
	f.Add("18446744073709551615 count")
	f.Add("4 foo\n5 hello")
	f.Fuzz(func(t *testing.T, raw string) {
		in := bufio.NewReaderSize(strings.NewReader(raw), 32)
		for i := 0; i <= len(raw); i++ {
			frame, err := syslogFrame(in, 2048)
			if err != nil {
				return
			}
			if len(frame) > 2048 {
				t.Fatal("frame exceeded budget")
			}
			ParseSyslog(frame, time.Unix(0, 0), time.UTC)
		}
		t.Fatal("framing made no progress")
	})
}

func TestSyslogStartupBarrier(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprintf("activate=%t", commit), func(t *testing.T) {
			fs := flag.NewFlagSet("system", flag.ContinueOnError)
			var flags SystemFlags
			flags.Register(fs)
			if err := fs.Parse([]string{"-syslog.listenAddr.tcp=127.0.0.1:0", "-syslog.listenAddr.udp=127.0.0.1:0"}); err != nil {
				t.Fatal(err)
			}
			server, events := systemReceiver(t)
			ready := make(chan struct{})
			ls, err := flags.StartWhenReady(t.Context(), server, ready)
			if err != nil {
				t.Fatal(err)
			}
			defer ls.Close()
			for _, l := range ls {
				c := syslogDial(t, l)
				syslogSend(t, c, "<13>1 2025-12-25T10:30:00Z worker app 12 M3 - "+l.Addr().Network()+"\n")
			}
			select {
			case e := <-events:
				t.Fatal("accepted before startup finished", e)
			case <-time.After(50 * time.Millisecond):
			}
			if commit {
				close(ready)
				seen := map[string]bool{}
				for range ls {
					seen[systemNext(t, events).Fields["_msg"]] = true
				}
				if !seen["udp"] || !seen["tcp"] {
					t.Fatal(seen)
				}
			}
			if err := ls.Close(); err != nil {
				t.Fatal(err)
			}
			if len(events) != 0 {
				t.Fatal("unexpected writes during shutdown")
			}
		})
	}
}
