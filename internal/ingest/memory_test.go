package ingest

import (
	"flag"
	"testing"
)

// Keep cache sizing in step with the stream listener's actual default.
func TestSyslogBatchSlots(t *testing.T) {
	var f SystemFlags
	fs := flag.NewFlagSet("syslog", flag.ContinueOnError)
	f.Register(fs)
	if err := fs.Parse([]string{"-syslog.listenAddr.tcp=127.0.0.1:0", "-syslog.listenAddr.udp=127.0.0.1:0"}); err != nil {
		t.Fatal(err)
	}
	listeners, err := f.Start(t.Context(), new(Server))
	if err != nil {
		t.Fatal(err)
	}
	defer listeners.Close()
	var want int64
	for _, l := range listeners {
		if l.packet != nil {
			want++
		} else {
			want += int64(l.cfg.MaxConnections)
		}
	}
	if got := f.SyslogBatchSlots(); got != want {
		t.Fatalf("got %d slots for %d possible readers", got, want)
	}
}
