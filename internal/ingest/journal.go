package ingest

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// JournalConfig sets defaults for systemd-journal-upload. Explicit request
// settings take precedence, so enforce tenant identity at the trust boundary.
type JournalConfig struct {
	TimeField            string
	StreamFields         []string
	IgnoreFields         []string
	Tenant               logdata.Tenant
	IncludeEntryMetadata bool
	UseRemoteIP          bool
}

var journalStreamFields = []string{"_MACHINE_ID", "_HOSTNAME", "_SYSTEMD_UNIT"}

func (s *Server) RegisterJournal(mux *http.ServeMux) {
	// journal-upload appends /upload to the URL from journal-upload.conf.
	mux.HandleFunc("/insert/journald/upload", s.HTTP("journald", s.journalUpload))
}

func (s *Server) journalUpload(b *Batch, w http.ResponseWriter, r *http.Request) error {
	switch r.Method {
	case http.MethodOptions:
		w.WriteHeader(http.StatusNoContent)
		return nil
	case http.MethodPost, http.MethodPut:
	default:
		w.Header().Set("Allow", "POST, PUT, OPTIONS")
		http.Error(w, "expected POST or PUT", http.StatusMethodNotAllowed)
		return nil
	}
	if r.Header.Get("Content-Type") != "application/vnd.fdo.journal" {
		return fmt.Errorf("expected Content-Type application/vnd.fdo.journal")
	}
	// Newer senders negotiate compression on the initial uncompressed upload.
	w.Header().Set("Accept-Encoding", "zstd")
	cfg := s.Journal
	if r.Header.Get("AccountID") == "" && r.Header.Get("ProjectID") == "" {
		b.Tenant = cfg.Tenant
	}
	if b.Options.IgnoreFields == nil {
		b.Options.IgnoreFields = cfg.IgnoreFields
	}
	if cfg.StreamFields == nil {
		cfg.StreamFields = journalStreamFields
	}
	if len(b.Options.TimeFields) > 0 {
		cfg.TimeField = b.Options.TimeFields[0]
	}
	if cfg.TimeField == "" {
		cfg.TimeField = "__REALTIME_TIMESTAMP"
	}
	// Journal timestamps are always microseconds. Resolve both fields here
	// before normalization, including the special double-underscore metadata.
	b.Options.TimeFields = nil
	b.Options.MsgFields = nil
	var remoteIP string
	if cfg.UseRemoteIP {
		remoteIP, _, _ = net.SplitHostPort(r.RemoteAddr)
	}
	in := bufio.NewReaderSize(systemChunkReader{r.Body, b}, 32<<10)
	for {
		f, err := journalEntry(in, b.LineLimit())
		if err == io.EOF {
			return nil
		}
		if err != nil {
			b.Skip(err)
			return fmt.Errorf("cannot read journal export: %w", err)
		}
		ts := journalTimestamp(f[cfg.TimeField])
		delete(f, cfg.TimeField)
		if !cfg.IncludeEntryMetadata {
			for k := range f {
				if strings.HasPrefix(k, "__") {
					delete(f, k)
				}
			}
		}
		if len(f) == 0 {
			continue
		}
		if msg, ok := f["MESSAGE"]; ok {
			f["_msg"] = msg
			delete(f, "MESSAGE")
		}
		if pri := f["PRIORITY"]; pri != "" {
			f["level"] = syslogLevel(pri)
		}
		if remoteIP != "" {
			f["remote_ip"] = remoteIP
		}
		if err := b.Add(Record{Fields: f, Timestamp: ts, StreamFields: cfg.StreamFields}); err != nil {
			if b.WriteError() != nil {
				return err
			}
			b.Skip(err)
		}
	}
}

func journalTimestamp(s string) int64 {
	us, err := strconv.ParseInt(s, 10, 64)
	if err != nil || us > math.MaxInt64/1000 || us < math.MinInt64/1000 {
		return 0 // absent or invalid values use the batch receive time
	}
	return us * 1000
}

// journalEntry reads a single systemd journal export entry. Binary data may
// contain any bytes, including embedded blank lines and NULs. Bound the total
// wire size of the entry before allocating storage for a declared length.
func journalEntry(in *bufio.Reader, limit int) (map[string]string, error) {
	var fields map[string]string
	left := limit
	for {
		line, err := journalLine(in, left)
		if err == io.EOF && fields != nil {
			return fields, nil
		}
		if err != nil {
			return nil, err
		}
		if len(line) == 0 {
			if fields != nil {
				return fields, nil
			}
			continue
		}
		if fields == nil {
			fields = make(map[string]string)
		}
		left -= len(line) + 1
		name, value, text := bytes.Cut(line, []byte{'='})
		// Copy the name before another read invalidates ReadSlice's buffer.
		key := string(name)
		if !text {
			var size [8]byte
			if _, err := io.ReadFull(in, size[:]); err != nil {
				return nil, fmt.Errorf("truncated binary field size")
			}
			n := binary.LittleEndian.Uint64(size[:])
			left -= len(size) + 1
			if left < 0 || n > uint64(left) {
				return nil, fmt.Errorf("journal entry exceeds %d bytes", limit)
			}
			left -= int(n)
			value = make([]byte, int(n))
			if _, err := io.ReadFull(in, value); err != nil {
				return nil, fmt.Errorf("truncated binary field payload")
			}
			c, err := in.ReadByte()
			if err != io.EOF && (err != nil || c != '\n') {
				return nil, fmt.Errorf("missing newline after binary field")
			}
		}
		if journalFieldName(key) {
			// The shared model is single-valued. Match journal ingestion's
			// last-value rule for repeated field names.
			fields[key] = string(value)
		}
	}
}

// journalLine includes the newline in the byte budget but returns only the
// field contents. An entry-terminating blank line does not consume the budget.
func journalLine(in *bufio.Reader, left int) ([]byte, error) {
	var long []byte
	for {
		b, err := in.ReadSlice('\n')
		if len(b) == 0 && err == io.EOF && len(long) == 0 {
			return nil, io.EOF
		}
		if len(long) == 0 && len(b) == 1 && b[0] == '\n' {
			return nil, nil
		}
		if len(long)+len(b) > left {
			return nil, fmt.Errorf("journal entry exceeds size limit")
		}
		if err == bufio.ErrBufferFull {
			long = append(long, b...)
			continue
		}
		if err != nil && err != io.EOF {
			return nil, err
		}
		if len(long) > 0 {
			b = append(long, b...)
		}
		return bytes.TrimSuffix(b, []byte{'\n'}), nil
	}
}

func journalFieldName(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c != '_' && !(c >= 'A' && c <= 'Z') && !(i > 0 && c >= '0' && c <= '9') {
			return false
		}
	}
	return true
}
