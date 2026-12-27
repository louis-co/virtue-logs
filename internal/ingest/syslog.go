package ingest

import (
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

var syslogLevels = [...]string{"emerg", "alert", "critical", "error", "warning", "notice", "info", "debug"}
var syslogFacilities = [...]string{
	"kern", "user", "mail", "daemon", "auth", "syslog", "lpr", "news",
	"uucp", "cron", "authpriv", "ftp", "ntp", "security", "console", "solaris-cron",
	"local0", "local1", "local2", "local3", "local4", "local5", "local6", "local7",
}
var syslogStreamFields = []string{
	"hostname", "app_name", "proc_id",
	"cef.device_vendor", "cef.device_product", "cef.device_event_class_id",
}

func syslogLevel(s string) string {
	if len(s) == 1 && s[0] >= '0' && s[0] <= '7' {
		return syslogLevels[s[0]-'0']
	}
	return s
}

// ParseSyslog parses one unframed RFC 3164 or RFC 5424 record. It returns
// timestamp and message for unpack_syslog. The socket receiver promotes
// those fields to _time and _msg. Unknown payloads survive as plain messages.
func ParseSyslog(line string, now time.Time, zone *time.Location) map[string]string {
	f, _ := parseSyslog(line, now, zone, false)
	return f
}

func parseSyslog(line string, now time.Time, zone *time.Location, takeTime bool) (map[string]string, string) {
	f := make(map[string]string, 16)
	if strings.HasPrefix(line, "<") {
		if raw, rest, ok := strings.Cut(line[1:], ">"); ok {
			if pri, err := strconv.ParseUint(raw, 10, 32); err == nil {
				facility, severity := pri/8, pri%8
				f["priority"] = raw
				f["facility"] = strconv.FormatUint(facility, 10)
				f["severity"] = strconv.FormatUint(severity, 10)
				f["level"] = syslogLevels[severity]
				keyword := "unknown"
				if facility < uint64(len(syslogFacilities)) {
					keyword = syslogFacilities[facility]
				}
				f["facility_keyword"] = keyword
				line = rest
			}
		}
	}
	var msg string
	if rest, ok := strings.CutPrefix(line, "1 "); ok {
		f["format"] = "rfc5424"
		msg = syslog5424(f, rest)
	} else {
		f["format"] = "rfc3164"
		msg = syslog3164(f, line, now, zone)
	}
	var stamp string
	if takeTime {
		stamp = f["timestamp"]
		delete(f, "timestamp")
	}
	switch {
	case strings.HasPrefix(msg, "CEF:") || f["app_name"] == "CEF":
		if fields := parseCEF(strings.TrimPrefix(msg, "CEF:")); fields != nil {
			maps.Copy(f, fields)
			return f, stamp
		}
	case strings.HasPrefix(msg, "@cee:"):
		if fields, err := logdata.FlattenJSON([]byte(msg[len("@cee:"):]), nil); err == nil {
			maps.Copy(f, fields)
			return f, stamp
		}
	}
	if msg != "" {
		f["message"] = msg
	}
	return f, stamp
}

func syslog5424(f map[string]string, line string) string {
	for _, key := range [...]string{"timestamp", "hostname", "app_name", "proc_id", "msg_id"} {
		if line == "" {
			return ""
		}
		f[key], line, _ = strings.Cut(line, " ")
	}
	if rest, ok := strings.CutPrefix(line, "-"); ok {
		return strings.TrimPrefix(rest, " ")
	}
	for strings.HasPrefix(line, "[") {
		rest, ok := syslogSD(f, line[1:])
		if !ok {
			return line // retain malformed structured data for diagnosis
		}
		line = rest
	}
	return strings.TrimPrefix(line, " ")
}

// syslogSD reads exactly one adjacent [id key="value" ...] block. Delimiters
// in quoted values are data, including escaped quotes and closing brackets.
func syslogSD(f map[string]string, line string) (string, bool) {
	i := strings.IndexAny(line, " ]")
	if i <= 0 || i > 128 {
		return "", false
	}
	id := line[:i]
	line = line[i:]
	for {
		line = strings.TrimLeft(line, " ")
		if rest, ok := strings.CutPrefix(line, "]"); ok {
			return rest, true
		}
		i = strings.IndexAny(line, "= ]")
		if i <= 0 || len(line) <= i+1 || line[i] != '=' || line[i+1] != '"' {
			return "", false
		}
		name := line[:i]
		line = line[i+2:]
		n := syslogUnescapedIndex(line, '"')
		if n < 0 {
			return "", false
		}
		if n > 0 {
			f[id+"."+name] = syslogSDValue(line[:n])
		}
		line = line[n+1:]
	}
}

func syslogSDValue(s string) string {
	if !strings.Contains(s, "\\") {
		return s
	}
	// RFC 5424 adds \] to the usual quoted string escapes.
	quoted := "\"" + strings.ReplaceAll(s, "\\]", "]") + "\""
	if value, err := strconv.Unquote(quoted); err == nil {
		return value
	}
	return quoted
}

func syslog3164(f map[string]string, line string, now time.Time, zone *time.Location) string {
	if zone == nil {
		zone = time.Local
	}
	switch {
	case len(line) >= 15 && line[3] == ' ' && line[6] == ' ' && line[9] == ':' && line[12] == ':':
		// BSD timestamps lack the year. A December event delayed until
		// January should land in the previous year's storage partition.
		year := now.In(zone).Year()
		layout := "2006 " + time.Stamp
		t, err := time.ParseInLocation(layout, strconv.Itoa(year)+" "+line[:15], zone)
		if err != nil {
			return line
		}
		if t.After(now.Add(24 * time.Hour)) {
			t = t.AddDate(-1, 0, 0)
		}
		f["timestamp"] = t.UTC().Format(time.RFC3339Nano)
		line = line[15:]
		if !strings.HasPrefix(line, " ") {
			return line
		}
		line = line[1:]
	case len(line) >= 19 && line[4] == '-' && line[7] == '-':
		ts, rest, _ := strings.Cut(line, " ")
		if _, err := time.Parse(time.RFC3339Nano, ts); err != nil {
			return line
		}
		f["timestamp"], line = ts, rest
	default:
		return line
	}
	first, rest, _ := strings.Cut(line, " ")
	// Forwarders normally add a hostname. A local Unix logger can send
	// APP[PID]: directly after the timestamp instead.
	if first != "" && !strings.ContainsAny(first, "[:") {
		f["hostname"], line = first, rest
	}
	end := strings.IndexAny(line, " :")
	if end < 0 {
		end = len(line)
	}
	tag := line[:end]
	if name, pid, ok := strings.Cut(tag, "["); ok && strings.HasSuffix(pid, "]") {
		tag = name
		f["proc_id"] = strings.TrimSuffix(pid, "]")
	}
	if tag != "" {
		f["app_name"] = tag
	}
	return strings.TrimPrefix(strings.TrimPrefix(line[end:], ":"), " ")
}
