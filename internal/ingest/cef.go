package ingest

import "strings"

var cefHeaders = [...]string{
	"cef.version", "cef.device_vendor", "cef.device_product", "cef.device_version",
	"cef.device_event_class_id", "cef.name", "cef.severity",
}

// parseCEF accepts the content following "CEF:". Build a private result until
// the complete header and extension have parsed. On failure the caller keeps
// the original message, rather than publishing a partially decoded event.
func parseCEF(s string) map[string]string {
	out := make(map[string]string, len(cefHeaders))
	for _, key := range cefHeaders {
		i := syslogUnescapedIndex(s, '|')
		if i < 0 {
			return nil
		}
		out[key] = cefUnescape(s[:i])
		s = s[i+1:]
	}
	if s == "" {
		return out
	}
	// An extension value can contain spaces. An unescaped '=' identifies
	// another key, which starts just after the previous space.
	eq := syslogUnescapedIndex(s, '=')
	if eq <= 0 {
		return nil
	}
	for {
		k := "cef.extension." + cefUnescape(s[:eq])
		s = s[eq+1:]
		next := syslogUnescapedIndex(s, '=')
		if next < 0 {
			out[k] = cefUnescape(s)
			return out
		}
		i := strings.LastIndexByte(s[:next], ' ')
		if i < 0 || i+1 == next {
			return nil
		}
		out[k] = cefUnescape(s[:i])
		s = s[i+1:]
		eq = next - i - 1
	}
}

func syslogUnescapedIndex(s string, separator byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' {
			i++
		} else if s[i] == separator {
			return i
		}
	}
	return -1
}

func cefUnescape(s string) string {
	if !strings.Contains(s, "\\") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\\' && i+1 < len(s) {
			i++
			c = s[i]
			switch c {
			case 'n':
				c = '\n'
			case 'r':
				c = '\r'
			}
		}
		b.WriteByte(c)
	}
	return b.String()
}
