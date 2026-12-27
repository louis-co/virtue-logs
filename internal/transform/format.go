package transform

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
)

func format(p *parser) ql.Stage {
	p.condition()
	pat, err := parsePattern(p.word(), false)
	if err != nil {
		p.fail(err)
	}
	dst := p.at("as", "_msg")
	p.output(dst)
	mode := p.policy()
	stage := p.each(func(f fields, budget int) error {
		if mode == keepOriginal && f[dst] != "" {
			return nil
		}
		if len(pat.before) > budget {
			return errBudget
		}
		var b strings.Builder
		b.WriteString(pat.before)
		work := maxExpansion
		for _, slot := range pat.slots {
			value := f[slot.key]
			work -= len(value)
			available := budget - b.Len() - len(slot.after)
			if work < 0 || available < 0 {
				return errBudget
			}
			// Catch common expansions before allocating their encoded text.
			switch slot.rule {
			case "hexencode":
				if len(value) > available/2 {
					return errBudget
				}
			case "base64encode":
				if base64.StdEncoding.EncodedLen(len(value)) > available {
					return errBudget
				}
			case "urlencode":
				if len(value)+2*strings.Count(value, "~") > available {
					return errBudget
				}
			case "q":
				if len(value) > available {
					return errBudget
				}
			}
			v := formatValue(slot.rule, value)
			if len(v) > available {
				return errBudget
			}
			b.WriteString(v)
			b.WriteString(slot.after)
		}
		mode.set(f, dst, b.String())
		return nil
	})
	stage.Groups = []string{dst}
	return stage
}

func formatValue(rule, s string) string {
	switch rule {
	case "q":
		return quoteJSON(s)
	case "uc":
		return strings.ToUpper(s)
	case "lc":
		return strings.ToLower(s)
	case "urlencode":
		return strings.ReplaceAll(url.QueryEscape(s), "~", "%7E")
	case "urldecode":
		return decodeHex(s, true)
	case "hexencode":
		return strings.ToUpper(hex.EncodeToString([]byte(s)))
	case "hexdecode":
		return decodeHex(s, false)
	case "base64encode":
		return base64.StdEncoding.EncodeToString([]byte(s))
	case "base64decode":
		if b, err := base64.StdEncoding.DecodeString(s); err == nil {
			return string(b)
		}
	case "hexnumencode":
		if v, err := strconv.ParseUint(s, 10, 64); err == nil {
			return fmt.Sprintf("%016X", v)
		}
	case "hexnumdecode":
		if v, err := strconv.ParseUint(s, 16, 64); err == nil {
			return strconv.FormatUint(v, 10)
		}
	case "ipv4":
		if ip, err := strconv.ParseUint(s, 10, 32); err == nil {
			return fmt.Sprintf("%d.%d.%d.%d", ip>>24, ip>>16&255, ip>>8&255, ip&255)
		}
	case "time":
		if ns, ok := unixNanos(s); ok {
			return logdata.FormatTime(ns)
		}
	case "duration":
		if ns, err := strconv.ParseInt(s, 10, 64); err == nil {
			return humanDuration(ns)
		}
	case "duration_seconds":
		if d, err := ql.Duration(s); err == nil {
			return strconv.FormatFloat(d.Seconds(), 'f', -1, 64)
		}
	}
	// Failed numeric or encoded conversions keep the original text.
	return s
}

func decodeHex(s string, percent bool) string {
	var b strings.Builder
	b.Grow(len(s))
	for len(s) > 0 {
		prefix := 0
		if percent {
			prefix = 1
		}
		if len(s) >= prefix+2 && (!percent || s[0] == '%') {
			var buf [1]byte
			if _, err := hex.Decode(buf[:], []byte(s[prefix:prefix+2])); err == nil {
				b.WriteByte(buf[0])
				s = s[prefix+2:]
				continue
			}
		}
		if percent && s[0] == '+' {
			b.WriteByte(' ')
		} else {
			b.WriteByte(s[0])
		}
		s = s[1:]
	}
	return b.String()
}

// Select the most precise interpretation that fits a signed Unix nanosecond
// timestamp, retaining all nine digits of a decimal second.
func unixNanos(s string) (int64, bool) {
	sign := int64(1)
	if strings.HasPrefix(s, "-") {
		sign = -1
		s = s[1:]
	} else {
		s = strings.TrimPrefix(s, "+")
	}
	whole, fraction, dot := strings.Cut(s, ".")
	n, err := strconv.ParseUint(whole, 10, 64)
	if err != nil || dot && fraction == "" {
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || f < 0 || f >= math.MaxInt64 || math.IsNaN(f) {
			return 0, false
		}
		for scale := 1e9; scale >= 1; scale /= 1000 {
			if f*scale < math.MaxInt64 {
				return sign * int64(f*scale), true
			}
		}
		return 0, false
	}
	bound := uint64(math.MaxInt64)
	if sign < 0 {
		bound++
	}
	if n > bound {
		return 0, false
	}
	scale := uint64(1e9)
	for n > bound/scale {
		scale /= 1000
	}
	value := n * scale
	for i := 0; i < len(fraction); i++ {
		ch := fraction[i]
		if ch < '0' || ch > '9' {
			if ch == 'e' || ch == 'E' {
				f, err := strconv.ParseFloat(s, 64)
				if err == nil && f >= 0 && f < math.MaxInt64 {
					return unixNanos(strconv.FormatFloat(float64(sign)*f, 'f', -1, 64))
				}
			}
			return 0, false
		}
		scale /= 10
		value += uint64(ch-'0') * scale
	}
	return sign * int64(value), value <= bound
}

func humanDuration(ns int64) string {
	if ns == 0 {
		return "0"
	}
	var b strings.Builder
	n := uint64(ns)
	if ns < 0 {
		b.WriteByte('-')
		n = -n
	}
	for _, unit := range []struct {
		size uint64
		name string
	}{
		{7 * 24 * 3600e9, "w"}, {24 * 3600e9, "d"}, {3600e9, "h"}, {60e9, "m"}, {1e9, "s"}, {1e6, "ms"}, {1e3, "µs"}, {1, "ns"},
	} {
		if n < unit.size {
			continue
		}
		b.WriteString(strconv.FormatUint(n/unit.size, 10))
		n %= unit.size
		if unit.name == "s" && n > 0 {
			b.WriteByte('.')
			b.WriteString(strings.TrimRight(fmt.Sprintf("%09d", n), "0"))
			n = 0
		}
		b.WriteString(unit.name)
		if n == 0 {
			break
		}
	}
	return b.String()
}

var ansiSequence = regexp.MustCompile("\x1b(?:\\[[0-?]*[ -/]*[@-~]|\\][^\\x07\\x1b]*(?:\\x07|\\x1b\\\\)|[@-_])")

func decolorize(p *parser) ql.Stage {
	name := "_msg"
	if len(p.tokens) > 0 {
		name = p.field()
	}
	p.replaceFloat(name)
	return p.each(func(f fields, _ int) error {
		if v := f[name]; strings.Contains(v, "\x1b") {
			put(f, name, ansiSequence.ReplaceAllLiteralString(v, ""))
		}
		return nil
	})
}

// The wire format escapes apostrophes and less-than signs even inside JSON
// strings. Avoid double-escaping literal backslash-u sequences.
func quoteJSON(s string) string {
	return quoteJSONBounded(s, math.MaxInt)
}

// An empty return cannot be confused with a quoted empty string. Check
// the lower bound including the unescaped remainder as escapes expand.
func quoteJSONBounded(s string, budget int) string {
	const digits = "0123456789abcdef"
	if len(s)+2 > budget {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	start := 0
	for i := 0; i < len(s); {
		if b.Len()+len(s)-start+1 > budget {
			return ""
		}
		c := s[i]
		if c >= utf8.RuneSelf {
			_, width := utf8.DecodeRuneInString(s[i:])
			if width == 1 {
				b.WriteString(s[start:i])
				b.WriteRune(utf8.RuneError)
				start = i + 1
			}
			i += width
			continue
		}
		i++
		if c > 31 && c != '"' && c != '\\' && c != '<' && c != '\'' {
			continue
		}
		b.WriteString(s[start : i-1])
		start = i
		switch c {
		case '"', '\\':
			b.WriteByte('\\')
			b.WriteByte(c)
		case '\n':
			b.WriteString("\\n")
		case '\r':
			b.WriteString("\\r")
		case '\t':
			b.WriteString("\\t")
		case '\f':
			b.WriteString("\\f")
		case '\b':
			b.WriteString("\\b")
		default:
			b.WriteString("\\u00")
			b.WriteByte(digits[c>>4])
			b.WriteByte(digits[c&15])
		}
	}
	if b.Len()+len(s)-start+1 > budget {
		return ""
	}
	b.WriteString(s[start:])
	b.WriteByte('"')
	return b.String()
}
