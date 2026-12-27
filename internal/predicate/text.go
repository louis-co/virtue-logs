package predicate

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func isWord(r rune) bool {
	if r < utf8.RuneSelf {
		return r == '_' || 'a' <= r && r <= 'z' || 'A' <= r && r <= 'Z' || '0' <= r && r <= '9'
	}
	return unicode.IsLetter(r) || unicode.IsDigit(r)
}

func allWord(s string) bool {
	for _, r := range s {
		if !isWord(r) {
			return false
		}
	}
	return s != ""
}

// A phrase can start or end at punctuation. Its outermost word characters
// still have to align with a word boundary. RE2's \b is ASCII-only.
type term struct {
	text        string
	left, right bool
}

func makeTerm(text string, prefix bool) term {
	first, _ := utf8.DecodeRuneInString(text)
	last, _ := utf8.DecodeLastRuneInString(text)
	return term{text, isWord(first), !prefix && isWord(last)}
}

func (t term) boundaries(s string, start, end int) bool {
	if t.left && start > 0 {
		r, _ := utf8.DecodeLastRuneInString(s[:start])
		if isWord(r) {
			return false
		}
	}
	if t.right && end < len(s) {
		r, _ := utf8.DecodeRuneInString(s[end:])
		if isWord(r) {
			return false
		}
	}
	return true
}

func (t term) find(s string, from int) int {
	for from <= len(s) {
		i := strings.Index(s[from:], t.text)
		if i < 0 {
			return -1
		}
		start := from + i
		end := start + len(t.text)
		if t.boundaries(s, start, end) {
			return end
		}
		_, w := utf8.DecodeRuneInString(s[start:])
		from = start + w
		// If the term starts with a word character, no later position
		// inside this same word can be the beginning of a valid match.
		if t.left {
			for from < len(s) {
				r, size := utf8.DecodeRuneInString(s[from:])
				if !isWord(r) {
					break
				}
				from += size
			}
		}
	}
	return -1
}

func exact(scope selector, text string, prefix bool) ql.Filter {
	if prefix {
		return scope.literal(func(v string) bool { return strings.HasPrefix(v, text) }, text)
	}
	return scope.hinted(func(v string) bool { return v == text }, text, false)
}

func (p *parser) exact(scope selector, text string, prefix bool) ql.Filter {
	if prefix {
		return exact(scope, text, true)
	}
	return p.equality(scope, []string{text}, false)
}

// Only math columns use floating-point equality. Compile their literals to
// the exact fixed-point spelling emitted by math, once per predicate. Keep
// the storage hints and integer fast paths confined to ordinary columns.
func (p *parser) equality(scope selector, args []string, membership bool) ql.Filter {
	floats := p.env.FloatColumns
	if len(floats) == 0 || !scope.prefix && !floats[scope.name] {
		if len(args) == 1 {
			return exact(scope, args[0], false)
		}
		return scope.test(inSet(args))
	}
	match := floatMatcher(args, membership)
	if !scope.prefix {
		return ql.Filter{Match: func(r ql.Row) bool { return match(r.Fields[scope.name]) }, Fields: []string{scope.name}}
	}
	plain := inSet(args)
	return ql.Filter{Match: func(r ql.Row) bool {
		for name, value := range r.Fields {
			if !strings.HasPrefix(name, scope.name) {
				continue
			}
			test := plain
			if floats[name] {
				test = match
			}
			if test(value) {
				return true
			}
		}
		return false
	}}
}

func floatMatcher(args []string, membership bool) func(string) bool {
	if len(args) == 1 {
		key, ok := floatKey(args[0])
		if !ok {
			return func(string) bool { return false }
		}
		// Equality treats either zero as equal. Membership uses the
		// encoded float, including the sign bit, even in a singleton list.
		if !membership && (key == "0" || key == "-0") {
			return func(v string) bool { return v == "0" || v == "-0" }
		}
		return func(v string) bool { return v == key }
	}
	keys := make(map[string]struct{}, len(args))
	for _, arg := range args {
		if key, ok := floatKey(arg); ok {
			keys[key] = struct{}{}
		}
	}
	return func(v string) bool { _, ok := keys[v]; return ok }
}

// The release accepts up to 27 bytes of fixed-point decimal here. Integer
// spellings must fit the exact 53-bit range of a float64.
func floatKey(s string) (string, bool) {
	if len(s) > 27 {
		return "", false
	}
	digits, negative := strings.CutPrefix(s, "-")
	whole, fraction, decimal := strings.Cut(digits, ".")
	if len(whole) > 1 && whole[0] == '0' {
		return "", false
	}
	i, _, ok := floatDigits(whole)
	if !ok || !decimal && i >= 1<<53 {
		return "", false
	}
	value := float64(i)
	if decimal {
		d, places, ok := floatDigits(fraction)
		if !ok {
			return "", false
		}
		// Match the single rounding step in transform.numeric.
		value = math.FMA(float64(d), math.Pow10(-places), value)
	}
	if negative {
		value = -value
	}
	return strconv.FormatFloat(value, 'f', -1, 64), true
}

func floatDigits(s string) (uint64, int, bool) {
	var n uint64
	places := 0
	for i := range len(s) {
		if s[i] == '_' {
			continue
		}
		d := uint64(s[i] - '0')
		if d > 9 || n > (math.MaxUint64-d)/10 {
			return 0, 0, false
		}
		n = n*10 + d
		places++
	}
	return n, places, s != ""
}

func phrase(scope selector, text string, prefix, insensitive bool) ql.Filter {
	if text == "" {
		return scope.test(func(v string) bool { return (v != "") == prefix })
	}
	if insensitive {
		text = strings.ToLower(text)
	}
	t := makeTerm(text, prefix)
	match := func(v string) bool {
		if insensitive {
			v = strings.ToLower(v)
		}
		return t.find(v, 0) >= 0
	}
	if insensitive {
		return scope.test(match)
	}
	if prefix {
		return scope.literal(match, text)
	}
	return scope.hinted(match, text, true)
}

func compileRegexp(expr string) (*regexp.Regexp, error) {
	if len(expr) > maxRegexpBytes {
		return nil, fmt.Errorf("regular expression exceeds %d bytes", maxRegexpBytes)
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("invalid regular expression: %w", err)
	}
	return re, nil
}

func matchRegexp(scope selector, expr string) (ql.Filter, error) {
	re, err := compileRegexp(expr)
	if err != nil {
		return ql.Filter{}, err
	}
	literal, _ := re.LiteralPrefix()
	// RE2 can match the replacement rune against invalid UTF-8 bytes.
	if strings.ContainsRune(literal, utf8.RuneError) {
		literal = ""
	}
	return scope.literal(re.MatchString, literal), nil
}

func sequence(scope selector, args []string) ql.Filter {
	var terms []term
	for _, s := range args {
		if s != "" {
			terms = append(terms, makeTerm(s, false))
		}
	}
	return scope.test(func(v string) bool {
		from := 0
		for _, t := range terms {
			from = t.find(v, from)
			if from < 0 {
				return false
			}
		}
		return true
	})
}

// Keep a hash set for words so a broad subquery costs a single pass over a
// field. Only literal phrases require their own search. Avoid allocating a
// per-row set when a small list can use strings.Index instead.
func containsTerms(scope selector, args []string, all bool) (ql.Filter, error) {
	words := make(map[string]struct{})
	var phrases []term
	for _, s := range args {
		if s == "" {
			if !all {
				return constant(true), nil
			}
			continue
		}
		if len(args) > 8 && allWord(s) {
			words[s] = struct{}{}
		} else {
			phrases = append(phrases, makeTerm(s, false))
		}
	}
	if len(phrases) > 1024 {
		return ql.Filter{}, fmt.Errorf("too many multi-token phrases, limit 1024")
	}
	return scope.test(func(v string) bool {
		for _, t := range phrases {
			if (t.find(v, 0) >= 0) != all {
				return !all
			}
		}
		if len(words) == 0 {
			return all
		}
		if all && len(words) > len(v) {
			return false
		}
		var seen map[string]struct{}
		if all {
			seen = make(map[string]struct{})
		}
		for i := 0; i < len(v); {
			r, n := utf8.DecodeRuneInString(v[i:])
			start := i
			i += n
			if !isWord(r) {
				continue
			}
			for i < len(v) {
				r, n = utf8.DecodeRuneInString(v[i:])
				if !isWord(r) {
					break
				}
				i += n
			}
			word := v[start:i]
			if _, ok := words[word]; ok {
				if !all {
					return true
				}
				seen[word] = struct{}{}
				if len(seen) == len(words) {
					return true
				}
			}
		}
		return false
	}), nil
}

// Lowering any subset of a phrase's capitals describes exponentially many
// spellings. A character class per capital keeps compiled size linear.
func commonCase(scope selector, args []string, equals bool) (ql.Filter, error) {
	if len(args) > 256 {
		return ql.Filter{}, fmt.Errorf("too many common case arguments, limit 256")
	}
	type matcher struct {
		t  term
		re *regexp.Regexp
	}
	var matchers []matcher
	for _, s := range args {
		var b strings.Builder
		if equals {
			b.WriteString("^(?:")
		}
		for _, r := range s {
			lower := unicode.ToLower(r)
			if lower != r {
				b.WriteRune('[')
				b.WriteRune(r)
				b.WriteRune(lower)
				b.WriteRune(']')
			} else {
				b.WriteString(regexp.QuoteMeta(string(r)))
			}
		}
		b.WriteByte('|')
		b.WriteString(regexp.QuoteMeta(strings.ToUpper(s)))
		if equals {
			b.WriteString(")$")
		}
		re, err := compileRegexp(b.String())
		if err != nil {
			return ql.Filter{}, err
		}
		matchers = append(matchers, matcher{makeTerm(s, false), re})
	}
	return scope.test(func(v string) bool {
		for _, m := range matchers {
			if equals {
				if m.re.MatchString(v) {
					return true
				}
				continue
			}
			for i := 0; i <= len(v); {
				loc := m.re.FindStringIndex(v[i:])
				if loc == nil {
					break
				}
				if m.t.boundaries(v, i+loc[0], i+loc[1]) {
					return true
				}
				_, w := utf8.DecodeRuneInString(v[i+loc[0]:])
				i += loc[0] + w
			}
		}
		return false
	}), nil
}

func inSet(args []string) func(string) bool {
	values := make(map[string]struct{}, len(args))
	for _, s := range args {
		values[s] = struct{}{}
	}
	return func(s string) bool { _, ok := values[s]; return ok }
}

func jsonArray(scope selector, args []string) ql.Filter {
	match := inSet(args)
	return scope.test(func(v string) bool {
		v = strings.TrimSpace(v)
		if len(v) < 2 || v[0] != '[' || v[len(v)-1] != ']' || !json.Valid([]byte(v)) {
			return false
		}
		// Retain the lexical form of numeric literals, including large IDs.
		d := json.NewDecoder(strings.NewReader(v))
		if _, err := d.Token(); err != nil {
			return false
		}
		for d.More() {
			var raw json.RawMessage
			if err := d.Decode(&raw); err != nil || len(raw) == 0 {
				return false
			}
			var text string
			switch raw[0] {
			case '"':
				if err := json.Unmarshal(raw, &text); err != nil {
					return false
				}
			case '[', '{':
				continue
			default:
				text = string(raw)
			}
			if match(text) {
				return true
			}
		}
		return false
	})
}
