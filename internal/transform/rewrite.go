package transform

import (
	"errors"
	"regexp"
	"strconv"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

func replace(p *parser) ql.Stage {
	p.condition()
	pair := p.nested()
	from := pair.word()
	if !pair.accept(",") {
		p.fail(errors.New("expected a comma between pattern and replacement"))
	}
	to := pair.word()
	p.done(pair)
	target := p.at("at", "_msg")
	p.output(target)
	limit := 0
	if p.accept("limit") {
		v, err := strconv.ParseUint(strings.ReplaceAll(p.word(), "_", ""), 10, 63)
		if err != nil {
			p.fail(errors.New("expected a positive replacement limit or zero"))
		}
		limit = int(v)
	}
	if p.name == "replace" {
		return p.each(func(f fields, budget int) error {
			s := f[target]
			if s == "" || from == "" || from == to {
				return nil
			}
			count := strings.Count(s, from)
			if limit > 0 {
				count = min(count, limit)
			}
			if len(s)+count*(len(to)-len(from)) > budget {
				return errBudget
			}
			put(f, target, strings.Replace(s, from, to, count))
			return nil
		})
	}
	r, err := compileRegexp(from)
	if err != nil {
		p.fail(err)
		return ql.Stage{}
	}
	// RE2 returns two offsets for every capture and match. Cap these as
	// well as the final bytes, including zero-width matches.
	maxMatches := min(maxElements, (1<<20)/(r.NumSubexp()+1))
	n := maxMatches + 1
	if limit > 0 {
		n = min(n, limit)
	}
	refs := strings.Count(to, "$")
	return p.each(func(f fields, budget int) error {
		s := f[target]
		if s == "" {
			return nil
		}
		matches := r.FindAllStringSubmatchIndex(s, n)
		if len(matches) == 0 {
			return nil
		}
		// Even a replacement containing only missing capture references
		// costs a full scan for every match despite producing no output.
		if len(matches) > maxMatches || len(to) > maxExpansion/len(matches) {
			return errBudget
		}
		var b strings.Builder
		pos := 0
		var scratch []byte
		for _, m := range matches {
			if err := p.env.Context.Err(); err != nil {
				return err
			}
			if len(to)+refs*(m[1]-m[0]) > maxExpansion || b.Len()+m[0]-pos > budget {
				return errBudget
			}
			b.WriteString(s[pos:m[0]])
			if refs == 0 {
				if b.Len()+len(to) > budget {
					return errBudget
				}
				b.WriteString(to)
			} else {
				scratch = r.ExpandString(scratch[:0], to, s, m)
				if b.Len()+len(scratch) > budget {
					return errBudget
				}
				b.Write(scratch)
			}
			pos = m[1]
		}
		if b.Len()+len(s)-pos > budget {
			return errBudget
		}
		b.WriteString(s[pos:])
		put(f, target, b.String())
		return nil
	})
}

func collapse(p *parser) ql.Stage {
	p.condition()
	target := p.at("at", "_msg")
	p.output(target)
	pretty := p.accept("prettify")
	return p.each(func(f fields, budget int) error {
		v, err := collapseNumbers(f[target], budget)
		if err != nil {
			return err
		}
		if pretty {
			v = prettyNumbers(v)
		}
		put(f, target, v)
		return nil
	})
}

func asciiLetter(c byte) bool { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' }
func hexDigit(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

// Decimal runs and even-sized hexadecimal byte sequences are candidates.
// Treat common time, unit, version and 0x markers as word boundaries.
func collapseNumbers(s string, budget int) (string, error) {
	var b strings.Builder
	last := 0
	for i := 0; i < len(s); {
		if !hexDigit(s[i]) {
			i++
			continue
		}
		start := i
		decimal := true
		for i < len(s) && hexDigit(s[i]) {
			if s[i] > '9' {
				decimal = false
			}
			i++
		}
		if !decimal && (i-start < 4 || (i-start)%2 != 0) {
			continue
		}
		if start > 0 && asciiLetter(s[start-1]) && strings.IndexByte("hmsvxTX", s[start-1]) < 0 {
			continue
		}
		if i < len(s) && asciiLetter(s[i]) && strings.IndexByte("hmnsuTZ", s[i]) < 0 {
			continue
		}
		if b.Len()+start-last+3 > budget {
			return "", errBudget
		}
		b.WriteString(s[last:start])
		b.WriteString("<N>")
		last = i
	}
	if last == 0 {
		return s, nil
	}
	if b.Len()+len(s)-last > budget {
		return "", errBudget
	}
	b.WriteString(s[last:])
	return b.String(), nil
}

func prettyNumbers(s string) string {
	// Longer and more specific shapes must be consumed first, otherwise
	// an address looks like a fractional second or a UUID like a date.
	for _, pair := range [][2]string{
		{"<N>-<N>-<N>-<N>-<N>", "<UUID>"},
		{"<N>.<N>.<N>.<N>", "<IP4>"},
		{"<N>:<N>:<N>.<N>", "<TIME>"},
		{"<N>:<N>:<N>", "<TIME>"},
		{"<N>-<N>-<N>", "<DATE>"},
		{"<N>/<N>/<N>", "<DATE>"},
	} {
		s = strings.ReplaceAll(s, pair[0], pair[1])
	}
	if !strings.Contains(s, "<DATE>") {
		return s
	}
	return dateTimePattern.ReplaceAllLiteralString(s, "<DATETIME>")
}

var dateTimePattern = regexp.MustCompile("<DATE>[T ]<TIME>(?:Z|[+-]<N>:<N>)?")
