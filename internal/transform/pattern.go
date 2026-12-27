package transform

import (
	"errors"
	"fmt"
	"html"
	"regexp"
	"strings"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// A pattern stores the leading literal once, then each placeholder together
// with the literal that terminates it. Formatting and extraction share the
// same placeholder syntax, but only extraction needs a delimiter.
type placeholder struct{ rule, key, after string }
type pattern struct {
	before string
	slots  []placeholder
}

func parsePattern(s string, extracting bool) (pattern, error) {
	var result pattern
	before, tail, more := strings.Cut(s, "<")
	result.before = html.UnescapeString(before)
	named := false
	for more {
		field, rest, closed := strings.Cut(tail, ">")
		if !closed {
			return pattern{}, errors.New("missing '>' in pattern")
		}
		rule, key, ok := strings.Cut(field, ":")
		if !ok {
			rule, key = "", field
		}
		rule, key = strings.TrimSpace(rule), strings.TrimSpace(key)
		if !ok && (key == "_" || key == "*") {
			key = ""
		}
		if strings.HasSuffix(key, "*") {
			return pattern{}, fmt.Errorf("wildcard field %q in pattern", key)
		}
		if key == "" && !extracting {
			rule = ""
		}
		if len(key) > 4096 || len(result.slots) >= maxFields {
			return pattern{}, errors.New("pattern too large")
		}
		named = named || key != ""
		var after string
		after, tail, more = strings.Cut(rest, "<")
		if extracting && more && after == "" {
			return pattern{}, errors.New("expected a delimiter between captures")
		}
		result.slots = append(result.slots, placeholder{rule, key, html.UnescapeString(after)})
	}
	if extracting && !named {
		return pattern{}, errors.New("extract pattern must contain a named field")
	}
	return result, nil
}

func extract(p *parser) ql.Stage {
	p.condition()
	pat, err := parsePattern(p.word(), true)
	if err != nil {
		p.fail(err)
	}
	// Repeated destinations use the last capture. Consume earlier slots
	// normally but never let them become the "original" value for a policy.
	seen := make(map[string]bool)
	for i := len(pat.slots) - 1; i >= 0; i-- {
		key := pat.slots[i].key
		if seen[key] {
			pat.slots[i].key = ""
		}
		seen[key] = true
	}
	for _, slot := range pat.slots {
		p.output(slot.key)
	}
	src := p.at("from", "_msg")
	mode := p.policy()
	return p.each(func(f fields, _ int) error {
		_, rest, matched := strings.Cut(f[src], pat.before)
		for _, slot := range pat.slots {
			var v string
			if matched {
				var quoted, tail string
				var ok bool
				if slot.rule != "plain" {
					quoted, tail, ok = quotedPrefix(rest)
				}
				if ok {
					// A complete quoted string is a capture even when
					// the literal following it is missing.
					v = quoted
					rest, matched = strings.CutPrefix(tail, slot.after)
				} else if slot.after == "" {
					v = rest
				} else {
					v, rest, matched = strings.Cut(rest, slot.after)
					if !matched {
						v = ""
					}
				}
			}
			if slot.key != "" {
				mode.set(f, slot.key, v)
			}
		}
		return nil
	})
}

func compileRegexp(pattern string) (*regexp.Regexp, error) {
	if len(pattern) > 16384 {
		return nil, errors.New("regular expression too large")
	}
	r, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	if r.NumSubexp() > 256 {
		return nil, errors.New("too many capture groups")
	}
	return r, nil
}

func extractRegexp(p *parser) ql.Stage {
	p.condition()
	r, err := compileRegexp(p.word())
	if err != nil {
		p.fail(err)
		return ql.Stage{}
	}
	var indices []int
	last := make(map[string]int)
	names := r.SubexpNames()
	for i, name := range names {
		if name != "" {
			if len(name) > 4096 {
				p.fail(fmt.Errorf("capture %d name too long", i))
			}
			last[name] = i
		}
	}
	for i, name := range names {
		if name != "" && last[name] == i {
			p.output(name)
			indices = append(indices, i)
		}
	}
	if len(indices) == 0 {
		p.fail(errors.New("regular expression needs a named capture group"))
	}
	src := p.at("from", "_msg")
	mode := p.policy()
	return p.each(func(f fields, _ int) error {
		match := r.FindStringSubmatch(f[src])
		for _, i := range indices {
			value := ""
			if match != nil {
				value = match[i]
			}
			mode.set(f, names[i], value)
		}
		return nil
	})
}
