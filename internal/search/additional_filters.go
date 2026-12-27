package search

import (
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/aggregate"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/transform"
)

// additionalSelector folds only top-level filter pipes into one predicate.
// Grouping keeps OR local to its stage and gives the whole constraint one
// predicate budget. Quoted pipes and membership subqueries stay intact.
func additionalSelector(s string) (string, error) {
	if !strings.Contains(s, "|") {
		return s, nil
	}
	if len(s) > 1<<20 || !utf8.ValidString(s) {
		return "", errors.New("expected a UTF-8 filter of at most 1 MiB")
	}
	parts, err := ql.Split(ql.Clean(s), '|')
	if err != nil || len(parts) == 1 {
		return s, err
	}
	if len(parts) > 256 {
		return "", errors.New("too many pipe stages")
	}
	for i, part := range parts {
		if part == "" {
			return "", errors.New("empty filter")
		}
		if i > 0 {
			var ok bool
			part, ok = additionalFilterPipe(part)
			if !ok || part == "" {
				return "", errors.New("expected a filter after |")
			}
		}
		// An empty selector in an HTTP extra matches all streams, as
		// it does for the standalone empty JSON object.
		if part[0] == '{' && part[len(part)-1] == '}' && strings.TrimSpace(part[1:len(part)-1]) == "" {
			part = "*"
		}
		parts[i] = part
	}
	return "(" + strings.Join(parts, ") and (") + ")", nil
}

func additionalFilterPipe(s string) (string, bool) {
	name, args := pipeHead(s)
	switch name {
	case "filter", "where":
		// Unlike ordinary pipe arguments, these require whitespace.
		return args, len(s) > len(name) && s[len(name)] != '('
	case "not":
		return s, true
	}
	if strings.ContainsRune("\"'`-!*{=~<>", rune(s[0])) {
		return s, true
	}
	// A bare word must introduce a field, and pipe names take precedence
	// over unquoted field names even when immediately followed by ':'.
	field, _, colon := strings.Cut(name, ":")
	if !colon && !strings.HasPrefix(args, ":") {
		return "", false
	}
	switch field {
	case "filter", "where", "limit", "head", "offset", "skip", "sample",
		"sort", "order", "first", "last", "top", "uniq", "field_names", "field_values", "facets",
		"join", "union", "generate_sequence", "stream_context", "query_stats", "block_stats", "blocks_count", "by":
		return "", false
	}
	return s, !transform.Recognizes(field) && !aggregate.Recognizes(field+"()")
}
