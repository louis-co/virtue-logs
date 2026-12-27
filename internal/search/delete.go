package search

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/ql"
)

// CompileDelete binds a single filter to its original submission time. With
// no source it validates syntax, including subqueries, without reading data.
func CompileDelete(ctx context.Context, src Source, tenant logdata.Tenant, filter string, at time.Time) (func(logdata.Row) bool, error) {
	match, _, err := ResolveDelete(ctx, src, tenant, filter, at, nil)
	return match, err
}

// ResolveDelete exposes only the final membership values to the caller.
// A durable worker must save those values before the first rewrite and
// supply them on every subsequent attempt.
func ResolveDelete(ctx context.Context, src Source, tenant logdata.Tenant, filter string, at time.Time, frozen []predicate.Lookup) (func(logdata.Row) bool, []predicate.Lookup, error) {
	parts, err := ql.Split(ql.Clean(filter), '|')
	if err != nil || len(parts) != 1 || parts[0] == "" {
		return nil, nil, errors.New("expected a single nonempty LogsQL filter without pipes")
	}
	if name, rest := pipeHead(parts[0]); name == "options" && strings.HasPrefix(rest, "(") {
		return nil, nil, errors.New("query options cannot be used as a deletion filter")
	}
	cutoff := at.UnixNano()
	if cutoff <= 0 || !time.Unix(0, cutoff).Equal(at) {
		return nil, nil, errors.New("invalid deletion cutoff")
	}
	// Use the regular plan machinery for nested queries, with one shared
	// recursion count and side-input budget for the entire filter.
	req := Request{Tenant: tenant, Now: at.UTC(), MaxBytes: 64 << 20, rangeOnly: src == nil}
	p := &Plan{source: src, Request: req, subqueries: new(int), started: time.Now()}
	p.env = ql.Env{Context: ctx, Now: req.Now, Tenant: tenant, MaxBytes: req.MaxBytes, Query: p.subquery}
	f, values, err := predicate.CompileWithLookups(parts[0], p.env, frozen)
	if err != nil || src == nil {
		return nil, values, err
	}
	return func(row logdata.Row) bool {
		// Check the original event timestamp independently of the filter.
		// This is inclusive, even at the largest representable timestamp.
		return row.Time <= cutoff && f.Match(row)
	}, values, nil
}
