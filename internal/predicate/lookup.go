package predicate

import (
	"errors"

	"github.com/louis-co/open-vlogs/internal/ql"
)

// Lookup is a resolved membership expression. Values never pass back
// through the query parser, even if they contain wildcards or quotes.
type Lookup struct {
	Query  string
	Values []string
}

type lookupSet struct {
	replay bool
	items  []Lookup
}

var errLookup = errors.New("membership snapshot does not match filter")

// CompileWithLookups records the distinct values actually used by each
// membership filter. A non-nil snapshot replays those values in expression
// order and never runs another lookup against already modified storage.
func CompileWithLookups(text string, env ql.Env, frozen []Lookup) (ql.Filter, []Lookup, error) {
	set := lookupSet{replay: frozen != nil, items: frozen}
	f, err := compileFilter(text, env, &set)
	if err != nil {
		return ql.Filter{}, nil, err
	}
	if set.replay {
		if len(set.items) != 0 {
			return ql.Filter{}, nil, errLookup
		}
		return f, frozen, nil
	}
	return f, set.items, nil
}

func (p *parser) restoreLookup(body string) ([]string, error) {
	items := p.lookups.items
	if len(items) == 0 || items[0].Query != body || len(items[0].Values) > maxListItems {
		return nil, errLookup
	}
	p.lookups.items = items[1:]
	for _, v := range items[0].Values {
		if err := p.account(v); err != nil {
			return nil, err
		}
	}
	return items[0].Values, nil
}
