package search

import (
	"fmt"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/transform"
)

// A stream boundary is input metadata, not a column that a projection can
// remove or overwrite. Carry it only through one-to-one transforms up to
// the first reduction. Blocking and expanding stages own their own rows.
type numericInput struct {
	before   []ql.Stage
	reducer  ql.NumericReducer
	evidence bool
}

func (p *Plan) numericInput() numericInput {
	evidence := true
	for i, stage := range p.stages {
		if stage.Numeric != nil {
			// A projection that removes a key also removes its variation.
			if evidence && i > 0 && len(stage.Groups) > 0 {
				keys := make(map[string]string, len(stage.Groups))
				for _, k := range stage.Groups {
					keys[k] = k
				}
				for _, prev := range p.stages[:i] {
					if prev.Project(keys) != nil || len(keys) != len(stage.Groups) {
						evidence = false
						break
					}
				}
			}
			return numericInput{p.stages[:i], stage.Numeric, evidence}
		}
		switch stage.Name {
		case "fields", "keep", "delete", "del", "rm", "drop":
		case "unroll", "drop_empty_fields":
			return numericInput{}
		default:
			if !transform.Recognizes(stage.Name) {
				return numericInput{}
			}
			// Only unchanged source columns can justify treating a filtered
			// constant as varying. Never run user expressions on rejected rows.
			evidence = false
		}
	}
	return numericInput{}
}

func (n numericInput) apply(rows []ql.Row, streamAt func(int) string) error {
	for _, stage := range n.before {
		next, err := stage.Apply(rows)
		if err != nil {
			return fmt.Errorf("%s: %w", stage.Name, err)
		}
		if len(next) != len(rows) {
			return fmt.Errorf("%s changed the number of source rows", stage.Name)
		}
		rows = next
	}
	if err := n.reducer.ApplySource(rows, streamAt); err != nil {
		return fmt.Errorf("stats: %w", err)
	}
	return nil
}

// Partition in place, preserving the order of matches. Only rows that pass
// access policy can enter either partition. Unlike policy, a user's extra
// filters are selectors on the already redacted source.
func (p *Plan) acceptNumeric(n numericInput, rows []ql.Row) error {
	// Size scratch space only after access checks, so excluded rows cannot
	// affect either the numeric result or the reservation.
	if len(p.policies) != 0 {
		authorized := rows[:0]
		for i, row := range rows {
			if i%512 == 0 && p.env.Context.Err() != nil {
				return p.env.Context.Err()
			}
			if allMatch(p.policies, row) {
				authorized = append(authorized, row)
			}
		}
		rows = authorized
	}
	var used int64
	var ids []string
	var streamAt func(int) string
	if len(n.before) > 0 || len(p.Request.Hidden) > 0 {
		if err := p.reserve(&used, int64(len(rows))*16); err != nil {
			return err
		}
		defer func() { _ = p.reserve(&used, -used) }()
		ids = make([]string, len(rows))
		streamAt = func(i int) string { return ids[i] }
	}
	matched, allowed := 0, 0
	for i, row := range rows {
		if i%512 == 0 && p.env.Context.Err() != nil {
			return p.env.Context.Err()
		}
		if ids != nil {
			id := row.Fields["_stream_id"]
			if id == "" {
				if err := p.reserve(&used, logdata.StreamIDLen); err != nil {
					return err
				}
				id = logdata.StreamID(p.Request.Tenant, row.Fields["_stream"])
			}
			ids[allowed] = id
		}
		eligible, match := p.selectVisible(&row)
		if !eligible {
			continue
		}
		rows[allowed] = row
		if match {
			rows[matched], rows[allowed] = rows[allowed], rows[matched]
			if ids != nil {
				ids[matched], ids[allowed] = ids[allowed], ids[matched]
			}
			matched++
		}
		allowed++
	}
	if matched == 0 {
		return nil
	}
	p.Found += int64(matched)
	if err := n.apply(rows[:matched:matched], streamAt); err != nil {
		return err
	}
	if !n.evidence || matched == allowed {
		return nil
	}
	if ids != nil {
		ids = ids[matched:allowed]
	}
	return n.reducer.CheckSourceRows(rows[matched:allowed], ids)
}
