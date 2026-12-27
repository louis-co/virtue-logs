package search

import (
	"errors"
	"fmt"
	"math"

	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

// The fast path requires exact, compiled column tests. Metadata hints alone
// are insufficient. Policy, redaction, offset, debugging and explicit
// parallel reads always go through the authoritative row pipeline.
func (p *Plan) columnSource() *store.DB {
	if p.predicate.ScanTests == nil || len(p.filters)+len(p.policies)+len(p.Request.Hidden) != 0 || p.offset != 0 ||
		p.Scan.Parallelism > 1 || p.Scan.Details || p.Request.liveClock != nil {
		return nil
	}
	db, _ := p.source.(*store.DB)
	return db
}

func (p *Plan) visitColumns(db *store.DB, pageSize int, visit func(*store.ColumnBlock, store.Selection) error) error {
	return p.scanColumns(db, pageSize, nil, visit)
}

func (p *Plan) scanColumns(db *store.DB, pageSize int, count func(int) error, visit func(*store.ColumnBlock, store.Selection) error) error {
	ctx := p.env.Context
	if count != nil {
		n, err := db.CountBlocks(ctx, p.Request.Tenant, p.Scan, p.predicate.ScanTests)
		if err != nil {
			return err
		}
		p.Found += n
		for n > 0 {
			k := min(n, int64(math.MaxInt))
			if err = count(int(k)); err != nil {
				return fmt.Errorf("%s: %w", p.stages[0].Name, err)
			}
			n -= k
		}
		return nil
	}
	var threshold int64
	haveThreshold := false
	err := db.ScanBlocks(ctx, p.Request.Tenant, p.Scan, func(b *store.ColumnBlock) error {
		lo, hi := b.Bounds()
		if haveThreshold && (p.Scan.Reverse && hi < threshold || !p.Scan.Reverse && lo > threshold) {
			// A previously processed block already supplied a complete page
			// strictly ahead of every event in this one, including any ties.
			return nil
		}
		s, err := b.SelectTime(p.Scan.Start, p.Scan.End)
		if err != nil {
			return err
		}
		if len(p.predicate.ScanTests) > 0 {
			s, err = b.Match(s, p.predicate.ScanTests)
			if err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.Len() == 0 {
			return nil
		}
		p.Found += int64(s.Len())
		if pageSize > 0 && b.Ordered() && s.Len() >= pageSize {
			times, err := b.Times()
			if err != nil {
				return err
			}
			if p.Scan.Reverse {
				s = s.Slice(s.Len()-pageSize, s.Len())
				if ns := times[s.At(0)]; !haveThreshold || ns > threshold {
					threshold = ns
				}
			} else {
				s = s.Slice(0, pageSize)
				if ns := times[s.At(pageSize-1)]; !haveThreshold || ns < threshold {
					threshold = ns
				}
			}
			haveThreshold = true
		}
		if err := visit(b, s); err != nil {
			return err
		}
		if p.stop {
			return stopReading
		}
		return nil
	})
	if errors.Is(err, stopReading) {
		return nil
	}
	return err
}

// The first reduction may consume source columns directly. Other stages keep
// their ordinary map semantics and only see the exact matches.
func (p *Plan) runColumns(emit func([]ql.Row) error) (bool, error) {
	db := p.columnSource()
	if db == nil {
		return false, nil
	}
	if p.leadingOrder != nil {
		if ok, err := p.runOrderedColumns(db, emit); ok {
			return true, err
		}
	}
	if p.groupOrder != nil {
		if handled, err := p.runTimeRanking(db, emit); handled {
			return true, err
		}
	}
	var reduce func(*store.ColumnBlock, store.Selection) error
	var count func(int) error
	if len(p.stages) > 0 {
		reduce = p.stages[0].ConsumeColumns
		count = p.stages[0].ConsumeCount
	}
	page := 0
	if p.implicitPage && len(p.stages) == 1 && p.stages[0].Name == "sort" {
		page = p.Request.Limit + p.Request.Offset
	}
	if reduce == nil && page == 0 && len(p.predicate.ScanTests) == 0 {
		return false, nil
	}
	numeric := p.numericInput()
	err := p.scanColumns(db, page, count, func(b *store.ColumnBlock, s store.Selection) error {
		if reduce != nil {
			if err := reduce(b, s); err != nil {
				return fmt.Errorf("%s: %w", p.stages[0].Name, err)
			}
			return nil
		}
		rows, err := b.Rows(s, p.Scan.Columns, p.Scan.Reverse)
		if err != nil {
			return err
		}
		if numeric.reducer != nil {
			streams, err := b.Column("_stream")
			if err != nil {
				return err
			}
			if err := numeric.apply(rows, func(i int) string {
				if p.Scan.Reverse {
					i = s.Len() - 1 - i
				}
				return streams.At(s.At(i))
			}); err != nil {
				return err
			}
			if numeric.evidence {
				return numeric.reducer.CheckSourceColumns(b, s)
			}
			return nil
		}
		return p.push(0, rows, emit)
	})
	if err != nil {
		return true, err
	}
	return true, p.finish(emit)
}
