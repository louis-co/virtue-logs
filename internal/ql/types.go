// Package ql is the common contract between the LogsQL compiler and stages.
package ql

import (
	"context"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

type Row = logdata.Row

// CountGroup is an intermediate reduction, never a public log row. Labels
// already contain the compiler's exact grouping and bucketing decisions.
// Values are integers even for rates, which divide only once at the root.
type CountGroup struct {
	Time   int64
	Labels []string
	Values []uint64
}

const (
	MaxCountFields  = 16
	CountFlushBytes = 1 << 20
)

// CountReducer is available only for completely additive stages. A worker
// calls DrainCounts between bounded input batches and once at EOF. The
// coordinator mixes these states with ordinary input and calls Finish.
type CountReducer interface {
	MergeCounts([]CountGroup) error
	DrainCounts(force bool, emit func([]CountGroup) error) error
}

// NumericReducer consumes one source batch at a time. Stream identities
// are private to this call, independent of the projected label fields.
// Only authorized, redacted rows may supply additional evidence of column
// variation. These rows never contribute samples or create result groups.
type NumericReducer interface {
	ApplySource(rows []Row, streamAt func(int) string) error
	CheckSourceRows(rows []Row, streamIDs []string) error
	CheckSourceColumns(*store.ColumnBlock, store.Selection) error
}

// ColumnTest matches the same single value as a row selector. Empty
// values include absent fields, as in the ordinary sparse data model.
type ColumnTest = store.ColumnTest

// Filter.Match is authoritative. Hints and time bounds are optional necessary
// conditions that the reader can safely use to skip blocks.
type Filter struct {
	// When non-nil, these conjunctive tests after exact Start/End selection
	// are equivalent to Match on the original, unmodified storage rows.
	ScanTests []ColumnTest
	Match     func(Row) bool
	// Possible is a necessary condition for a rolling tail filter to
	// match on any tick. A nil function means Match is time-independent.
	Possible   func(Row) bool
	Hints      []store.Hint
	Start, End int64
	// A genuine Unix epoch boundary has value zero too. These flags let
	// syntax-only queries distinguish that from an absent time predicate.
	HasStart, HasEnd bool
	Fields           []string
}

// MayMatch prunes static mismatches before a delayed tail buffers a row.
// Only Match, evaluated at delivery, is authoritative.
func (f Filter) MayMatch(r Row) bool {
	if f.Possible != nil {
		return f.Possible(r)
	}
	return f.Match(r)
}

// IntersectTime combines required bounds of conjunctive filters. Zero is
// still the storage reader's sentinel, so Match remains authoritative.
func (f *Filter) IntersectTime(other Filter) {
	if (other.HasStart || other.Start != 0) && (!f.HasStart && f.Start == 0 || other.Start > f.Start) {
		f.Start, f.HasStart = other.Start, true
	}
	if (other.HasEnd || other.End != 0) && (!f.HasEnd && f.End == 0 || other.End < f.End) {
		f.End, f.HasEnd = other.End, true
	}
}

type Result struct {
	Rows    []Row
	Columns []string
}

// Env connects a stage to its caller's time, request budget and tenant. All
// recursive lookups must use Query so they inherit the caller's policy.
type Env struct {
	// FloatColumns identifies math results at this point in the pipeline.
	// Once published, this map is immutable, including across later writes.
	FloatColumns map[string]bool
	Columns      []string
	Context      context.Context
	Now          time.Time
	// Elapsed is set only for a live tail. One batch shares a clock so
	// relative time filters move together without recompiling a query.
	Elapsed *time.Duration
	// During tail compilation, clock-dependent filters and transforms
	// request evaluation at delivery instead of arrival.
	NeedsDeliveryClock *bool
	PreserveBucket     bool
	Tenant             logdata.Tenant
	Start, End         int64
	Step, Offset       time.Duration
	MaxBytes           int64
	Memory             *Reservation
	Query              func(string) (Result, error)
	Compile            func(string) (Filter, error)
}

// Stage owns every input batch. Apply can emit rows immediately or accumulate
// state. The engine flushes each Finish in turn through every subsequent stage.
type Stage struct {
	Counts  CountReducer
	Numeric NumericReducer
	// ConsumeColumns is an optional equivalent of Apply on an unmodified
	// source block. A consuming reduction emits its results only in Finish.
	ConsumeColumns func(*store.ColumnBlock, store.Selection) error
	// ConsumeCount can replace ConsumeColumns only for scalar reductions
	// that depend exclusively on the number of matched rows.
	ConsumeCount func(int) error
	// TimeValue supplies the sole result in Metrics as a deterministic
	// function of source Unix nanoseconds. A nil result requires Apply for
	// this block, including all of its row validation and limits.
	TimeValue func(*store.ColumnBlock) func(int64) float64
	// TimeGroups and TimeMath are optional counterparts for adjacent
	// grouped timestamp reduction and arithmetic stages.
	TimeGroups *TimeGroupReducer
	TimeMath   func(names []string) func([]TimeGroup) error
	// Project changes column roles with the same projection or rename
	// operations that Apply performs on data. It does not execute the query.
	Project func(map[string]string) error
	// BindPack resolves source slots from the completed plan before Apply.
	// It must never change scan dependencies or the input rows.
	BindPack   func(before, after []Stage, hidden []string)
	Histograms []string
	Name       string
	Apply      func([]Row) ([]Row, error)
	Finish     func() ([]Row, error)
	// Drain streams a synthetic or buffered result without constructing
	// one unbounded output batch.
	Drain        func(func([]Row) error) error
	Columns      []string
	FloatColumns map[string]bool // Output types for subsequent filter compilation.
	// FieldOrder overrides the packing and CSV order after an explicit
	// sort. JSON rows and series keep the declared projection.
	FieldOrder              []string
	Groups, Metrics         []string
	WindowKeys              []string // Input partition keys, distinct from output series labels.
	Needs                   []string
	ChangesOrder, DropsTime bool
	WritesTime              bool // May assign _time, even under a conditional transform.
}
