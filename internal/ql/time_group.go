package ql

import "github.com/louis-co/open-vlogs/internal/store"

// TimeGroupReducer is a column-only alternative to the stage's regular
// reducer. If a block requires row semantics, it transfers prior state to
// the regular reducer and Finish returns false. The caller can then run
// the ordinary stage Finish without restarting the scan.
type TimeGroupReducer struct {
	Consume func(*store.ColumnBlock, store.Selection) error
	Finish  func() ([]TimeGroup, bool, error)
}

// TimeGroup carries one label and up to two exact timestamp extrema in
// metric order. Size is the ordinary stats row's byte charge before math.
// The arithmetic stage writes Value with its normal formatting.
type TimeGroup struct {
	Label string
	Times [2]int64
	Size  int
	Value string
}

// FieldCost accounts for a field name and delimiter using Row's wire
// accounting, before the variable-width value is known.
func FieldCost(name string) int {
	return (Row{Fields: map[string]string{name: ""}}).Size() - (Row{}).Size()
}
