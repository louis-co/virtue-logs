package store

// CanonicalTimeRows reports whether Rows would synthesize _time from Times
// and guarantees at most maxFields fields per materialized row. Raw pending
// maps can supply their own _time spelling, or omit it entirely. The column
// bounds deliberately overestimate the width of sparse rows.
func (b *ColumnBlock) CanonicalTimeRows(maxFields int) bool {
	if b.hot != nil {
		return false
	}
	if b.packed != nil {
		// Packed producers omit both _time and _stream_id.
		return len(b.packed.Names)+2 <= maxFields
	}
	// Immutable blocks store _time, and reconstruct _stream_id.
	return len(b.block.Columns)+1 <= maxFields
}
