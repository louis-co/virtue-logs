package store

import (
	"errors"
	"strings"
)

func (c column) readShapes(raw []byte, rows int) (*columnData, error) {
	shapes := new(columnData)
	full, err := readTemplateValues(raw, rows, int(c.expanded), shapes)
	if err != nil {
		return nil, err
	}
	if full == nil {
		return shapes, nil
	}
	if len(full) != int(c.expanded) {
		return nil, errors.New("template expansion length mismatch")
	}
	return decodeValues(full, rows)
}

func digitRuns(values [][]byte) bool {
	for _, s := range values {
		if len(s) == 0 {
			return false
		}
		for _, c := range s {
			if c < '0' || c > '9' {
				return false
			}
		}
	}
	return true
}

// Each template is a representative in a dictionary used only for matching.
// Use the real text for exceptional rows. Too many exceptions or a slot
// without a decimal-only proof takes the regular materialization path.
func (d *columnData) collectShapes(templates []tplDefDec, ids []byte, exceptions [][]byte) bool {
	n := len(templates) + len(exceptions)
	if n > 255 {
		return false
	}
	table := make([]string, n+1)
	bytes := len(ids) + 16*len(table)
	for i, t := range templates {
		var s strings.Builder
		s.Grow(t.baseLitLen + len(t.slots))
		s.Write(t.lits[0])
		for j, slot := range t.slots {
			if !digitRuns(slot.rawVals) || !digitRuns(slot.dict) {
				return false
			}
			s.WriteByte('0')
			s.Write(t.lits[j+1])
		}
		table[i+1] = s.String()
		bytes += s.Len()
	}
	codes := make([]byte, len(ids))
	if len(exceptions) == 0 {
		for i, id := range ids {
			codes[i] = id + 1
		}
	} else {
		next := len(templates) + 1
		for i, id := range ids {
			if id == 0 {
				v := exceptions[next-len(templates)-1]
				table[next] = string(v)
				bytes += len(v)
				id = byte(next)
				next++
			}
			codes[i] = id
		}
	}
	d.values = Vector{dict: table, codes: codes}
	d.size = int64(bytes)
	return true
}
