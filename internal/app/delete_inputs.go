package app

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"time"

	"github.com/louis-co/open-vlogs/internal/deletion"
	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/search"
	"github.com/louis-co/open-vlogs/internal/store"
)

var errSavedInputs = errors.New("invalid deletion membership snapshot")

// Bind the snapshot to its complete task, including the tenant. Length
// prefixes preserve arbitrary field bytes, empty strings and literal "*".
func inputHeader(t deletion.Task) []byte {
	b := store.DeleteInputsHeader(t.ID)
	b = binary.BigEndian.AppendUint32(b, t.Tenant.Account)
	b = binary.BigEndian.AppendUint32(b, t.Tenant.Project)
	return appendText(b, t.Filter)
}

func appendText(dst []byte, s string) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(s))), s...)
}

func encodeInputs(t deletion.Task, inputs []predicate.Lookup) []byte {
	b := binary.AppendUvarint(inputHeader(t), uint64(len(inputs)))
	for _, item := range inputs {
		b = appendText(b, item.Query)
		b = binary.AppendUvarint(b, uint64(len(item.Values)))
		for _, value := range item.Values {
			b = appendText(b, value)
		}
	}
	return binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(b))
}

type inputReader []byte

func (r *inputReader) count(maximum uint64) (int, error) {
	n, size := binary.Uvarint(*r)
	if size <= 0 || n > maximum {
		return 0, errSavedInputs
	}
	*r = (*r)[size:]
	return int(n), nil
}
func (r *inputReader) text() (string, error) {
	n, err := r.count(uint64(len(*r)))
	if err != nil || n > len(*r) {
		return "", errSavedInputs
	}
	s := string((*r)[:n])
	*r = (*r)[n:]
	return s, nil
}

func decodeInputs(t deletion.Task, data []byte) ([]predicate.Lookup, error) {
	header := inputHeader(t)
	if len(data) < len(header)+5 || !store.ValidDeleteInputs(t.ID, data) || !bytes.HasPrefix(data, header) {
		return nil, errSavedInputs
	}
	end := len(data) - 4
	r := inputReader(data[len(header):end])
	count, err := r.count(64)
	if err != nil || count == 0 {
		return nil, errSavedInputs
	}
	items := make([]predicate.Lookup, count)
	// Bound allocations even for an input containing many empty values.
	remaining := 64 << 20
	for i := range items {
		if items[i].Query, err = r.text(); err != nil {
			return nil, err
		}
		n, err := r.count(100000)
		if err != nil || n > len(r) || n > remaining/64 {
			return nil, errSavedInputs
		}
		remaining -= 64 * n
		items[i].Values = make([]string, n)
		for j := range items[i].Values {
			if items[i].Values[j], err = r.text(); err != nil {
				return nil, err
			}
			remaining -= len(items[i].Values[j])
			if remaining < 0 {
				return nil, errSavedInputs
			}
		}
	}
	if len(r) != 0 {
		return nil, errSavedInputs
	}
	return items, nil
}

// A rewrite can remove the records defining an in() filter. A retry must
// therefore use the resolved values from before the first partition changed,
// including when the result of an expression was the empty set.
func executeDelete(ctx context.Context, db *store.DB, q *deletion.Queue, t deletion.Task) error {
	if db.ReadOnly() {
		return store.ErrLowSpace
	}
	prepared, err := q.Prepared(t)
	if err != nil {
		return err
	}
	var inputs []predicate.Lookup
	// A process may have stopped between syncing its file and marking the
	// queue entry. Only reuse a complete snapshot for this exact task.
	data, err := db.LoadDeleteInputs(t.ID)
	saved := err == nil
	if saved {
		inputs, err = decodeInputs(t, data)
		if err != nil {
			return err
		}
	} else if prepared || !errors.Is(err, os.ErrNotExist) {
		return err
	}
	match, inputs, err := search.ResolveDelete(ctx, db, t.Tenant, t.Filter, time.Unix(0, t.ID), inputs)
	if err != nil {
		return err
	}
	if !prepared && len(inputs) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !saved {
			if err := db.SaveDeleteInputs(t.ID, encodeInputs(t, inputs)); err != nil {
				return err
			}
		}
		if err := q.MarkPrepared(t); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	_, err = db.Delete(ctx, t.Tenant, match)
	return err
}
