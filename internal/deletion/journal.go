package deletion

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"slices"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

const (
	legacyMagic = "OVQ1"
	magic       = "OVQ2"
	maxRecent   = 256
	// Even with every filter at its limit, this fits the 270 KiB store cap.
	maxStops = 512
)

var errJournal = errors.New("invalid public delete queue journal")

type job struct {
	Task
	Prepared bool
	retry    time.Time // scheduling only, never persisted
}

// A stop can arrive before the corresponding submission. Unlike IDs of
// admitted jobs, these IDs were supplied by callers and might never exist.
// Never advance the global replay fence or reserve another tenant's ID.
type cancellation struct {
	Tenant logdata.Tenant
	ID     int64
}

type state struct {
	active []job
	recent []int64
	stops  []cancellation
}

// Keep the highest retired IDs, sorted. Once full, their minimum is a
// replay fence for older submissions, even after eviction. Already admitted
// jobs below the fence can still finish. No single high ID advances it alone.
func (s state) retired(id int64) bool {
	if len(s.recent) == maxRecent && id <= s.recent[0] {
		return true
	}
	_, found := slices.BinarySearch(s.recent, id)
	return found
}

func (s state) remove(i int) state {
	id := s.active[i].ID
	s.active = slices.Delete(slices.Clone(s.active), i, i+1)
	if !s.retired(id) {
		pos, _ := slices.BinarySearch(s.recent, id)
		s.recent = slices.Insert(slices.Clone(s.recent), pos, id)
		if len(s.recent) > maxRecent {
			s.recent = s.recent[1:]
		}
	}
	// A global retirement covers any exact stops for that ID, as well
	// as stops which have fallen behind the new replay fence.
	s.stops = slices.DeleteFunc(slices.Clone(s.stops), func(c cancellation) bool {
		return s.retired(c.ID)
	})
	return s
}

// OVQ2 adds the stop count and a prepared bit per active slot after the
// original counts, and the tenant-bound stops before the active records.
// The checksum covers the version, header and entire payload.
func (s state) encode() []byte {
	order := binary.BigEndian
	b := append([]byte(nil), magic...)
	b = order.AppendUint16(b, uint16(len(s.active)))
	b = order.AppendUint16(b, uint16(len(s.recent)))
	b = order.AppendUint16(b, uint16(len(s.stops)))
	var prepared uint16
	for i, j := range s.active {
		if j.Prepared {
			prepared |= 1 << i
		}
	}
	b = order.AppendUint16(b, prepared)
	for _, id := range s.recent {
		b = order.AppendUint64(b, uint64(id))
	}
	for _, c := range s.stops {
		b = order.AppendUint64(b, uint64(c.ID))
		b = order.AppendUint32(b, c.Tenant.Account)
		b = order.AppendUint32(b, c.Tenant.Project)
	}
	for _, j := range s.active {
		b = order.AppendUint64(b, uint64(j.ID))
		b = order.AppendUint32(b, j.Tenant.Account)
		b = order.AppendUint32(b, j.Tenant.Project)
		b = order.AppendUint16(b, uint16(len(j.Filter)))
		b = append(b, j.Filter...)
	}
	return order.AppendUint32(b, crc32.ChecksumIEEE(b))
}

func decode(b []byte, validate func(Task) error) (state, error) {
	if b == nil {
		return state{}, nil
	}
	order := binary.BigEndian
	if len(b) < 12 || order.Uint32(b[len(b)-4:]) != crc32.ChecksumIEEE(b[:len(b)-4]) {
		return state{}, errJournal
	}
	version := string(b[:4])
	n, r := int(order.Uint16(b[4:])), int(order.Uint16(b[6:]))
	b = b[8 : len(b)-4]
	var stops int
	var prepared uint16
	switch version {
	case legacyMagic:
	case magic:
		if len(b) < 4 {
			return state{}, errJournal
		}
		stops, prepared = int(order.Uint16(b)), order.Uint16(b[2:])
		b = b[4:]
	default:
		return state{}, errJournal
	}
	if n > maxActive || r > maxRecent || stops > maxStops || prepared>>n != 0 || len(b) < r*8+stops*16 {
		return state{}, errJournal
	}
	var s state
	var last int64
	for range r {
		id := int64(order.Uint64(b))
		if id <= last {
			return state{}, errJournal
		}
		s.recent = append(s.recent, id)
		last, b = id, b[8:]
	}
	for range stops {
		c := cancellation{
			ID:     int64(order.Uint64(b)),
			Tenant: logdata.Tenant{Account: order.Uint32(b[8:]), Project: order.Uint32(b[12:])},
		}
		if c.ID <= 0 || s.retired(c.ID) || slices.Contains(s.stops, c) {
			return state{}, errJournal
		}
		s.stops = append(s.stops, c)
		b = b[16:]
	}
	for i := range n {
		if len(b) < 18 {
			return state{}, errJournal
		}
		size := int(order.Uint16(b[16:]))
		if size > MaxFilterBytes || len(b)-18 < size {
			return state{}, errJournal
		}
		t := Task{
			ID:     int64(order.Uint64(b)),
			Tenant: logdata.Tenant{Account: order.Uint32(b[8:]), Project: order.Uint32(b[12:])},
			Filter: string(b[18 : 18+size]),
		}
		if slices.Contains(s.recent, t.ID) || s.index(t.ID) >= 0 ||
			slices.Contains(s.stops, cancellation{t.Tenant, t.ID}) || check(t, validate) != nil {
			return state{}, errJournal
		}
		s.active = append(s.active, job{Task: t, Prepared: prepared&(1<<i) != 0})
		b = b[18+size:]
	}
	if len(b) != 0 {
		return state{}, errJournal
	}
	return s, nil
}
