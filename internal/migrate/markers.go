package migrate

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// A deleted first record can leave a timestamp per part in v1.57.0.
// Neither export is ordered and neither identifies the original parts.
type markerScan struct {
	tenantPrefix string
	selecting    bool
	indexed      bool
	candidates   []markerCandidate
}

type markerCandidate struct {
	key                            digest // UTC day, original stream ID and canonical labels
	ns                             int64
	repeated, seen, survivor, tied bool
}

func compareMarkers(a, b markerCandidate) int {
	if n := bytes.Compare(a.key[:], b.key[:]); n != 0 {
		return n
	}
	return cmp.Compare(a.ns, b.ns)
}

// Bound the auxiliary index independently of the spillable event index.
// Retain fixed-size evidence per marker, never per surviving event.
const maxMarkersPerWindow = 65536

func newMarkerScan(t logdata.Tenant) *markerScan {
	return &markerScan{
		tenantPrefix: fmt.Sprintf("%08x%08x", t.Account, t.Project),
		selecting:    true,
	}
}

// Match the independent export exactly, and assign each survivor to at
// most one marker: the last one at or before it in this stream and day.
func (m *markerScan) match(row markerCandidate, event bool) (*markerCandidate, error) {
	a := m.candidates
	if !m.indexed {
		slices.SortFunc(a, compareMarkers)
		for i := 1; i < len(a); i++ {
			if a[i-1].key == a[i].key {
				if a[i-1].ns == a[i].ns {
					return nil, errors.New("indistinguishable deletion markers at the same timestamp")
				}
				a[i-1].repeated, a[i].repeated = true, true
			}
		}
		m.indexed = true
	}
	i, exact := slices.BinarySearchFunc(a, row, compareMarkers)
	if !event {
		if !exact || a[i].seen {
			return nil, errors.New("deletion marker differs from independent empty-message selection")
		}
		a[i].seen = true
		return nil, nil
	}
	if !exact {
		if i == 0 || a[i-1].key != row.key {
			if i < len(a) && a[i].key == row.key {
				return nil, errors.New("ambiguous deletion marker after a surviving event")
			}
			return nil, nil // No marker for this stream and day.
		}
		i--
	}
	return &a[i], nil
}

func (m *markerScan) observe(ns int64, fields, labels map[string]string) error {
	id, stream := fields["_stream_id"], fields["_stream"]
	if len(id) != logdata.StreamIDLen || id[:len(m.tenantPrefix)] != m.tenantPrefix {
		return errors.New("expected a VictoriaLogs stream identifier for the source tenant")
	}
	for _, v := range id[len(m.tenantPrefix):] {
		if !(v >= '0' && v <= '9' || v >= 'a' && v <= 'f') {
			return errors.New("invalid VictoriaLogs stream identifier")
		}
	}
	stamp := logdata.FormatTime(ns)
	if stamp != fields["_time"] {
		return errors.New("expected a canonical VictoriaLogs UTC timestamp")
	}
	if fields["_msg"] != "" && !m.selecting && len(m.candidates) == 0 {
		return nil
	}
	// The first two components are fixed width. Include the original labels
	// so an ID alone cannot witness a marker under a different projection.
	key := sha256.Sum256([]byte(stamp[:10] + id + stream))
	row := markerCandidate{key: key, ns: ns}
	if fields["_msg"] != "" {
		if m.selecting {
			return errors.New("empty-message selection returned a nonempty message")
		}
		c, err := m.match(row, true)
		if err != nil || c == nil {
			return err
		}
		// Preserve the original single-marker witness rule. For the
		// extended cases require all labels on the confirming event.
		visible := 0
		for k, v := range labels {
			if fields[k] == v {
				visible++
			}
		}
		// A later witness must not excuse an ambiguous tie.
		if ns == c.ns {
			if c.tied || visible != len(labels) {
				return errors.New("expected a single fully labeled event at a deletion marker timestamp")
			}
			c.tied = true
		}
		if visible == len(labels) || !c.repeated && visible > 0 {
			c.survivor = true
		}
		return nil
	}
	// A real message-less event in {} with -defaultMsgValue="" can have
	// exactly these three fields. Never treat it as evidence of deletion.
	if len(fields) != 3 || len(labels) == 0 {
		return errors.New("ambiguous missing message, expected only _time, _stream_id and a labeled _stream")
	}
	if m.selecting {
		if stream != logdata.Stream(labels, slices.Collect(maps.Keys(labels))) {
			return errors.New("expected canonical deletion marker labels")
		}
		for _, name := range []string{"_msg", "_time", "_stream", "_stream_id"} {
			if labels[name] != "" {
				return errors.New("ambiguous deletion marker with a reserved label")
			}
		}
		if len(m.candidates) >= maxMarkersPerWindow {
			return errors.New("too many deletion marker candidates, reduce -window")
		}
		m.candidates = append(m.candidates, row)
		return nil
	}
	_, err := m.match(row, false)
	return err
}

func (m *markerScan) confirm() (string, error) {
	if len(m.candidates) == 0 {
		return "", nil
	}
	// match sorts by the old digest key first, preserving checkpoint
	// fingerprints for streams with just one candidate per day.
	h := sha256.New()
	for _, c := range m.candidates {
		if !c.seen || !c.survivor {
			return "", errors.New("unconfirmed deletion marker, check message visibility and include a labeled survivor for each marker in the same stream, UTC day and window")
		}
		_, _ = h.Write(c.key[:])
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(c.ns))
		_, _ = h.Write(b[:])
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
