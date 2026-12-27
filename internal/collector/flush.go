package collector

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Delay only low-volume sends, never the durable acknowledgement to the
// producer. A fresh tenant, a full block, backpressure or shutdown ends the
// window early. The oldest packet fixes the deadline even under steady input.
func (q *Queue) claim(ctx context.Context, t *target) []packet {
	for ctx.Err() == nil {
		q.mu.Lock()
		changed := q.changed
		limitPackets := len(t.pending)
		if h := q.hold; h != nil {
			limitPackets = h.through[t]
		}
		free := t.pending[t.claimed:limitPackets]
		var timeout <-chan time.Time
		var timer *time.Timer
		if len(free) > 0 {
			n, raw := 1, free[0].rawSize
			limit := min(q.blockSize, 2<<20)
			if q.flushInterval > 0 && raw > 0 {
				for n < len(free) && n < 64 && free[n].tenant == free[0].tenant && free[n].rawSize > 0 && free[n].rawSize <= limit-raw {
					raw += free[n].rawSize
					n++
				}
			}
			wait := time.Until(free[0].readyAt)
			if q.closed || q.hold != nil || t.blocked || q.flushInterval == 0 || wait <= 0 || raw == 0 || n < len(free) || raw >= limit || n >= 64 {
				// Retain claimed packets in the pending prefix for capacity,
				// on-disk recovery and drain accounting until durable removal.
				if t.cfg.optional() {
					delivery, cancel := context.WithCancel(ctx)
					free[0].claim = &optionalClaim{ctx: delivery, cancel: cancel}
				}
				batch := slices.Clone(free[:n])
				t.claimed += n
				q.mu.Unlock()
				return batch
			}
			timer = time.NewTimer(wait)
			timeout = timer.C
		}
		q.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		case <-timeout:
		}
		if timer != nil {
			timer.Stop()
		}
	}
	return nil
}

// Coalescing produces one regular zstd frame for receivers which do not
// support concatenated frames. Each source packet is independently verified.
func (q *Queue) loadBatch(batch []packet) (logdata.Tenant, uint64, []byte, error) {
	if len(batch) == 1 {
		return batch[0].load()
	}
	tenant := batch[0].tenant
	var size int
	for _, p := range batch {
		size += p.rawSize
	}
	if size > q.blockSize || q.decoder == nil {
		return tenant, 0, nil, errors.New("invalid coalesced packet size")
	}
	buf := make([]byte, 0, size)
	var count uint64
	for _, p := range batch {
		got, rows, packed, err := p.load()
		if err != nil {
			return tenant, 0, nil, err
		}
		if got != tenant {
			return tenant, 0, nil, errors.New("coalesced queue tenant mismatch")
		}
		start := len(buf)
		buf, err = q.decoder.DecodeAll(packed, buf)
		if err != nil || len(buf)-start != p.rawSize {
			return tenant, 0, nil, errors.New("invalid coalesced queue packet")
		}
		count += rows
	}
	return tenant, count, q.encoder.EncodeAll(buf, nil), nil
}
