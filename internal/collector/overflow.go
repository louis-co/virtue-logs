package collector

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// ValidateOverflow also runs for non-CLI callers, before opening the spool.
func (cfg Config) ValidateOverflow() error {
	optional := false
	required, dropInvalid := false, false
	for i, d := range cfg.Destinations {
		if d.UnlimitedDiskBytes && d.MaxDiskBytes != 0 {
			return fmt.Errorf("destination %d has conflicting disk limits", i+1)
		}
		dropInvalid = dropInvalid || d.DropInvalid
		switch d.OverflowPolicy {
		case "", "reject":
			required = true
		case "drop-oldest":
			if d.MaxDiskBytes <= 0 || d.UnlimitedDiskBytes {
				return fmt.Errorf("destination %d requires an explicit positive disk limit for drop-oldest", i+1)
			}
			optional = true
		default:
			return fmt.Errorf("invalid remoteWrite.overflowPolicy for destination %d, expected reject or drop-oldest", i+1)
		}
	}
	if optional {
		if dropInvalid {
			return errors.New("drop-oldest cannot be combined with dropInvalid on any destination")
		}
		if cfg.Shard || !required {
			return errors.New("drop-oldest requires replication with at least one reject destination")
		}
		if cfg.FlushInterval != 0 {
			return errors.New("drop-oldest requires remoteWrite.flushInterval=0 so each in-flight packet can be retired independently")
		}
	}
	return nil
}

func (d *Destination) optional() bool { return d.OverflowPolicy == "drop-oldest" }

func (d *Destination) exceeds(n int64) bool {
	return !d.UnlimitedDiskBytes && n > d.MaxDiskBytes
}

// Never reinterpret required files as evictable, even after a flag reorder.
// Keep the original identity for duplicate detection and shard selection.
func (t *target) spoolID() string {
	if t.cfg.optional() {
		return "optional" + t.key
	}
	return t.key
}

// A revocable claim owns exactly one packet. Cancellation retires its local
// delivery rights, but cannot retract a POST that reached the receiver.
type optionalClaim struct {
	ctx       context.Context
	cancel    context.CancelFunc
	attempted bool // guarded by Queue.mu
}

type discarded struct {
	packets, rows, bytes uint64
}

func (d *discarded) add(rows uint64, size int64) {
	d.packets++
	d.rows += rows
	d.bytes += uint64(size)
}

type overflowPlan struct {
	bytes   int64
	count   int
	full    bool
	omit    discarded
	victims []packet
	rows    []uint64
	marker  string // durable until all victim removals have been synced
	through string // recovered inclusive boundary in the sorted pending list
}

// Walk backwards to keep the newest whole packets. An individually
// impossible packet is omitted without displacing deliverable history.
// Bound staging to one additional queue per optional destination.
func (q *Queue) planBlocks(blocks []block) ([]block, []overflowPlan) {
	plans := make([]overflowPlan, len(q.targets))
	for i := len(blocks) - 1; i >= 0; i-- {
		b := &blocks[i]
		p := &plans[b.index]
		d := &q.targets[b.index].cfg
		size := int64(packetHeader + len(b.data))
		if d.optional() {
			if !d.exceeds(size) && (p.count == maxPackets || d.exceeds(p.bytes+size)) {
				p.full = true
			}
			if p.full || d.exceeds(size) {
				p.omit.add(uint64(b.rows), size)
				b.data = nil
				continue
			}
		}
		p.bytes += size
		p.count++
	}
	out := blocks[:0]
	for _, b := range blocks {
		if b.data != nil {
			out = append(out, b)
		}
	}
	return out, plans
}

// Called under mu. Optional acknowledgements serialize with writers, so
// victims cannot disappear while their checksums are verified or the
// replacement batch is synced. Workers may still claim and attempt them.
func (p *overflowPlan) selectVictims(t *target) {
	bytes := t.pendingBytes + p.bytes
	n := 0
	for n < len(t.pending) {
		recorded := p.through != "" && t.pending[n].name <= p.through
		if !recorded && !p.full && !t.cfg.exceeds(bytes) && len(t.pending)-n+p.count <= maxPackets {
			break
		}
		bytes -= t.pending[n].size
		n++
	}
	p.victims = slices.Clone(t.pending[:n])
}

func (p *overflowPlan) verify() error {
	for _, v := range p.victims {
		_, rows, _, err := v.load()
		if err != nil {
			return err
		}
		p.rows = append(p.rows, rows)
	}
	return nil
}

// Commit only after durable replacement. Claims acquired after planning
// are visible through the pending slice. Recovered packets have no reliable
// attempt history, so count them conservatively as uncertain.
func (p *overflowPlan) retire(t *target) {
	for i, v := range t.pending[:len(p.victims)] {
		if v.rawSize == 0 || v.claim != nil && v.claim.attempted {
			t.uncertainDrops.add(p.rows[i], v.size)
		}
		if v.claim != nil {
			v.claim.cancel()
			t.claimed--
		}
		p.omit.add(p.rows[i], v.size)
		t.pendingBytes -= v.size
	}
	clear(t.pending[:len(p.victims)])
	t.pending = t.pending[len(p.victims):]
	t.droppedPackets += p.omit.packets
	t.droppedRows += p.omit.rows
	t.droppedBytes += p.omit.bytes
	t.overflow.packets += p.omit.packets
	t.overflow.rows += p.omit.rows
	t.overflow.bytes += p.omit.bytes
}

func cleanupOverflow(plans []overflowPlan, remove func(packet) error) error {
	for _, p := range plans {
		for _, v := range p.victims {
			if err := remove(v); err != nil {
				return err
			}
		}
		if p.marker != "" {
			if err := remove(packet{name: p.marker}); err != nil {
				return err
			}
		}
	}
	return nil
}

// A crash after durable publication may leave both generations on disk.
// Validate the full recovered optional queue before retiring any old file.
// Recovery runs before any workers, under exclusive spool ownership.
func (q *Queue) recoverOverflow(plans []overflowPlan) error {
	trim := false
	for i, t := range q.targets {
		if !t.cfg.optional() {
			continue
		}
		p := &plans[i]
		// With a newly lowered budget, a single large packet may now
		// exceed capacity on its own. Retire those first. They necessarily
		// keep the total over budget until removed. Preserve the FIFO
		// order of all deliverable packets and the recorded cutoff among
		// them. No workers have started yet.
		var oversized []packet
		kept := t.pending[:0]
		for _, v := range t.pending {
			if t.cfg.exceeds(v.size) {
				oversized = append(oversized, v)
			} else {
				kept = append(kept, v)
			}
		}
		if len(oversized) != 0 {
			t.pending = append(oversized, kept...)
		}
		p.selectVictims(t)
		if len(p.victims) == 0 && p.marker == "" {
			continue
		}
		trim = true
		if err := p.verify(); err != nil {
			return err
		}
		for _, v := range t.pending[len(p.victims):] {
			if _, _, _, err := v.load(); err != nil {
				return err
			}
		}
	}
	if !trim {
		return nil
	}
	// The previous process could have died immediately after rename.
	if err := syncDir(q.dir); err != nil {
		return err
	}
	for i := range plans {
		plans[i].retire(q.targets[i])
	}
	return cleanupOverflow(plans, removePacket)
}
