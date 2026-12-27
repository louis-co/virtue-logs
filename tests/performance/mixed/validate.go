package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
)

type progress struct {
	started  []atomic.Uint32
	mu       sync.Mutex
	sequence uint32
	all      counts
}

func (f *fixture) progress() *progress {
	return &progress{started: make([]atomic.Uint32, len(f.batches)), all: f.lower}
}

// Each request gets a submission sequence. Snapshot the actual sent groups
// before parsing so another writer cannot make a future event look valid.
func (p *progress) submit(i int, delta counts) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sequence++
	p.started[i].Store(p.sequence)
	p.all.n += delta.n
	for k, n := range delta.byApp {
		p.all.byApp[k] += n
	}
	for k, n := range delta.levels {
		p.all.levels[k] += n
	}
}

func (p *progress) snapshot() (counts, uint32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.all, p.sequence
}

func (f *fixture) available(p *progress, through uint32, id int) int {
	n := f.multiplicity(id)
	if id < baseline || p == nil {
		return n
	}
	allowed := 0
	for i := range n {
		if seq := p.started[(id+i-baseline)/f.cfg.Batch].Load(); seq != 0 && seq <= through {
			allowed++
		}
	}
	return allowed
}

type row = map[string]string

func (f *fixture) verifyEvent(r row) (int, error) {
	id, err := strconv.Atoi(r["seq"])
	if err != nil || f.multiplicity(id) == 0 {
		return 0, errors.New("unknown event sequence")
	}
	e := f.event(id)
	stream := `{app="` + e.App + `",region="` + e.Region + `"}`
	// Stream IDs are engine-local. The labels and all sender fields have
	// identical public representations in both response formats.
	if len(r) != 12 || r["_stream_id"] == "" || r["_stream"] != stream ||
		r["_msg"] != e.Message || r["_time"] != e.Timestamp || r["seq"] != strconv.Itoa(e.ID) ||
		r["app"] != e.App || r["region"] != e.Region || r["level"] != e.Level || r["trace_id"] != e.Trace ||
		r["duration_ms"] != strconv.Itoa(e.Duration) || r["units"] != strconv.Itoa(e.Units) || r["status"] != strconv.Itoa(e.Status) {
		return 0, fmt.Errorf("changed fields on sequence %d", id)
	}
	return id, nil
}

func number(r row, key string) int {
	n, err := strconv.Atoi(r[key])
	if err != nil || n < 0 || strconv.Itoa(n) != r[key] {
		return -1
	}
	return n
}

// Writes can become visible in any order, even after acknowledgment. Check
// invariant totals and exact identities without assuming a committed prefix.
// The return value is a live-row count only for a full-population query.
// Once all writers have stopped and the store has flushed, a nil progress
// requires the exact answer from the complete replay for every family.
func (f *fixture) validate(name string, raw []byte, p *progress) (int, error) {
	lower, upper := f.upper, f.upper
	var through uint32
	if p != nil {
		lower = f.lower
		upper, through = p.snapshot()
	}
	var rows []row
	d := json.NewDecoder(bytes.NewReader(raw))
	for {
		var r row
		err := d.Decode(&r)
		if err == io.EOF {
			break
		}
		if err != nil || len(rows) >= latestLimit {
			return 0, errors.New("invalid query response")
		}
		rows = append(rows, r)
	}
	switch name {
	case "totals":
		if len(rows) != 1 || len(rows[0]) != 4 {
			return 0, errors.New("expected one totals row")
		}
		n := number(rows[0], "n")
		total := 0
		for i, key := range levels {
			part := number(rows[0], key)
			if part < lower.levels[i] || part > upper.levels[i] {
				return 0, errors.New("level count outside replay")
			}
			total += part
		}
		if n != total || n < lower.n || n > upper.n {
			return 0, errors.New("inconsistent total and levels")
		}
		return n - baseline, nil
	case "services":
		var total int
		seen := map[string]bool{}
		for _, r := range rows {
			app, n := r["app"], number(r, "n")
			k := slices.Index(apps[:], app)
			if len(r) != 3 || k < 0 || seen[app] || n < lower.byApp[k] || n > upper.byApp[k] {
				return 0, errors.New("invalid service group")
			}
			if number(r, "units") != n*(k+1) {
				return 0, errors.New("inconsistent service sum")
			}
			seen[app] = true
			total += n
		}
		if len(seen) != len(apps) || total < lower.n || total > upper.n {
			return 0, errors.New("missing or impossible service counts")
		}
		return total - baseline, nil
	case "phrase":
		if len(rows) != 1 || len(rows[0]) != 1 {
			return 0, errors.New("expected one phrase count")
		}
		n := number(rows[0], "n")
		k := slices.Index(levels[:], "error")
		if n < lower.levels[k] || n > upper.levels[k] {
			return 0, errors.New("impossible phrase count")
		}
	case "trace":
		if len(rows) != 1 {
			return 0, errors.New("missing or repeated baseline trace")
		}
		if id, err := f.verifyEvent(rows[0]); err != nil || id != f.probe.ID {
			return 0, errors.New("wrong baseline trace")
		}
	case "latest":
		if len(rows) != latestLimit {
			return 0, errors.New("short latest page")
		}
		prior, nextBaseline := f.upper.n, baseline-1
		seen := map[int]int{}
		for i, r := range rows {
			id, err := f.verifyEvent(r)
			if err != nil {
				return 0, err
			}
			seen[id]++
			if p == nil && id != idFor(f.upper.n-1-i) {
				return 0, errors.New("latest page omitted a flushed event")
			}
			if id > prior || seen[id] > f.available(p, through, id) {
				return 0, errors.New("unsent, repeated or unordered latest event")
			}
			if id < baseline {
				if id != nextBaseline {
					return 0, errors.New("invalid baseline suffix")
				}
				nextBaseline--
			}
			prior = id
		}
	default:
		return 0, errors.New("unknown query family")
	}
	return 0, nil
}

// An order-independent multiset comparison. Use one byte per replay
// position. No result hashes, approximate sketches, or client-side sorting.
func (f *fixture) audit(r io.Reader) (int, error) {
	occurrences := make([]byte, f.upper.n)
	count := 0
	scan := bufio.NewScanner(r)
	for scan.Scan() {
		var row row
		if err := json.Unmarshal(scan.Bytes(), &row); err != nil {
			return count, errors.New("malformed restarted row")
		}
		id, err := f.verifyEvent(row)
		if err != nil {
			return count, err
		}
		occurrences[id]++
		if int(occurrences[id]) > f.multiplicity(id) {
			return count, fmt.Errorf("extra copy of sequence %d", id)
		}
		count++
	}
	if err := scan.Err(); err != nil {
		return count, err
	}
	for i, n := range occurrences {
		if int(n) != f.multiplicity(i) {
			return count, fmt.Errorf("missing copy of sequence %d", i)
		}
	}
	return count, nil
}
