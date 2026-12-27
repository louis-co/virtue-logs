package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"
)

const (
	baseline    = 256
	latestLimit = 12
	insertPath  = "/insert/jsonline?_stream_fields=app,region"
	queryPath   = "/select/logsql/query"
)

var apps = [...]string{"checkout", "billing", "identity", "gateway", "search", "inventory", "worker", "support"}
var regions = [...]string{"east", "central", "west", "south"}
var levels = [...]string{"info", "warn", "error"}

type event struct {
	Timestamp string `json:"_time"`
	Message   string `json:"_msg"`
	ID        int    `json:"seq"`
	App       string `json:"app"`
	Region    string `json:"region"`
	Level     string `json:"level"`
	Trace     string `json:"trace_id"`
	Duration  int    `json:"duration_ms"`
	Status    int    `json:"status"`
	Units     int    `json:"units"`
}

type counts struct {
	n      int
	levels [len(levels)]int
	byApp  [len(apps)]int
}

func (c *counts) add(e event) {
	c.n++
	c.levels[slices.Index(levels[:], e.Level)]++
	c.byApp[e.Units-1]++
}

type inputInfo struct {
	Bytes      int               `json:"bytes"`
	SHA256     string            `json:"sha256"`
	Baseline   int               `json:"baseline_rows"`
	Duplicates int               `json:"extra_duplicate_rows"`
	Batches    int               `json:"measured_batches"`
	First      string            `json:"first_timestamp"`
	Last       string            `json:"last_timestamp"`
	Queries    map[string]string `json:"queries"`
	Order      []string          `json:"query_cycle"`
}

type fixture struct {
	cfg          config
	info         inputInfo
	seedBody     []byte
	batches      [][]byte
	deltas       []counts
	lower, upper counts
	probe        event
}

// Every 47th live position repeats the entire preceding row, including
// its timestamp and sequence. The duplicate can cross a POST boundary.
func idFor(position int) int {
	if position > baseline && (position-baseline)%47 == 0 {
		return position - 1
	}
	return position
}

func (f *fixture) multiplicity(id int) int {
	if id < 0 || id >= baseline+f.cfg.Rows || idFor(id) != id {
		return 0
	}
	if id+1 < baseline+f.cfg.Rows && idFor(id+1) == id {
		return 2
	}
	return 1
}

// Derive each event independently so validation can regenerate the exact
// answer without a second retained copy of all input rows.
func (f *fixture) event(id int) event {
	x := uint64(id) + f.cfg.Seed + 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	app := int(x % uint64(len(apps)))
	if id < len(apps) {
		app = id
	}
	region := regions[(x>>17)%uint64(len(regions))]
	level, status, msg := "info", 200, "completed request for order "
	if id%17 == 0 {
		level, status, msg = "error", 503, "upstream deadline exceeded for order "
	} else if id%9 == 0 {
		level, status, msg = "warn", 429, "rate limited request for order "
	}
	return event{
		Timestamp: f.cfg.Start.Add(time.Duration(id) * f.cfg.Step).Format(time.RFC3339Nano),
		Message:   msg + strconv.FormatUint(x%1000000, 10),
		ID:        id, App: apps[app], Region: region, Level: level, Trace: fmt.Sprintf("%016x%016x", x, id),
		Duration: 1 + int((x>>8)%2000), Status: status, Units: app + 1,
	}
}

func generate(cfg config) (*fixture, error) {
	f := &fixture{cfg: cfg}
	f.probe = f.event(17)
	f.info = inputInfo{
		Order:    families[:],
		Baseline: baseline, First: f.event(0).Timestamp, Last: f.event(idFor(baseline + cfg.Rows - 1)).Timestamp,
		Queries: map[string]string{
			"totals":   "* | stats count() n, count() if (level:=info) info, count() if (level:=warn) warn, count() if (level:=error) error",
			"services": "* | stats by (app) count() n, sum(units) units",
			"phrase":   `"upstream deadline exceeded" | stats count() n`,
			"latest":   fmt.Sprintf("* | sort by (_time) desc | limit %d", latestLimit),
			"trace":    fmt.Sprintf("trace_id:=%q", f.probe.Trace),
		},
	}
	hash := sha256.New()
	for position := 0; position < baseline+cfg.Rows; {
		loading := position == 0
		size := min(cfg.Batch, baseline+cfg.Rows-position)
		if loading {
			size = baseline
		}
		var b bytes.Buffer
		b.Grow(size * 300)
		enc := json.NewEncoder(&b)
		var delta counts
		for range size {
			id := idFor(position)
			if id != position {
				f.info.Duplicates++
			}
			e := f.event(id)
			if loading {
				f.lower.add(e)
			} else {
				delta.add(e)
			}
			f.upper.add(e)
			if err := enc.Encode(e); err != nil {
				return nil, err
			}
			position++
		}
		f.info.Bytes += b.Len()
		if f.info.Bytes > 256<<20 {
			return nil, fmt.Errorf("generated input exceeds 256 MiB")
		}
		hash.Write(b.Bytes())
		if loading {
			f.seedBody = b.Bytes()
		} else {
			f.batches = append(f.batches, b.Bytes())
			f.deltas = append(f.deltas, delta)
		}
	}
	f.info.Batches = len(f.batches)
	f.info.SHA256 = hex.EncodeToString(hash.Sum(nil))
	return f, nil
}
