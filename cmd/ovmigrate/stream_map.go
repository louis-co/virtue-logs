package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

type streamMapOptions struct{ streamIDs []string }

func (o *streamMapOptions) register(fs *flag.FlagSet) {
	fs.Func("map-stream-id", "print a read-only source to destination ID lookup, repeat for up to 100 IDs (docs/stream-map.md)", func(id string) error {
		if len(o.streamIDs) >= 100 || len(id) != logdata.StreamIDLen {
			return errors.New("expected up to 100 explicit stream IDs")
		}
		o.streamIDs = append(o.streamIDs, strings.ToLower(id))
		return nil
	})
}

func (o streamMapOptions) validate(fs *flag.FlagSet, rawTenant string) error {
	if len(o.streamIDs) == 0 {
		return nil
	}
	var explicit, invalid, invalidDestination bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "source-tenant":
			explicit = true
		case "destination-tenant":
			// An explicit empty value must not fall back to the source.
			raw := f.Value.String()
			dst, err := tenant(raw)
			invalidDestination = err != nil || raw != dst.String()
		case "map-stream-id", "source", "destination", "start", "end", "timeout", "json":
		default:
			invalid = true
		}
	})
	if invalid {
		return errors.New("-map-stream-id only accepts -source, -destination, -source-tenant, -destination-tenant, -start, -end, -timeout and -json")
	}
	t, err := tenant(rawTenant)
	if !explicit || err != nil || rawTenant != t.String() {
		return errors.New("-map-stream-id requires an explicit canonical -source-tenant account:project")
	}
	if invalidDestination {
		return errors.New("-map-stream-id requires a canonical account:project when -destination-tenant is supplied")
	}
	seen := make(map[string]bool)
	for _, id := range o.streamIDs {
		if !validStreamID(id, t) || seen[id] {
			return errors.New("expected distinct 48-digit hexadecimal stream IDs for the source tenant")
		}
		seen[id] = true
	}
	return nil
}

// Only the public tenant prefix and wire format are checked. The opaque
// suffix always comes from the operator or the corresponding database.
func validStreamID(id string, t logdata.Tenant) bool {
	if len(id) != logdata.StreamIDLen || !strings.HasPrefix(id, fmt.Sprintf("%08x%08x", t.Account, t.Project)) {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil && strings.ToLower(id) == id
}

func validateStreamWindow(c options) error {
	if c.Timeout < time.Millisecond || c.Timeout > 5*time.Minute {
		return errors.New("stream lookup timeout must be 1ms to 5m")
	}
	if c.Start.UnixNano() <= 0 || !time.Unix(0, c.Start.UnixNano()).Equal(c.Start) ||
		!c.Start.Before(c.End) || c.End.After(time.Now()) || c.End.Sub(c.Start) > 31*24*time.Hour {
		return errors.New("expected a closed historical interval after the Unix epoch of at most 31 days")
	}
	return nil
}

// One mandatory aggregate row even on a miss. A clipped stream ending
// after the first group must never look like a unique mapping.
const streamStats = " | stats count() as n, count(_stream) as nl, count(_stream_id) as ni," +
	" count_uniq(_stream) as streams, count_uniq(_stream_id) as ids," +
	" any(_stream) as labels, any(_stream_id) as id, min(_time) as first, max(_time) as last"

type streamEvidence struct {
	id, labels, first, last string
	canonical, selector     string
	rows, ids, streams      uint64
}

var errStreamEvidence = errors.New("invalid or inconsistent stream evidence")

func (r *streamReader) parseStreamEvidence(row map[string]string) (streamEvidence, error) {
	var e streamEvidence
	for key, to := range map[string]*uint64{"n": &e.rows, "streams": &e.streams, "ids": &e.ids} {
		n, err := strconv.ParseUint(row[key], 10, 64)
		if err != nil || row[key] != strconv.FormatUint(n, 10) {
			return e, errStreamEvidence
		}
		*to = n
	}
	if row["nl"] != row["n"] || row["ni"] != row["n"] || e.ids > e.rows || e.streams > e.rows {
		return e, errStreamEvidence
	}
	if e.rows == 0 {
		if len(row) != 5 {
			return e, errStreamEvidence
		}
		return e, nil
	}
	e.id, e.labels, e.first, e.last = row["id"], row["labels"], row["first"], row["last"]
	first, err1 := timestamp(e.first)
	last, err2 := timestamp(e.last)
	if len(row) != 9 || e.ids == 0 || e.streams == 0 || !validStreamID(e.id, r.tenant) ||
		err1 != nil || err2 != nil || first.Before(r.start) || last.Before(first) || !last.Before(r.end) ||
		e.rows == 1 && !first.Equal(last) {
		return e, errStreamEvidence
	}
	var err error
	e.canonical, e.selector, err = streamLabels(e.labels)
	return e, err
}

// A selector alone includes supersets. Restrict the scan by the actual
// labels, then compare a copy of the entire serialized _stream as a literal.
// Never splice a server-supplied label name, value or selector into LogsQL.
func streamLabels(raw string) (canonical, selector string, err error) {
	if len(raw) > 16<<10 {
		return "", "", errStreamEvidence
	}
	labels, err := logdata.ParseStream(raw)
	if err != nil {
		return "", "", errStreamEvidence
	}
	keys := slices.Sorted(maps.Keys(labels))
	terms := make([]string, 0, len(keys))
	for _, k := range keys {
		v := labels[k]
		if v == "" || !utf8.ValidString(k) || !utf8.ValidString(v) || strings.ContainsRune(k, utf8.RuneError) || strings.ContainsRune(v, utf8.RuneError) {
			return "", "", errStreamEvidence
		}
		terms = append(terms, strconv.Quote(k)+"="+strconv.Quote(v))
	}
	selector = "*"
	if len(terms) != 0 {
		selector = "{" + strings.Join(terms, ",") + "}"
	}
	return logdata.Stream(labels, keys), selector, nil
}

func (e streamEvidence) filter(labels string) string {
	// Discard any similarly named ordinary field before creating the copy.
	return e.selector + " | fields _time,_stream,_stream_id | copy _stream as ovlabels | filter ovlabels:=" + strconv.Quote(labels)
}

type streamMapping struct {
	Type        string `json:"type"`
	Source      string `json:"source_id"`
	Status      string `json:"status"`
	Destination string `json:"destination_id,omitempty"`
}

func lookupStream(ctx context.Context, src, dst *streamReader, id string) (streamMapping, error) {
	result := streamMapping{Type: "stream", Source: id, Status: "ambiguous"}
	a, err := src.query(ctx, "_stream_id:"+id)
	if err != nil {
		return result, fmt.Errorf("source ID lookup: %w", err)
	}
	if a.rows == 0 {
		result.Status = "source_not_found"
		return result, nil
	}
	if a.ids != 1 || a.id != id {
		return result, errStreamEvidence
	}
	if a.streams != 1 {
		return result, nil
	}
	b, err := src.query(ctx, a.filter(a.labels))
	if err != nil {
		return result, fmt.Errorf("source label lookup: %w", err)
	}
	if b.streams != 1 || b.labels != a.labels {
		return result, errStreamEvidence
	}
	if b.ids != 1 {
		return result, nil
	}
	if b != a {
		return result, errStreamEvidence
	}
	d, err := dst.query(ctx, a.filter(a.canonical))
	if err != nil {
		return result, fmt.Errorf("destination label lookup: %w", err)
	}
	if d.rows == 0 {
		result.Status = "destination_not_found"
		return result, nil
	}
	// Compare decoded sets too, independently of the server's filter.
	if d.streams != 1 || d.canonical != a.canonical {
		return result, errStreamEvidence
	}
	if d.ids != 1 {
		return result, nil
	}
	back, err := dst.query(ctx, "_stream_id:"+d.id)
	if err != nil {
		return result, fmt.Errorf("destination ID lookup: %w", err)
	}
	if back.id != d.id || back.ids != 1 {
		return result, errStreamEvidence
	}
	if back.streams != 1 {
		return result, nil
	}
	if back != d {
		return result, errStreamEvidence
	}
	result.Status, result.Destination = "mapped", d.id
	return result, nil
}

func streamMappings(ctx context.Context, c options, get func(string) string) ([]streamMapping, error) {
	src, err := newStreamReader(c, false, get)
	if err != nil {
		return nil, fmt.Errorf("source: %w", err)
	}
	defer src.client.CloseIdleConnections()
	dst, err := newStreamReader(c, true, get)
	if err != nil {
		return nil, fmt.Errorf("destination: %w", err)
	}
	defer dst.client.CloseIdleConnections()
	if strings.EqualFold(src.origin, dst.origin) {
		return nil, errors.New("choose distinct stream lookup servers")
	}
	var results []streamMapping
	seen := make(map[string]bool)
	for i, id := range c.streamIDs {
		r, err := lookupStream(ctx, src, dst, id)
		if err != nil {
			return nil, fmt.Errorf("lookup %d: %w", i+1, err)
		}
		if r.Destination != "" {
			if seen[r.Destination] {
				return nil, errStreamEvidence
			}
			seen[r.Destination] = true
		}
		results = append(results, r)
	}
	return results, ctx.Err()
}

func runStreamMap(ctx context.Context, c options, get func(string) string, out, diag io.Writer) int {
	results, err := streamMappings(ctx, c, get)
	enc := json.NewEncoder(out)
	mapped := 0
	var writeErr error
	if err == nil {
		for _, r := range results {
			if r.Status == "mapped" {
				mapped++
			}
			if c.json {
				writeErr = enc.Encode(r)
			} else {
				suffix := ""
				if r.Destination != "" {
					suffix = " destination_id=" + r.Destination
				}
				_, writeErr = fmt.Fprintf(out, "source_id=%s status=%s%s\n", r.Source, r.Status, suffix)
			}
			if writeErr != nil {
				fmt.Fprintln(diag, "ovmigrate: cannot write stream mapping")
				return 1
			}
		}
	}
	if c.json {
		writeErr = enc.Encode(struct {
			Type      string `json:"type"`
			Mode      string `json:"mode"`
			Complete  bool   `json:"complete"`
			Requested int    `json:"requested"`
			Mapped    int    `json:"mapped"`
		}{"summary", "stream-map", err == nil, len(c.streamIDs), mapped})
	} else {
		_, writeErr = fmt.Fprintf(out, "stream-map complete=%t requested=%d mapped=%d\n", err == nil, len(c.streamIDs), mapped)
	}
	if err != nil {
		fmt.Fprintln(diag, "ovmigrate:", err)
		return 1
	}
	if writeErr != nil {
		fmt.Fprintln(diag, "ovmigrate: cannot write stream mapping summary")
		return 1
	}
	if mapped != len(c.streamIDs) {
		return 2
	}
	return 0
}
