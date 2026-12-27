package ingest

import (
	"bytes"
	"container/list"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// SplunkACK keeps a bounded, process-local set of unclaimed HEC receipts.
// A reservation covers the entire request, including all intermediate writes.
// Only committed receipts appear in ready. Polling consumes a receipt once.
type SplunkACK struct {
	write Sink
	limit int
	ttl   time.Duration
	now   func() time.Time

	mu       sync.Mutex
	next     uint64
	inFlight int
	ready    map[uint64]*list.Element
	expiry   list.List // Oldest commit first. All receipts have the same lifetime.
}

type ackOwner struct {
	tenant     logdata.Tenant
	channel    [16]byte
	credential [sha256.Size]byte
}

type hecReceipt struct {
	id      uint64
	owner   ackOwner
	expires time.Time
}

// NewSplunkACK enables HEC acknowledgements only with an explicit strict sink.
// That sink must synchronously commit every row or return an error, including
// for retention drops. A relay or a best-effort writer cannot meet this contract.
func NewSplunkACK(write Sink, maxPending int, ttl time.Duration) (*SplunkACK, error) {
	if write == nil {
		return nil, errors.New("Splunk acknowledgements require a strict storage sink")
	}
	if maxPending == 0 {
		maxPending = 100_000
	}
	if ttl == 0 {
		ttl = 10 * time.Minute
	}
	if maxPending < 1 || maxPending > 1_000_000 || ttl < 0 {
		return nil, errors.New("invalid Splunk acknowledgement capacity or lifetime")
	}
	// A new process starts in a random part of the exact JSON integer range,
	// so an old client's in-flight IDs do not simply restart at zero.
	var seed [8]byte
	rand.Read(seed[:])
	return &SplunkACK{
		write: write, limit: maxPending, ttl: ttl, now: time.Now,
		next:  binary.BigEndian.Uint64(seed[:]) & ((1 << 52) - 1),
		ready: make(map[uint64]*list.Element),
	}, nil
}

func (a *SplunkACK) expire() {
	now := a.now()
	for e := a.expiry.Front(); e != nil; e = a.expiry.Front() {
		receipt := e.Value.(hecReceipt)
		if now.Before(receipt.expires) {
			break
		}
		delete(a.ready, receipt.id)
		a.expiry.Remove(e)
	}
}

func (a *SplunkACK) reserve() (uint64, bool) {
	if a.write == nil {
		return 0, false // An uninitialized receiver must never use the normal sink.
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.expire()
	if a.inFlight+len(a.ready) >= a.limit || a.next >= (1<<53)-1 {
		return 0, false
	}
	a.inFlight++
	a.next++
	return a.next, true
}

func (a *SplunkACK) finish(id uint64, owner ackOwner, committed bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.inFlight--
	if committed {
		a.ready[id] = a.expiry.PushBack(hecReceipt{id, owner, a.now().Add(a.ttl)})
	}
}

func (a *SplunkACK) claim(owner ackOwner, ids []uint64) map[uint64]bool {
	result := make(map[uint64]bool, len(ids))
	if a.write == nil {
		return result
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.expire()
	for _, id := range ids {
		if _, seen := result[id]; seen {
			continue
		}
		e := a.ready[id]
		match := e != nil && e.Value.(hecReceipt).owner == owner
		if match {
			delete(a.ready, id)
			a.expiry.Remove(e)
		}
		result[id] = match
	}
	return result
}

func hecError(w http.ResponseWriter, status, code int, text string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `{"text":%q,"code":%d}`, text, code)
}

func (b *Batch) ackOwner(w http.ResponseWriter, r *http.Request) (ackOwner, bool) {
	q := r.URL.Query()
	headers, params := r.Header.Values("X-Splunk-Request-Channel"), q["channel"]
	if len(headers)+len(params) > 1 {
		hecError(w, 400, 11, "Invalid data channel")
		return ackOwner{}, false
	}
	channel := r.Header.Get("X-Splunk-Request-Channel")
	if len(params) == 1 {
		channel = params[0]
	}
	if channel == "" {
		hecError(w, 400, 10, "Data channel is missing")
		return ackOwner{}, false
	}
	var owner ackOwner
	if !parseHECGUID(channel, &owner.channel) {
		hecError(w, 400, 11, "Invalid data channel")
		return ackOwner{}, false
	}
	owner.tenant = b.Tenant
	// The normal access middleware authenticates both routes. Bind receipts
	// to that request's credentials as well as the effective tenant and GUID,
	// without retaining any credential text or headers in the receipt table.
	owner.credential = sha256.Sum256([]byte(r.Header.Get("Authorization") + "\x00" + r.Header.Get("DD-API-KEY") + "\x00" + q.Get("authKey")))
	return owner, true
}

func parseHECGUID(s string, out *[16]byte) bool {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' || strings.Count(s, "-") != 4 {
		return false
	}
	n, err := hex.Decode(out[:], []byte(strings.ReplaceAll(s, "-", "")))
	return err == nil && n == len(out)
}

func (s *Server) splunkPoll(b *Batch, w http.ResponseWriter, r *http.Request) error {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		w.WriteHeader(http.StatusMethodNotAllowed)
		return nil
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	s.splunkDefaults(b, r)
	owner, ok := b.ackOwner(w, r)
	if !ok {
		return nil
	}
	limit := min(b.RequestLimit(), int64(64<<10))
	if s.SplunkMaxRequestSize > 0 {
		limit = min(limit, s.SplunkMaxRequestSize)
	}
	data, err := jsonEnvelope(b, r.Body, limit)
	if err != nil {
		return err
	}
	ids := parseHECPoll(data)
	if len(ids) == 0 || b.Options.Debug {
		hecError(w, 400, 6, "Invalid data format")
		return nil
	}
	// Parse the entire query before claiming any IDs. A malformed suffix
	// must not accidentally consume an otherwise valid receipt.
	acks := s.SplunkACK.claim(owner, ids)
	return json.NewEncoder(w).Encode(struct {
		Acks map[uint64]bool `json:"acks"`
	}{acks})
}

func parseHECPoll(data []byte) []uint64 {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	take := func(expected any) bool {
		tok, err := d.Token()
		return err == nil && tok == expected
	}
	if !take(json.Delim('{')) || !take("acks") || !take(json.Delim('[')) {
		return nil
	}
	var ids []uint64
	for d.More() {
		if len(ids) == 1024 {
			return nil
		}
		tok, err := d.Token()
		n, ok := tok.(json.Number)
		if err != nil || !ok {
			return nil
		}
		id, err := strconv.ParseUint(string(n), 10, 64)
		if err != nil {
			return nil
		}
		ids = append(ids, id)
	}
	if !take(json.Delim(']')) || !take(json.Delim('}')) {
		return nil
	}
	if _, err := d.Token(); err != io.EOF {
		return nil
	}
	return ids
}
