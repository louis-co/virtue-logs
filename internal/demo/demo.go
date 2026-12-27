// Package demo generates a repeatable incident for an isolated, opt-in
// workspace. It never receives a handle to the user's storage.
package demo

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/store"
)

type Workspace struct {
	mu     sync.Mutex
	db     *store.DB
	dir    string
	cancel context.CancelFunc
	last   time.Time
	done   chan struct{}
}

func (w *Workspace) Open() (*store.DB, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.last = time.Now()
	if w.db != nil {
		return w.db, nil
	}
	path, err := os.MkdirTemp("", "open-vlogs-sample-")
	if err != nil {
		return nil, err
	}
	db, err := store.Open(path, store.Options{Retention: 24 * time.Hour, FlushInterval: time.Minute})
	if err != nil {
		_ = os.RemoveAll(path)
		return nil, err
	}
	s := &ingest.Server{Write: db.Write}
	ctx, cancel := context.WithCancel(context.Background())
	if err = Seed(ctx, s, w.last); err != nil {
		cancel()
		_ = db.Close()
		_ = os.RemoveAll(path)
		return nil, err
	}
	w.db, w.dir, w.cancel, w.done = db, path, cancel, make(chan struct{})
	go w.live(ctx, s)
	return db, nil
}
func (w *Workspace) live(ctx context.Context, s *ingest.Server) {
	defer close(w.done)
	timer := time.NewTicker(3 * time.Second)
	defer timer.Stop()
	rng := rand.New(rand.NewPCG(1729, 127))
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			w.mu.Lock()
			active := time.Since(w.last) < 3*time.Minute
			w.mu.Unlock()
			if !active {
				continue
			}
			b := batch(ctx, s)
			for i := range 4 {
				_ = b.Add(event(rng, now.Add(-time.Duration(4-i)*time.Millisecond), rng.IntN(len(services)), .08, uint64(now.UnixNano())+uint64(i/2)))
			}
			_ = b.Flush()
		}
	}
}
func (w *Workspace) Close() error {
	w.mu.Lock()
	if w.db == nil {
		w.mu.Unlock()
		return nil
	}
	w.cancel()
	db, done, path := w.db, w.done, w.dir
	w.mu.Unlock()
	<-done
	if err := db.Close(); err != nil {
		return err
	}
	return os.RemoveAll(path)
}

var services = []string{"api-gateway", "checkout", "payments", "inventory", "auth", "worker", "catalog", "edge-proxy"}
var regions = []string{"eu-west-1", "us-east-1", "eu-central-1"}
var routes = []string{"/v1/orders", "/v1/cart", "/v1/payments", "/v1/items", "/v1/session", "/jobs/sync", "/v1/products", "/static/assets"}
var success = []string{
	"GET /v1/orders/%d completed in %d ms",
	"Order %d confirmed · transaction committed in %d ms",
	"Payment authorized for invoice %d in %d ms",
	"Reserved SKU-%d · warehouse response %d ms",
	"Issued session for user %d · token exchange %d ms",
	"Indexed batch %d in %d ms",
	"Cache hit for product %d · served in %d ms",
	"GET /static/%d.webp 200 · upstream %d ms",
}
var failures = []string{
	"Upstream returned 502 while fetching order %d",
	"Could not confirm order %d · payment service unavailable",
	"Connection to acquirer timed out for invoice %d",
	"Stock reservation failed for SKU-%d",
	"Session expired for user %d",
	"Failed to index batch %d · database connection reset",
	"Cache refresh failed for product %d",
	"Origin returned 503 for asset %d",
}
var warnings = []string{
	"Request %d exceeded latency budget · retrying upstream",
	"Retrying payment for order %d · attempt 2 of 3",
	"Connection pool saturated · queued invoice %d",
	"Low stock threshold reached for SKU-%d",
	"Rate limit approaching for user %d",
	"Retry queue growing · delayed batch %d",
	"Serving stale cache entry for product %d",
	"Slow response from origin for asset %d",
}

func batch(ctx context.Context, s *ingest.Server) *ingest.Batch {
	return s.NewBatch(ctx, "sample", logdata.Tenant{}, ingest.Options{StreamFields: []string{"service", "region", "host"}})
}
func event(rng *rand.Rand, ts time.Time, index int, incident float64, id uint64) ingest.Record {
	service := services[index]
	region := regions[rng.IntN(len(regions))]
	latency := 6 + rng.IntN(70) + rng.IntN(60)
	status := "200"
	level := "info"
	number := 10000 + int(id%90000)
	x := rng.Float64()
	impact := incident
	if index > 2 {
		impact *= .07
	}
	var message string
	switch {
	case x < .023+impact*.39:
		level = "error"
		status = "503"
		latency += 700 + rng.IntN(3600)
		message = fmt.Sprintf(failures[index], number)
	case x < .095+impact*.72:
		level = "warn"
		status = "429"
		latency += 300 + rng.IntN(1300)
		message = fmt.Sprintf(warnings[index], number)
	case x > .909:
		level = "debug"
		message = fmt.Sprintf("Resolved %s to %s-%02d · connection reused", routes[index], service, rng.IntN(6)+1)
	default:
		message = fmt.Sprintf(success[index], number, latency)
	}
	return ingest.Record{Timestamp: ts.UnixNano(), Fields: map[string]string{
		"_msg": message, "service": service, "level": level, "host": fmt.Sprintf("%s-%02d", service, 1+rng.IntN(3)),
		"region": region, "env": "sample", "http.status": status, "route": routes[index], "duration_ms": strconv.Itoa(latency),
		"trace_id": fmt.Sprintf("%016x%016x", id*0x9e3779b97f4a7c15, id), "span_id": fmt.Sprintf("%016x", rng.Uint64()),
		"version": "v2." + strconv.Itoa(11+index) + ".3", "synthetic": "true",
	}}
}

// Seed exercises the production normalizer, WAL, compression and query paths.
func Seed(ctx context.Context, s *ingest.Server, now time.Time) error {
	rng := rand.New(rand.NewPCG(20, 26))
	b := batch(ctx, s)
	end := now.Truncate(time.Second)
	for minute := range 60 {
		x := float64(minute)
		peak := math.Exp(-math.Pow((x-41)/3.7, 2))
		other := math.Exp(-math.Pow((x-17)/4, 2))
		count := int(67+23*math.Sin(0.47*x)+peak*114+other*52) + rng.IntN(54)
		start := end.Add(time.Duration(minute-60) * time.Minute)
		for i := range count {
			service := rng.IntN(len(services))
			if peak > .25 && i%2 == 0 {
				service = rng.IntN(3)
			}
			t := start.Add(time.Duration(uint64(time.Minute)*uint64(i)/uint64(count)) + time.Duration(rng.IntN(90))*time.Millisecond)
			id := uint64((minute+1)*10000 + i/3 + 10000000)
			if err := b.Add(event(rng, t, service, peak, id)); err != nil {
				return err
			}
		}
	}
	return b.Flush()
}
