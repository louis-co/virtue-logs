package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"sync"
	"time"
)

const (
	nodeCount       = 125
	appsPerNode     = 40
	totalStreams    = nodeCount * appsPerNode // 5,000 streams
	fieldsPerRow    = 34
	insertPath      = "/insert/jsonline?_msg_field=message&_stream_fields=host,app&_time_field=timestamp"
	queryPath       = "/select/logsql/query"
	queueDepthLimit = 3 // bounded pre-encoded batches per writer
)

var (
	services = [...]string{
		"checkout", "billing", "catalog", "gateway", "search",
		"inventory", "fulfilment", "orders", "worker", "profiles",
	}
	tiers      = [...]string{"api", "web", "jobs", "sync"}
	namespaces = [...]string{
		"ns-commerce", "ns-payments", "ns-search", "ns-edge",
		"ns-fulfil", "ns-core", "ns-data", "ns-platform",
	}
	clusters     = [...]string{"prod-mesh-01", "prod-mesh-02", "prod-mesh-03"}
	regions      = [...]string{"us-east-1", "us-west-2", "eu-central-1"}
	zones        = [...]string{"a", "b", "c"}
	environments = [...]string{"production", "staging"}
	teams        = [...]string{"checkout", "payments", "discovery", "platform"}
	methods      = [...]string{"GET", "GET", "GET", "POST", "POST", "PUT", "PATCH", "DELETE"}
	routeActions = [...]string{"fetch", "submit", "verify", "commit", "refresh", "status", "list", "dispatch"}
	upstreams    = [...]string{"ledger-svc", "auth-edge", "cache-ring", "search-idx", "stock-db", "notify-bus"}
)

type streamMeta struct {
	host       string
	app        string
	cluster    string
	namespace  string
	pod        string
	container  string
	restarts   int
	imageName  string
	imageTag   string
	region     string
	zone       string
	env        string
	svcVersion string
	team       string
	queue      string
	service    string
}

// workloadSpec defines a deterministic structured Kubernetes log corpus and its
// exact ground truth without retaining the encoded corpus in RAM or on disk.
type workloadSpec struct {
	corpus        *corpus
	rows          int
	batchSize     int
	numBatches    int
	seed          uint64
	start         time.Time
	step          time.Duration
	interval      time.Duration
	intervalLabel string
	streams       [totalStreams]streamMeta
	perm          [totalStreams]uint16
}

type intervalTruth struct {
	Bucket time.Time
	Count  int64
	MinSeq int64
	MaxSeq int64
	SumSeq int64
}

type groundTruth struct {
	TotalRows     int64
	StreamCount   int64
	IntervalLabel string
	Intervals     []intervalTruth
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func chooseInterval(span time.Duration) (time.Duration, string) {
	switch {
	case span >= 20*time.Minute:
		return 5 * time.Minute, "5m"
	case span >= 2*time.Minute:
		return time.Minute, "1m"
	case span >= 20*time.Second:
		return 10 * time.Second, "10s"
	default:
		return time.Second, "1s"
	}
}

func newWorkload(cfg config) *workloadSpec {
	w := &workloadSpec{
		rows:       cfg.Rows,
		batchSize:  cfg.Batch,
		numBatches: (cfg.Rows + cfg.Batch - 1) / cfg.Batch,
		seed:       cfg.Seed,
		start:      cfg.Start.UTC(),
		step:       cfg.Step,
	}
	span := time.Duration(cfg.Rows-1) * cfg.Step
	w.interval, w.intervalLabel = chooseInterval(span)

	for h := range nodeCount {
		host := fmt.Sprintf("k8s-node-%03d", h)
		cluster := clusters[h%len(clusters)]
		region := regions[h%len(regions)]
		zone := region + zones[(h/len(regions))%len(zones)]
		env := environments[0]
		if h%5 == 0 {
			env = environments[1]
		}
		for a := range appsPerNode {
			idx := h*appsPerNode + a
			svc := services[a%len(services)]
			app := svc + "-" + tiers[a/len(services)]
			podHash := splitmix64(cfg.Seed ^ uint64(idx+1))
			w.streams[idx] = streamMeta{
				host:       host,
				app:        app,
				cluster:    cluster,
				namespace:  namespaces[a%len(namespaces)],
				pod:        fmt.Sprintf("%s-%03d-%04x", app, h, podHash&0xffff),
				container:  svc,
				restarts:   (h + a) % 5,
				imageName:  "reg.invalid/k8s/" + app,
				imageTag:   fmt.Sprintf("v2.%d.%d", a%12, (a+h)%6),
				region:     region,
				zone:       zone,
				env:        env,
				svcVersion: fmt.Sprintf("3.%d.%d", a%10, a%8),
				team:       teams[a%len(teams)],
				queue:      fmt.Sprintf("q-%s-%d", svc, a%4),
				service:    svc,
			}
			w.perm[idx] = uint16(idx)
		}
	}
	// Seeded Fisher-Yates shuffle over the 5,000 streams.
	state := cfg.Seed ^ 0x517cc1b727220a95
	for i := totalStreams - 1; i > 0; i-- {
		state = splitmix64(state)
		j := int(state % uint64(i+1))
		w.perm[i], w.perm[j] = w.perm[j], w.perm[i]
	}
	return w
}

func (w *workloadSpec) batchRange(batchIdx int) (startSeq, count int) {
	startSeq = batchIdx * w.batchSize
	count = min(w.batchSize, w.rows-startSeq)
	return startSeq, count
}

func (w *workloadSpec) streamIndex(seq int) int {
	epoch := seq / totalStreams
	pos := seq % totalStreams
	shift := int(splitmix64(w.seed^uint64(epoch+1)*0x9e3779b97f4a7c15) % totalStreams)
	return int(w.perm[(pos+shift)%totalStreams])
}

func (w *workloadSpec) timestamp(seq int) time.Time {
	return w.start.Add(time.Duration(seq) * w.step)
}

func (w *workloadSpec) truth() groundTruth {
	n := int64(w.rows)
	gt := groundTruth{
		TotalRows:     n,
		StreamCount:   int64(min(w.rows, totalStreams)),
		IntervalLabel: w.intervalLabel,
	}
	// Compute exact contiguous sequence ranges per time interval bucket in O(intervals).
	for seq := 0; seq < w.rows; {
		ts := w.timestamp(seq)
		bucket := ts.Truncate(w.interval)
		nextBucket := bucket.Add(w.interval)
		rem := nextBucket.Sub(ts)
		// Number of rows starting at seq whose timestamps are strictly < nextBucket.
		steps := int((rem - 1) / w.step)
		hi := min(w.rows-1, seq+steps)
		lo64, hi64 := int64(seq), int64(hi)
		cnt := hi64 - lo64 + 1
		gt.Intervals = append(gt.Intervals, intervalTruth{
			Bucket: bucket,
			Count:  cnt,
			MinSeq: lo64,
			MaxSeq: hi64,
			SumSeq: cnt * (lo64 + hi64) / 2,
		})
		seq = hi + 1
	}
	return gt
}

type generatedRow struct {
	timestamp  string
	message    string
	seq        int
	level      string
	severity   int
	stream     *streamMeta
	requestID  string
	traceID    string
	spanID     string
	sessionID  string
	accountID  int
	method     string
	statusCode int
	route      string
	respBytes  int
	clientIP   string
	durationMS int
	workerSlot int
}

func hexDigits(dst []byte, v uint64, n int) []byte {
	const hexChars = "0123456789abcdef"
	for i := n - 1; i >= 0; i-- {
		dst = append(dst, hexChars[(v>>(4*i))&0xf])
	}
	return dst
}

func (w *workloadSpec) buildRow(seq int) generatedRow {
	h1 := splitmix64(w.seed ^ uint64(seq) ^ 0x243f6a8885a308d3)
	h2 := splitmix64(h1 ^ 0x13198a2e03707344)
	sm := &w.streams[w.streamIndex(seq)]
	ts := w.timestamp(seq).Format(time.RFC3339Nano)

	var level string
	var severity int
	var statusCode int
	roll := h1 % 100
	switch {
	case roll < 7:
		level, severity = "error", 17
		switch (h1 >> 8) % 3 {
		case 0:
			statusCode = 500
		case 1:
			statusCode = 502
		default:
			statusCode = 503
		}
	case roll < 19:
		level, severity = "warn", 13
		switch (h1 >> 8) % 3 {
		case 0:
			statusCode = 429
		case 1:
			statusCode = 404
		default:
			statusCode = 400
		}
	case roll < 22:
		level, severity = "debug", 5
		statusCode = 200
	default:
		level, severity = "info", 9
		switch (h1 >> 8) % 4 {
		case 0:
			statusCode = 201
		case 1:
			statusCode = 204
		default:
			statusCode = 200
		}
	}

	accountID := 100000 + int((h1>>12)%250000)
	method := methods[(h1>>20)%uint64(len(methods))]
	action := routeActions[(h1>>24)%uint64(len(routeActions))]
	route := "/api/v2/" + sm.service + "/:id/" + action
	respBytes := 128 + int((h1>>28)%65408)
	durationMS := 1 + int((h2>>4)%4000)
	workerSlot := int((h2 >> 18) & 63)
	upstream := upstreams[(h2>>24)%uint64(len(upstreams))]

	var ipPrefix string
	if (h2>>30)&1 == 0 {
		ipPrefix = "198.51.100."
	} else {
		ipPrefix = "203.0.113."
	}
	clientIP := ipPrefix + strconv.Itoa(1+int((h2>>32)%254))

	var msg string
	variant := (h2 >> 40) % 4
	switch level {
	case "error":
		switch variant {
		case 0:
			msg = fmt.Sprintf("upstream %s deadline exceeded on %s for account %d after %dms attempt %d", upstream, route, accountID, durationMS, 1+int(h2%3))
		case 1:
			msg = fmt.Sprintf("circuit breaker open calling %s from %s status %d account %d", upstream, sm.app, statusCode, accountID)
		case 2:
			msg = fmt.Sprintf("failed writing shard batch in %s queue %s for account %d err=io_timeout", sm.app, sm.queue, accountID)
		default:
			msg = fmt.Sprintf("rejected request %s %s status %d from %s backend %s unhealthy", method, route, statusCode, clientIP, upstream)
		}
	case "warn":
		switch variant {
		case 0:
			msg = fmt.Sprintf("rate limiter throttled account %d on %s status %d slot %d", accountID, route, statusCode, workerSlot)
		case 1:
			msg = fmt.Sprintf("slow response from %s took %dms bytes %d for account %d", upstream, durationMS, respBytes, accountID)
		case 2:
			msg = fmt.Sprintf("retry scheduled on queue %s for account %d after status %d", sm.queue, accountID, statusCode)
		default:
			msg = fmt.Sprintf("cache eviction pressure in %s pod %s latency %dms", sm.app, sm.pod, durationMS)
		}
	case "debug":
		msg = fmt.Sprintf("traced %s %s worker %d upstream %s bytes %d duration %dms", method, route, workerSlot, upstream, respBytes, durationMS)
	default:
		switch variant {
		case 0:
			msg = fmt.Sprintf("completed %s %s status %d bytes %d in %dms for account %d", method, route, statusCode, respBytes, durationMS, accountID)
		case 1:
			msg = fmt.Sprintf("dispatched job to %s from %s slot %d account %d duration %dms", sm.queue, sm.app, workerSlot, accountID, durationMS)
		case 2:
			msg = fmt.Sprintf("validated session token via %s for account %d client %s in %dms", upstream, accountID, clientIP, durationMS)
		default:
			msg = fmt.Sprintf("synchronized state snapshot for %s pod %s bytes %d in %dms", sm.service, sm.pod, respBytes, durationMS)
		}
	}

	var idBuf [64]byte
	reqID := string(append(append(append(idBuf[:0], "req-"...), hexDigits(nil, h1>>16, 8)...), '-')) + strconv.Itoa(seq)
	traceBytes := make([]byte, 0, 32)
	traceBytes = hexDigits(traceBytes, h1, 16)
	traceBytes = hexDigits(traceBytes, h2, 16)
	spanBytes := hexDigits(make([]byte, 0, 16), h2^uint64(seq), 16)
	sessBytes := append([]byte("sess-"), hexDigits(nil, h1^h2, 12)...)

	return generatedRow{
		timestamp:  ts,
		message:    msg,
		seq:        seq,
		level:      level,
		severity:   severity,
		stream:     sm,
		requestID:  reqID,
		traceID:    string(traceBytes),
		spanID:     string(spanBytes),
		sessionID:  string(sessBytes),
		accountID:  accountID,
		method:     method,
		statusCode: statusCode,
		route:      route,
		respBytes:  respBytes,
		clientIP:   clientIP,
		durationMS: durationMS,
		workerSlot: workerSlot,
	}
}

func (r generatedRow) expectedFields() map[string]string {
	return map[string]string{
		"_time":               r.timestamp,
		"_msg":                r.message,
		"_stream":             `{app="` + r.stream.app + `",host="` + r.stream.host + `"}`,
		"seq":                 strconv.Itoa(r.seq),
		"level":               r.level,
		"severity_num":        strconv.Itoa(r.severity),
		"host":                r.stream.host,
		"app":                 r.stream.app,
		"k8s.cluster":         r.stream.cluster,
		"k8s.namespace":       r.stream.namespace,
		"k8s.node":            r.stream.host,
		"k8s.pod":             r.stream.pod,
		"k8s.container":       r.stream.container,
		"k8s.restarts":        strconv.Itoa(r.stream.restarts),
		"image.name":          r.stream.imageName,
		"image.tag":           r.stream.imageTag,
		"cloud.region":        r.stream.region,
		"cloud.zone":          r.stream.zone,
		"env":                 r.stream.env,
		"os.type":             "linux",
		"service.version":     r.stream.svcVersion,
		"team":                r.stream.team,
		"queue":               r.stream.queue,
		"request_id":          r.requestID,
		"trace_id":            r.traceID,
		"span_id":             r.spanID,
		"session_id":          r.sessionID,
		"account_id":          strconv.Itoa(r.accountID),
		"http.method":         r.method,
		"http.status_code":    strconv.Itoa(r.statusCode),
		"http.route":          r.route,
		"http.response_bytes": strconv.Itoa(r.respBytes),
		"client.address":      r.clientIP,
		"duration_ms":         strconv.Itoa(r.durationMS),
		"worker_slot":         strconv.Itoa(r.workerSlot),
	}
}

// appendRow encodes one row directly to JSON without reflection. All strings
// are ASCII without quotes, backslashes, or control characters.
func (w *workloadSpec) appendRow(dst []byte, seq int) []byte {
	r := w.buildRow(seq)
	dst = append(dst, `{"timestamp":"`...)
	dst = append(dst, r.timestamp...)
	dst = append(dst, `","message":"`...)
	dst = append(dst, r.message...)
	dst = append(dst, `","seq":`...)
	dst = strconv.AppendInt(dst, int64(r.seq), 10)
	dst = append(dst, `,"level":"`...)
	dst = append(dst, r.level...)
	dst = append(dst, `","severity_num":`...)
	dst = strconv.AppendInt(dst, int64(r.severity), 10)
	dst = append(dst, `,"host":"`...)
	dst = append(dst, r.stream.host...)
	dst = append(dst, `","app":"`...)
	dst = append(dst, r.stream.app...)
	dst = append(dst, `","k8s.cluster":"`...)
	dst = append(dst, r.stream.cluster...)
	dst = append(dst, `","k8s.namespace":"`...)
	dst = append(dst, r.stream.namespace...)
	dst = append(dst, `","k8s.node":"`...)
	dst = append(dst, r.stream.host...)
	dst = append(dst, `","k8s.pod":"`...)
	dst = append(dst, r.stream.pod...)
	dst = append(dst, `","k8s.container":"`...)
	dst = append(dst, r.stream.container...)
	dst = append(dst, `","k8s.restarts":`...)
	dst = strconv.AppendInt(dst, int64(r.stream.restarts), 10)
	dst = append(dst, `,"image.name":"`...)
	dst = append(dst, r.stream.imageName...)
	dst = append(dst, `","image.tag":"`...)
	dst = append(dst, r.stream.imageTag...)
	dst = append(dst, `","cloud.region":"`...)
	dst = append(dst, r.stream.region...)
	dst = append(dst, `","cloud.zone":"`...)
	dst = append(dst, r.stream.zone...)
	dst = append(dst, `","env":"`...)
	dst = append(dst, r.stream.env...)
	dst = append(dst, `","os.type":"linux","service.version":"`...)
	dst = append(dst, r.stream.svcVersion...)
	dst = append(dst, `","team":"`...)
	dst = append(dst, r.stream.team...)
	dst = append(dst, `","queue":"`...)
	dst = append(dst, r.stream.queue...)
	dst = append(dst, `","request_id":"`...)
	dst = append(dst, r.requestID...)
	dst = append(dst, `","trace_id":"`...)
	dst = append(dst, r.traceID...)
	dst = append(dst, `","span_id":"`...)
	dst = append(dst, r.spanID...)
	dst = append(dst, `","session_id":"`...)
	dst = append(dst, r.sessionID...)
	dst = append(dst, `","account_id":`...)
	dst = strconv.AppendInt(dst, int64(r.accountID), 10)
	dst = append(dst, `,"http.method":"`...)
	dst = append(dst, r.method...)
	dst = append(dst, `","http.status_code":`...)
	dst = strconv.AppendInt(dst, int64(r.statusCode), 10)
	dst = append(dst, `,"http.route":"`...)
	dst = append(dst, r.route...)
	dst = append(dst, `","http.response_bytes":`...)
	dst = strconv.AppendInt(dst, int64(r.respBytes), 10)
	dst = append(dst, `,"client.address":"`...)
	dst = append(dst, r.clientIP...)
	dst = append(dst, `","duration_ms":`...)
	dst = strconv.AppendInt(dst, int64(r.durationMS), 10)
	dst = append(dst, `,"worker_slot":`...)
	dst = strconv.AppendInt(dst, int64(r.workerSlot), 10)
	dst = append(dst, "}\n"...)
	return dst
}

func (w *workloadSpec) encodeBatch(dst []byte, batchIdx int) ([]byte, int, int) {
	startSeq, count := w.batchRange(batchIdx)
	dst = dst[:0]
	for i := range count {
		dst = w.appendRow(dst, startSeq+i)
	}
	return dst, startSeq, count
}

type batchItem struct {
	err      error
	index    int
	startSeq int
	rows     int
	payload  []byte
}

func (w *workloadSpec) prepareBatch(buf []byte, i int) batchItem {
	item := batchItem{index: i}
	if w.corpus == nil {
		item.payload, item.startSeq, item.rows = w.encodeBatch(buf, i)
		return item
	}
	b := w.corpus.batches[i]
	item.startSeq, item.rows = w.batchRange(i)
	item.payload = buf[:b.size]
	item.err = w.corpus.readBatch(b, item.payload)
	return item
}

type batchDigest struct {
	bytes int
	sum   [32]byte
}

// batchStream generates pre-encoded batches asynchronously into small bounded
// per-writer channels and recycles buffers so the full corpus never lives in
// RAM or on disk.
type batchStream struct {
	queues       []chan batchItem
	recycles     []chan []byte
	digests      []batchDigest
	wg           sync.WaitGroup
	cancel       context.CancelFunc
	bufferBudget int64
}

func startBatchStream(parent context.Context, spec *workloadSpec, writers, depth int, producerDelay time.Duration) *batchStream {
	if depth < 1 {
		depth = 1
	}
	ctx, cancel := context.WithCancel(parent)
	bs := &batchStream{
		queues:   make([]chan batchItem, writers),
		recycles: make([]chan []byte, writers),
		digests:  make([]batchDigest, spec.numBatches),
		cancel:   cancel,
	}
	estBytes := spec.batchSize * maxRowBuffer
	slotsPerWriter := depth + 2
	if spec.corpus != nil {
		// One request in flight and one waiting. A file-backed replay
		// needs no extra scratch space for a concurrent generator.
		depth, slotsPerWriter = 1, 2
	}
	bs.bufferBudget = int64(writers) * int64(slotsPerWriter) * int64(estBytes)

	var prewarm sync.WaitGroup
	for w := range writers {
		q := make(chan batchItem, depth)
		r := make(chan []byte, slotsPerWriter)
		for range slotsPerWriter {
			r <- make([]byte, 0, estBytes)
		}
		bs.queues[w] = q
		bs.recycles[w] = r

		// Count how many batches this writer owns so we know how many to prewarm.
		owned := 0
		if w < spec.numBatches {
			owned = (spec.numBatches-1-w)/writers + 1
		}
		warmTarget := min(depth, owned)
		prewarm.Add(1)

		bs.wg.Add(1)
		go func(worker int, warm int) {
			defer bs.wg.Done()
			defer close(q)
			warmed := false
			markWarmed := func() {
				if !warmed {
					warmed = true
					prewarm.Done()
				}
			}
			defer markWarmed()
			if warm == 0 {
				markWarmed()
				return
			}
			produced := 0
			for batchIdx := worker; batchIdx < spec.numBatches; batchIdx += writers {
				if producerDelay > 0 && produced >= warm {
					timer := time.NewTimer(producerDelay)
					select {
					case <-ctx.Done():
						timer.Stop()
						return
					case <-timer.C:
					}
				}
				var buf []byte
				select {
				case <-ctx.Done():
					return
				case buf = <-r:
				}
				item := spec.prepareBatch(buf, batchIdx)
				sum := sha256.Sum256(item.payload)
				if spec.corpus != nil && item.err == nil && sum != spec.corpus.batches[batchIdx].sum {
					item.err = fmt.Errorf("upstream input changed at batch %d", batchIdx)
				}
				bs.digests[batchIdx] = batchDigest{
					bytes: len(item.payload),
					sum:   sum,
				}
				select {
				case <-ctx.Done():
					return
				case q <- item:
				}
				produced++
				if produced == warm {
					markWarmed()
				}
			}
		}(w, warmTarget)
	}
	prewarm.Wait()
	return bs
}

// next pulls the next prepared batch for worker, returning true for stalled if
// the bounded queue was empty and the writer had to wait for the generator.
func (bs *batchStream) next(ctx context.Context, worker int) (batchItem, bool, time.Duration, bool) {
	q := bs.queues[worker]
	select {
	case item, ok := <-q:
		return item, false, 0, ok
	default:
	}
	waitStart := time.Now()
	select {
	case <-ctx.Done():
		return batchItem{}, true, time.Since(waitStart), false
	case item, ok := <-q:
		if !ok {
			return batchItem{}, false, 0, false
		}
		return item, true, time.Since(waitStart), true
	}
}

func (bs *batchStream) recycle(worker int, buf []byte) {
	if buf == nil {
		return
	}
	select {
	case bs.recycles[worker] <- buf[:0]:
	default:
	}
}

func (bs *batchStream) close() {
	bs.cancel()
	bs.wg.Wait()
}

// fingerprint returns the deterministic ordered digest and total byte length
// across all batches produced. Must be called after close() when all batches ran.
func (bs *batchStream) fingerprint() (string, int64) {
	h := sha256.New()
	var totalBytes int64
	var hdr [16]byte
	for i, d := range bs.digests {
		totalBytes += int64(d.bytes)
		binary.LittleEndian.PutUint64(hdr[0:8], uint64(i))
		binary.LittleEndian.PutUint64(hdr[8:16], uint64(d.bytes))
		h.Write(hdr[:])
		h.Write(d.sum[:])
	}
	return hex.EncodeToString(h.Sum(nil)), totalBytes
}
