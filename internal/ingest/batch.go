// Package ingest translates sender protocols into a common immutable log model.
package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/admission"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

type Sink func(context.Context, logdata.Tenant, []logdata.Row) error

// Server is configured once, before listeners start. All transports, including
// non-HTTP listeners, use the same sink and normalization policy.
type Server struct {
	InternStringMaxLen                          int
	InternStringCacheExpireDuration             time.Duration
	InternStringDisableCache                    bool
	MaxConcurrent                               int
	MaxQueueDuration                            time.Duration
	gate                                        admission.Gate
	smallCommits                                chan struct{}
	NativeMaxRequestSize                        int64
	DatadogMaxRequestSize, SplunkMaxRequestSize int64
	SplunkTenant                                logdata.Tenant
	SplunkACK                                   *SplunkACK
	Write                                       Sink
	// WriteStrict must sync all supplied rows or return an error. An empty
	// batch probes this capability. A nil sink disables exact native writes.
	WriteStrict Sink
	// WritePacked optionally accepts normalized JSON Lines and OTLP batches. Write
	// remains required for other protocols and for the general decoder.
	WritePacked             func(context.Context, logdata.Tenant, *logdata.PackedRows) error
	Now                     func() time.Time
	MaxLineBytes, MaxFields int
	// DropExcessFields accepts but discards over-limit rows on selected HTTP
	// protocols. The zero value keeps the receiver's normal rejection behavior.
	DropExcessFields              bool
	MaxRequestBytes               int64
	DefaultMsg                    string
	Journal                       JournalConfig
	ElasticVersion                string
	DatadogOptions, SplunkOptions Options
	LokiDisableMessageParsing     bool
	LokiMessageFieldsPrefix       string
	LokiMaxRequestSize            int64
	OpenTelemetryConsistentPrefix bool
	OpenTelemetryMaxRequestSize   int64
	// RejectStreamConflict, when set, invalidates an exact relay check
	// before a sender's independent label can be overwritten by a field.
	// The hook receives no names, values or request metadata.
	RejectStreamConflict func()
	// ReportOTLPCollision is an optional synchronous preview hook. It receives
	// the normalized name of an overwritten attribute, never either value.
	ReportOTLPCollision func(name string)
	// Debug receives only rows explicitly submitted with debug=1.
	Debug                            func(logdata.Tenant, logdata.Row)
	counters                         sync.Map
	udpPackets, udpErrors, oversized atomic.Uint64
	droppedExcess                    atomic.Uint64
}

type counter struct {
	Ingested, Invalid, Debug, Failures, Requests, Bytes, DebugBytes atomic.Uint64
	flushCount, flushNanos                                          atomic.Uint64
	rejectedExcess                                                  atomic.Uint64
}

func (s *Server) TransportStats() (packets, packetErrors, oversized uint64) {
	return s.udpPackets.Load(), s.udpErrors.Load(), s.oversized.Load()
}

func (s *Server) FlushStats(protocol string) (count uint64, elapsed time.Duration) {
	if v, ok := s.counters.Load(protocol); ok {
		c := v.(*counter)
		return c.flushCount.Load(), time.Duration(c.flushNanos.Load())
	}
	return 0, 0
}

type Metrics struct{ Ingested, Invalid, Debug, Failures, Requests, Bytes, DebugBytes uint64 }

func (s *Server) Metrics() map[string]Metrics {
	m, _ := s.metrics(false)
	return m
}

// MetricsByReason separates field-limit drops from invalid records for the
// VictoriaLogs exposition. Metrics keeps the UI and agent rejection totals.
func (s *Server) MetricsByReason() (map[string]Metrics, uint64) {
	return s.metrics(true)
}

func (s *Server) metrics(split bool) (map[string]Metrics, uint64) {
	out := make(map[string]Metrics)
	excess := s.droppedExcess.Load()
	s.counters.Range(func(k, v any) bool {
		c := v.(*counter)
		invalid := c.Invalid.Load()
		if split {
			excess += c.rejectedExcess.Load()
		} else {
			invalid += c.rejectedExcess.Load()
		}
		out[k.(string)] = Metrics{c.Ingested.Load(), invalid, c.Debug.Load(), c.Failures.Load(), c.Requests.Load(), c.Bytes.Load(), c.DebugBytes.Load()}
		return true
	})
	return out, excess
}

type Options struct {
	MsgFields, TimeFields, StreamFields, IgnoreFields, DecolorizeFields []string
	ExtraFields                                                         map[string]string
	PreserveJSONKeys                                                    map[string]bool
	Debug                                                               bool
}

type Record struct {
	// StreamLabels keeps resource identity separate when record attributes shadow labels.
	StreamLabels map[string]string
	Fields       map[string]string
	Timestamp    int64
	StreamFields []string
	message      *senderMessage
}

// A protocol can select a particular occurrence before flattening. Defer
// moving it until after the input field count check. A shadowed value may
// become visible again, unless an extra field replaces the entire name.
type senderMessage struct {
	source, previous, text string
}

func (m *senderMessage) apply(fields, extras map[string]string) {
	if _, replaced := extras[m.source]; m.source != "" && !replaced {
		if m.previous == "" {
			delete(fields, m.source)
		} else {
			fields[m.source] = m.previous
		}
	}
	if _, replaced := extras["_msg"]; m.text != "" && !replaced {
		fields["_msg"] = m.text
	}
}

// DefaultLineBytes is the receiver's default limit including any delimiter.
const DefaultLineBytes = 256 << 10

func (s *Server) LineLimit() int {
	if s.MaxLineBytes <= 0 {
		return DefaultLineBytes
	}
	return min(s.MaxLineBytes, 2<<20)
}
func (s *Server) RequestLimit() int64 {
	if s.MaxRequestBytes <= 0 {
		return 64 << 20
	}
	return s.MaxRequestBytes
}
func (s *Server) Clock() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

type policyKey struct{}
type writePolicy struct {
	tenant logdata.Tenant
	fields map[string]string
}

// WithWritePolicy pins identity after protocol defaults have been resolved.
// The trusted dimensions must also overwrite a shadowed resource/stream
// label, not just the visible log field. Caller owns immutable fields.
func WithWritePolicy(ctx context.Context, t logdata.Tenant, fields map[string]string) context.Context {
	return context.WithValue(ctx, policyKey{}, &writePolicy{t, fields})
}

type rowPacker interface {
	Len() int
	Take() *logdata.PackedRows
}

type Batch struct {
	strictWrite       Sink // HEC receipts and exact native writes
	intern            *logdata.StringCache
	internTenant      logdata.Tenant
	internUntil       time.Time
	policy            *writePolicy
	afterCommit       func(http.ResponseWriter)
	Options           Options
	Tenant            logdata.Tenant
	server            *Server
	ctx               context.Context
	stats             *counter
	pending           []logdata.Row
	packer            rowPacker // packed rows are mutually exclusive with pending rows
	bytes             int
	failed            error
	received, skipped int
	invalidLines      uint64
	dropExcessFields  bool
	documentTime      bool
}

func (s *Server) NewBatch(ctx context.Context, protocol string, t logdata.Tenant, opts Options) *Batch {
	v, ok := s.counters.Load(protocol)
	if !ok {
		v, _ = s.counters.LoadOrStore(protocol, &counter{})
	}
	policy, _ := ctx.Value(policyKey{}).(*writePolicy)
	if policy != nil {
		t = policy.tenant
		opts.Debug = false
	}
	return &Batch{
		policy: policy, server: s, ctx: ctx, stats: v.(*counter), Tenant: t, Options: opts,
		documentTime: protocol == "jsonline" || protocol == "elasticsearch",
	}
}

func (b *Batch) Clock() time.Time    { return b.server.Clock() }
func (b *Batch) LineLimit() int      { return b.server.LineLimit() }
func (b *Batch) RequestLimit() int64 { return b.server.RequestLimit() }
func (b *Batch) WriteError() error   { return b.failed }

// Cache only subsequent rows in the same batch. The request owns the cache,
// including for transports that keep a batch open across several flushes.
func (b *Batch) stringCache() *logdata.StringCache {
	s := b.server
	if s == nil || s.InternStringDisableCache || b.received == 0 && len(b.pending) == 0 {
		return nil
	}
	now := time.Now()
	if b.intern != nil && b.internTenant == b.Tenant && now.Before(b.internUntil) {
		return b.intern
	}
	limit := s.InternStringMaxLen
	if limit == 0 {
		limit = 500
	}
	expiry := s.InternStringCacheExpireDuration
	if expiry == 0 {
		expiry = 6 * time.Minute
	}
	if limit < 0 || expiry < 0 {
		return nil
	}
	b.intern = logdata.NewStringCache(limit)
	b.internTenant = b.Tenant
	b.internUntil = now.Add(expiry)
	return b.intern
}

func (b *Batch) Fields(src []byte) (map[string]string, error) {
	return b.stringCache().FlattenJSON(src, b.Options.PreserveJSONKeys)
}
func (b *Batch) ReadAll(r io.Reader) ([]byte, error) {
	limit := b.RequestLimit()
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("decoded body exceeds %d bytes", limit)
	}
	return data, err
}

var ErrStreamConflict = errors.New("verified mirroring cannot preserve conflicting stream labels and event fields")

// Inspect independent label values before applying explicit stream field
// selectors or native v1 defaults. Otherwise both replicas could appear to
// match because the relay performed the same lossy rewrite on each copy.
func (b *Batch) checkStreamConflict(r Record) error {
	if b.server.RejectStreamConflict != nil && !b.Options.Debug {
		for name, v := range r.StreamLabels {
			if v != "" && r.Fields[name] != v {
				b.server.RejectStreamConflict()
				b.failed = ErrStreamConflict
				b.stats.Failures.Add(uint64(len(b.pending) + 1))
				return b.failed
			}
		}
	}
	return nil
}

var errTooManyFields = errors.New("too many fields in log entry")

func (b *Batch) Skip(reason error) {
	b.skipped++
	if errors.Is(reason, errTooManyFields) {
		b.stats.rejectedExcess.Add(1)
		return
	}
	b.stats.Invalid.Add(1)
	if errors.Is(reason, errJSONLineLimit) || errors.Is(reason, errSyslogLongLine) {
		b.server.oversized.Add(1)
	}
}

// Add takes ownership of r.Fields. A storage failure sticks to the batch, so
// even an adapter that continues past bad input cannot acknowledge a failed write.
func (b *Batch) Add(r Record) error {
	return b.add(r, nil)
}

// AddChecked runs check on the normalized row before admitting it to the
// batch. A failed check leaves earlier rows pending and the rejected row
// unaccounted. Callers must handle the rejection before advancing their input.
func (b *Batch) AddChecked(r Record, check func(logdata.Tenant, logdata.Row) error) error {
	return b.addChecked(r, nil, check)
}

// Only jsonLines passes measurements, immediately after decoding. Adapters
// merging external fields always use Add and revalidate the complete record.
func (b *Batch) add(r Record, measured *logdata.FieldStats) error {
	return b.addChecked(r, measured, nil)
}

func (b *Batch) addChecked(r Record, measured *logdata.FieldStats, check func(logdata.Tenant, logdata.Row) error) error {
	if b.failed != nil {
		return b.failed
	}
	if err := b.ctx.Err(); err != nil {
		b.failed = err
		return err
	}
	if b.policy != nil {
		b.Tenant = b.policy.tenant
		b.Options.Debug = false
	}
	if err := b.checkStreamConflict(r); err != nil {
		return err
	}
	row, size, err := b.normalize(r, measured)
	if err == errTooManyFields && b.dropExcessFields {
		// This is a parsed row, but it must never reach the sink. Keep the
		// response headers truthful about the skip even on HTTP success.
		b.skipped++
		b.server.droppedExcess.Add(1)
		b.stats.Ingested.Add(1)
		return nil
	}
	if err != nil {
		return err
	}
	if size > 2<<20 {
		return fmt.Errorf("log entry exceeds 2 MiB")
	}
	if b.Options.Debug {
		if b.server.Debug != nil {
			b.server.Debug(b.Tenant, row)
		}
		b.stats.Debug.Add(1)
		b.stats.DebugBytes.Add(uint64(size))
		return nil
	}
	if check != nil {
		if err := check(b.Tenant, row); err != nil {
			return err
		}
	}
	// If only this later row requires maps, materialize earlier packed
	// rows too. Preserve ordering and the original write boundary, even
	// when the sink fails. Packing can resume after the next flush.
	if b.packer != nil && b.packer.Len() > 0 {
		b.pending = b.packer.Take().Expand(b.Tenant)
	}
	b.pending = append(b.pending, row)
	return b.accountRow(size, len(b.pending))
}

func (b *Batch) accountRow(size, count int) error {
	b.bytes += size
	if count >= 1024 || b.bytes >= 4<<20 {
		return b.Flush()
	}
	return nil
}

func (b *Batch) Flush() error {
	count := len(b.pending)
	if count == 0 && b.packer != nil {
		count = b.packer.Len()
	}
	if b.failed != nil || count == 0 {
		return b.failed
	}
	start := time.Now()
	write := b.server.Write
	if b.strictWrite != nil {
		write = b.strictWrite
	}
	if err := b.ctx.Err(); err != nil {
		b.failed = err
	} else if len(b.pending) == 0 {
		b.failed = b.server.WritePacked(b.ctx, b.Tenant, b.packer.Take())
	} else if write == nil {
		b.failed = fmt.Errorf("ingestion unavailable")
	} else {
		b.failed = write(b.ctx, b.Tenant, b.pending)
	}
	b.stats.flushNanos.Add(uint64(time.Since(start)))
	b.stats.flushCount.Add(1)
	if b.failed != nil {
		b.stats.Failures.Add(uint64(count))
	} else {
		b.stats.Ingested.Add(uint64(count))
		b.stats.Bytes.Add(uint64(b.bytes))
		b.received += count
	}
	b.pending = nil
	b.bytes = 0
	return b.failed
}

var ansiPattern = regexp.MustCompile("\x1b(?:\\[[0-?]*[ -/]*[@-~]|\\][^\x07\x1b]*(?:\x07|\x1b\\\\)|[@-Z\\\\-_])")

const missingMessage = "missing _msg field; see https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field"

func takeField(m map[string]string, keys []string, stats *logdata.FieldStats) string {
	for _, key := range keys {
		if v := m[key]; v != "" {
			delete(m, key)
			stats.Remove(key, v)
			return v
		}
	}
	return ""
}

func (b *Batch) normalize(r Record, measured *logdata.FieldStats) (logdata.Row, int, error) {
	o, f := b.Options, r.Fields
	if f == nil {
		f = make(map[string]string, 4)
	}
	// JSON Lines and bulk select from the document alone. Keep the source
	// in the map through name and field-count checks, even when consumed.
	var timeKey, rawTime string
	if b.documentTime {
		if len(o.TimeFields) == 0 {
			rawTime = f["_time"]
		}
		for _, key := range o.TimeFields {
			if v := f[key]; v != "" {
				timeKey, rawTime = key, v
				break
			}
		}
	}
	maps.Copy(f, o.ExtraFields)
	maxFields := b.server.MaxFields
	if maxFields <= 0 {
		maxFields = 1000
	}
	excess := len(f) > min(maxFields, 2000)
	if excess && !b.dropExcessFields {
		return logdata.Row{}, 0, errTooManyFields
	}
	if r.message != nil {
		r.message.apply(f, o.ExtraFields)
	}
	// FlattenJSON only returns nonempty valid UTF-8 names and values.
	// Request-level extra fields have their own encoding and are untrusted.
	valid := measured != nil && len(o.ExtraFields) == 0
	var stats logdata.FieldStats
	if valid && measured.MaxNameLen > 0 && measured.MaxNameLen <= 128 &&
		len(o.IgnoreFields) == 0 && len(o.DecolorizeFields) == 0 {
		stats = *measured
	} else {
		for k, v := range f {
			if (!valid && (v == "" || k == "")) || logdata.Matches(o.IgnoreFields, k) {
				delete(f, k)
				continue
			}
			if len(k) > 128 || (!valid && !utf8.ValidString(k)) {
				return logdata.Row{}, 0, fmt.Errorf("invalid field name or longer than 128 bytes")
			}
			if !valid && !utf8.ValidString(v) {
				v = strings.ToValidUTF8(v, "\ufffd")
				f[k] = v
			}
			if logdata.Matches(o.DecolorizeFields, k) && strings.IndexByte(v, 27) >= 0 {
				v = ansiPattern.ReplaceAllString(v, "")
				if v == "" {
					delete(f, k)
					continue
				}
				f[k] = v
			}
			stats.Add(k, v)
		}
	}
	if b.documentTime {
		// Only consume the original occurrence, never its replacement.
		if _, replaced := o.ExtraFields[timeKey]; timeKey != "" && !replaced {
			if v, ok := f[timeKey]; ok {
				stats.Remove(timeKey, v)
				delete(f, timeKey)
			}
		}
	} else {
		// Other adapters (e.g. HEC with its "time" alias) keep _time fallback.
		rawTime = takeField(f, o.TimeFields, &stats)
		if rawTime == "" {
			rawTime = f["_time"]
		}
	}
	ts := r.Timestamp
	if rawTime != "" || ts == 0 {
		var err error
		ts, err = logdata.ParseTime(rawTime, b.Clock())
		if err != nil {
			return logdata.Row{}, 0, err
		}
	}
	// An invalid timestamp is a parse failure even on a wide row.
	if excess {
		return logdata.Row{}, 0, errTooManyFields
	}
	msg := takeField(f, o.MsgFields, &stats)
	if msg == "" {
		msg = f["_msg"]
	}
	// Apply policy to both the source and the canonical name. In particular,
	// mapping "message" into _msg must never bypass an _msg redaction.
	if v, ok := o.ExtraFields["_msg"]; ok {
		msg = v
	}
	if logdata.Matches(o.IgnoreFields, "_msg") {
		msg = ""
	}
	if logdata.Matches(o.DecolorizeFields, "_msg") {
		msg = ansiPattern.ReplaceAllString(msg, "")
	}
	if msg == "" {
		msg = b.server.DefaultMsg
	}
	if msg == "" {
		msg = missingMessage
	}
	f["_msg"] = msg
	if b.policy != nil && len(b.policy.fields) > 0 {
		// Apply forced fields last, including any replacement of _msg.
		// Count only the final value when a supplied field is overwritten.
		for k, v := range b.policy.fields {
			if old, ok := f[k]; ok {
				stats.Remove(k, old)
			}
			f[k] = v
			stats.Add(k, v)
		}
		msg = f["_msg"]
		if len(f) > min(maxFields, 2000) {
			return logdata.Row{}, 0, errTooManyFields
		}
	}
	keys := o.StreamFields
	if keys == nil {
		keys = r.StreamFields
	}
	if keys == nil && f["_stream"] != "" {
		labels, err := logdata.ParseStream(f["_stream"])
		if err != nil {
			return logdata.Row{}, 0, err
		}
		for k, v := range labels {
			if logdata.Matches(o.IgnoreFields, k) {
				continue
			}
			if f[k] != v {
				return logdata.Row{}, 0, fmt.Errorf("stream label %q does not match field", k)
			}
			keys = append(keys, k)
		}
	}
	delete(f, "_stream_id")
	delete(f, "_stream")
	delete(f, "_time")
	labels := f
	if o.StreamFields == nil && r.StreamLabels != nil {
		labels = r.StreamLabels
		if len(o.IgnoreFields)+len(o.DecolorizeFields)+len(o.ExtraFields) > 0 {
			labels = maps.Clone(labels)
			for k, v := range labels {
				// An extra field replaces the sender label. Ordinary record
				// attributes can still shadow a label without changing it.
				if _, overridden := o.ExtraFields[k]; overridden || logdata.Matches(o.IgnoreFields, k) {
					delete(labels, k)
					continue
				}
				if logdata.Matches(o.DecolorizeFields, k) {
					labels[k] = ansiPattern.ReplaceAllString(v, "")
				}
			}
		}
	}
	if b.policy != nil && r.StreamLabels != nil && len(b.policy.fields) > 0 {
		labels = maps.Clone(labels)
		maps.Copy(labels, b.policy.fields)
	}
	// Fields already checked the cache lifetime on this row for jsonLines.
	cache := b.intern
	if measured == nil || b.internTenant != b.Tenant {
		cache = b.stringCache()
	}
	stream, id := cache.StreamIdentity(b.Tenant, labels, keys)
	stamp := logdata.FormatTime(ts)
	f["_stream"], f["_stream_id"], f["_time"] = stream, id, stamp
	row := logdata.Row{Time: ts, Fields: f}
	return row, stats.Size(msg, stamp, stream, id), nil
}

// ListOption reads an ordered field list from the parsed query or the
// corresponding VL header. Telegraf sends each CSV element as a separate
// header. A present query key overrides all header values, even if empty.
// Access checks and ingestion must resolve these lists identically.
func ListOption(r *http.Request, q url.Values, name string) []string {
	values, present := q[name]
	if !present {
		values = r.Header.Values("VL-" + strings.ReplaceAll(strings.TrimPrefix(name, "_"), "_", "-"))
	}
	var out []string
	for _, raw := range values {
		for v := range strings.SplitSeq(raw, ",") {
			if v = strings.TrimSpace(v); v != "" {
				out = append(out, v)
			}
		}
	}
	return out
}

func ParseOptions(r *http.Request) (Options, error) {
	q := r.URL.Query()
	list := func(name string) []string { return ListOption(r, q, name) }
	debug := r.Header.Get("VL-Debug")
	if q.Has("debug") {
		debug = q.Get("debug")
	}
	o := Options{MsgFields: list("_msg_field"), TimeFields: list("_time_field"), StreamFields: list("_stream_fields"), IgnoreFields: list("ignore_fields"), DecolorizeFields: list("decolorize_fields"), Debug: debug == "1"}
	for _, x := range list("extra_fields") {
		k, v, ok := strings.Cut(x, "=")
		if !ok || k == "" {
			return Options{}, fmt.Errorf("invalid extra_fields entry, expected key=value")
		}
		if o.ExtraFields == nil {
			o.ExtraFields = map[string]string{}
		}
		o.ExtraFields[k] = v
	}
	for _, k := range list("preserve_json_keys") {
		if o.PreserveJSONKeys == nil {
			o.PreserveJSONKeys = map[string]bool{}
		}
		o.PreserveJSONKeys[k] = true
	}
	return o, nil
}

// AfterCommit schedules a streaming success body without buffering it.
// Set response headers inside the handler before scheduling this callback.
func (b *Batch) AfterCommit(f func(http.ResponseWriter)) { b.afterCommit = f }
