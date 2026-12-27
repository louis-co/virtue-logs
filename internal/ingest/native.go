package ingest

import (
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"strings"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// NativePreserveHeader acknowledges the opt-in label preservation
// extension. Clients can probe support with an empty POST before writing.
const NativePreserveHeader = "X-Open-VLogs-Preserve-Stream-Labels"

// NativeExactHeader requests a synced write without tenant or field rewrites.
const NativeExactHeader = "X-Open-VLogs-Require-Exact-Write"

// NativeExactDurabilityHeader distinguishes strict storage from older servers
// that only echo the requested tenant.
const NativeExactDurabilityHeader = "X-Open-VLogs-Exact-Durability"

// RegisterNative accepts the v1 HTTP wire protocol used by vlagent.
// Native cluster RPC is a separate protocol.
func (s *Server) RegisterNative(mux *http.ServeMux) {
	mux.HandleFunc("/insert/native", s.nativeHandler("nativeinsert", false, s.NativeMaxRequestSize))
	mux.HandleFunc("/insert/multitenant/native", s.nativeHandler("nativemultitenant", true, s.NativeMaxRequestSize))
}

// VictoriaInsert accepts released vlinsert requests on trusted internal routes.
// These packets use the same v1 row framing as native, with authoritative
// tenants and labels. No request-level rewrites or debug dry runs are allowed.
func (s *Server) VictoriaInsert(limit int64, flush func(context.Context) error) http.HandlerFunc {
	if limit <= 0 {
		limit = 64 << 20
	}
	write := s.nativeHandler("internalinsert", true, limit)
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Context().Value(policyKey{}) != nil {
			http.Error(w, "internal writes require unrestricted credentials", http.StatusForbidden)
			return
		}
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(q) != 1 || len(q["version"]) != 1 || q.Get("version") != "v1" {
			http.Error(w, "expected only version=v1 for VictoriaLogs writes", http.StatusBadRequest)
			return
		}
		for key := range r.Header {
			k := strings.ToLower(key)
			if k == "accountid" || k == "projectid" || k == "x-scope-orgid" || strings.HasPrefix(k, "vl-") || strings.HasPrefix(k, "x-open-vlogs-") {
				http.Error(w, "internal writes do not accept overrides", http.StatusBadRequest)
				return
			}
		}
		if r.URL.Path == "/internal/rpc/force_flush" {
			if flush == nil {
				http.NotFound(w, r)
				return
			}
			if n, err := io.Copy(io.Discard, io.LimitReader(r.Body, 1)); n != 0 || err != nil {
				http.Error(w, "unexpected flush body", http.StatusBadRequest)
				return
			}
			if err := flush(r.Context()); err != nil {
				http.Error(w, "flush failed", http.StatusServiceUnavailable)
			}
			return
		}
		if len(r.Header.Values("Content-Type")) != 1 || r.Header.Get("Content-Type") != "application/octet-stream" || len(r.Header.Values("Content-Encoding")) > 1 {
			http.Error(w, "expected a binary VictoriaLogs write", http.StatusUnsupportedMediaType)
			return
		}
		write(w, r)
	}
}

func (s *Server) nativeHandler(protocol string, multi bool, limit int64) http.HandlerFunc {
	if limit <= 0 {
		limit = s.RequestLimit()
	}
	limit = min(limit, math.MaxInt64-1)
	handle := s.HTTP(protocol, func(b *Batch, w http.ResponseWriter, r *http.Request) error {
		want := r.Header.Values(NativeExactHeader)
		q := r.URL.Query()
		preserve := protocol == "internalinsert"
		if values, present := q["preserve_stream_labels"]; present {
			if len(values) != 1 || (values[0] != "0" && values[0] != "1") {
				return fmt.Errorf("expected preserve_stream_labels=0 or 1")
			}
			preserve = values[0] == "1"
			if preserve && len(want) == 0 {
				w.Header().Set(NativePreserveHeader, "1")
			}
		}
		if len(want) != 0 {
			o := b.Options
			if nativeDebugRequested(q["debug"]) || nativeDebugRequested(r.Header.Values("VL-Debug")) {
				http.Error(w, "exact native writes cannot use debug", http.StatusPreconditionFailed)
				return nil
			}
			if multi || !preserve || len(want) != 1 || want[0] != b.Tenant.String() ||
				b.policy != nil && len(b.policy.fields) > 0 ||
				len(o.MsgFields)+len(o.TimeFields)+len(o.StreamFields)+len(o.IgnoreFields)+len(o.DecolorizeFields)+len(o.ExtraFields) != 0 {
				http.Error(w, "exact native write requires the requested tenant, preserved labels and no field transformations", http.StatusPreconditionFailed)
				return nil
			}
			if s.WriteStrict == nil {
				http.Error(w, "exact native writes require synced storage", http.StatusPreconditionFailed)
				return nil
			}
			b.strictWrite = s.WriteStrict
		}
		data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
		if err != nil || int64(len(data)) > limit {
			return fmt.Errorf("invalid native request or decoded size exceeds %d bytes", limit)
		}
		if b.strictWrite != nil {
			// Flush skips empty batches. Probe the sink explicitly, including
			// every downstream node, before confirming an empty preflight.
			if len(data) == 0 {
				if err := b.strictWrite(r.Context(), b.Tenant, nil); err != nil {
					b.failed = err
					return err
				}
			}
			b.afterCommit = func(w http.ResponseWriter) {
				w.Header().Set(NativePreserveHeader, "1")
				w.Header().Set(NativeExactHeader, b.Tenant.String())
				w.Header().Set(NativeExactDurabilityHeader, "sync")
			}
		}
		// The binary stream label set, timestamp and message are already
		// resolved by the sender. Options apply to visible attributes only.
		opts := b.Options
		b.Options = Options{Debug: opts.Debug}
		// Reject malformed frames and tenant mismatches before an earlier
		// batch is flushed and potentially sent again on a retry.
		if protocol == "internalinsert" || b.strictWrite != nil {
			scan := nativeCursor(data)
			for len(scan) > 0 {
				if err := r.Context().Err(); err != nil {
					return err
				}
				tenant, rec, err := scan.decode(b.strictWrite != nil)
				if err == errNativeTransform {
					http.Error(w, err.Error(), http.StatusPreconditionFailed)
					return nil
				}
				if err != nil {
					return fmt.Errorf("invalid native insert frame: %w", err)
				}
				if b.strictWrite != nil && tenant != b.Tenant {
					http.Error(w, "exact native row has a different tenant", http.StatusPreconditionFailed)
					return nil
				}
				b.Tenant = tenant
				nativeOptions(&rec, opts, true)
				if _, size, err := b.normalize(rec, nil); err != nil || size > nativeMaxRowBytes {
					return fmt.Errorf("invalid or oversized native insert row")
				}
			}
		}
		src := nativeCursor(data)
		for i := 0; len(src) > 0; i++ {
			t, rec, err := src.next()
			if err != nil {
				return fmt.Errorf("cannot parse native row #%d: %w", i, err)
			}
			if multi && b.Tenant != t {
				// Never mix two tenant IDs in a single sink write.
				if err := b.Flush(); err != nil {
					return err
				}
				b.Tenant = t
			}
			if err := b.checkStreamConflict(rec); err != nil {
				return err
			}
			nativeOptions(&rec, opts, preserve)
			if err := b.Add(rec); err != nil {
				return fmt.Errorf("invalid native row #%d: %w", i, err)
			}
		}
		return nil
	})
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if multi && r.Context().Value(policyKey{}) != nil {
			http.Error(w, "multitenant writes require unrestricted credentials", http.StatusForbidden)
			return
		}
		if versions := r.URL.Query()["version"]; len(versions) != 1 || versions[0] != "v1" {
			http.Error(w, "unsupported native protocol version, expected version=v1", http.StatusBadRequest)
			return
		}
		if r.ContentLength > limit {
			http.Error(w, "native request exceeds configured size limit", http.StatusBadRequest)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
		handle(w, r)
	}
}

// A scoped policy disables Options.Debug. Check every original value so a
// repeated option or a query override cannot turn a dry run into a commit.
func nativeDebugRequested(values []string) bool {
	for _, v := range values {
		switch strings.TrimSpace(v) {
		case "", "0", "false":
		default:
			return true
		}
	}
	return false
}

func nativeOptions(rec *Record, opts Options, preserve bool) {
	if preserve {
		// Apply redaction to encoded values, too. Batch.normalize pins
		// policy dimensions on both labels and fields after this step.
		nativeFilter(rec.StreamLabels, opts)
	} else {
		// The v1 receiver uses tag names to select the original record
		// values before applying ignore and extra-field options.
		for k := range rec.StreamLabels {
			rec.StreamLabels[k] = rec.Fields[k]
		}
	}
	fields := rec.Fields
	maps.Copy(fields, opts.ExtraFields)
	nativeFilter(fields, opts)
	delete(fields, "_stream")
	delete(fields, "_stream_id")
	delete(fields, "_time")
	if rec.Timestamp == 0 {
		// A zero Record.Timestamp normally means "use now". The native
		// representation carries an explicit time, even at the Unix epoch.
		fields["_time"] = logdata.FormatTime(0)
	}
}

func nativeFilter(fields map[string]string, opts Options) {
	for k, v := range fields {
		if logdata.Matches(opts.IgnoreFields, k) {
			delete(fields, k)
		} else if logdata.Matches(opts.DecolorizeFields, k) {
			fields[k] = ansiPattern.ReplaceAllString(v, "")
		}
	}
}
