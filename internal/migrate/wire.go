package migrate

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/search"
)

const (
	maxRecordBytes = 2 << 20
	nativePath     = "/insert/native?version=v1&preserve_stream_labels=1"
	// JSON escapes can expand any control byte to six bytes.
	maxWireLine = 6*maxRecordBytes + (128 << 10)
)

type interval struct{ start, end int64 }

func (w interval) String() string {
	return "[" + logdata.FormatTime(w.start) + ", " + logdata.FormatTime(w.end) + ")"
}

type record struct {
	key         digest
	payload     []byte
	shadow      bool
	hasStreamID bool
	marker      bool
}

var errFormat = errors.New("expected a complete string-valued log record with _time, _msg and _stream")

// A released VictoriaLogs exporter may emit the resource label and then
// the record attribute under the same JSON key. Retain both identities
// only if the first value is exactly the corresponding stream label.
func readRecord(line []byte, w interval, tenant logdata.Tenant) (record, error) {
	return decodeRecord(line, w, tenant, nil)
}

func decodeRecord(line []byte, w interval, tenant logdata.Tenant, markers *markerScan) (record, error) {
	if !utf8.Valid(line) {
		return record{}, errFormat
	}
	decoder := json.NewDecoder(bytes.NewReader(line))
	if t, err := decoder.Token(); err != nil || t != json.Delim('{') {
		return record{}, errFormat
	}
	fields := make(map[string]string, 12)
	var previous map[string]string
	for decoder.More() {
		t, err := decoder.Token()
		k, ok := t.(string)
		if err != nil || !ok || k == "" || len(k) > 128 {
			return record{}, errFormat
		}
		var v string
		if err := decoder.Decode(&v); err != nil || v == "" {
			return record{}, errFormat
		}
		if old, ok := fields[k]; ok {
			if _, dup := previous[k]; dup || k == "_stream" || k == "_time" || k == "_stream_id" || k == "_msg" {
				return record{}, errors.New("ambiguous duplicate export fields")
			}
			if previous == nil {
				previous = make(map[string]string)
			}
			previous[k] = old
		}
		fields[k] = v
		if len(fields) > 2003 || len(v) > maxRecordBytes {
			return record{}, errors.New("row exceeds native field or size limits")
		}
	}
	if t, err := decoder.Token(); err != nil || t != json.Delim('}') || len(bytes.TrimSpace(line[decoder.InputOffset():])) != 0 {
		return record{}, errFormat
	}
	if fields["_stream"] == "" || fields["_time"] == "" || (markers == nil && fields["_msg"] == "") {
		return record{}, errFormat
	}
	if raw := fields["_time"]; len(raw) > 29 && (raw[19] == '.' || raw[19] == ',') && raw[29] >= '0' && raw[29] <= '9' {
		return record{}, errors.New("event exceeds nanosecond precision")
	}
	stamp, err := time.Parse(time.RFC3339Nano, fields["_time"])
	if err != nil || !time.Unix(0, stamp.UnixNano()).Equal(stamp) {
		return record{}, errors.New("invalid event timestamp")
	}
	ns := stamp.UnixNano()
	if ns < w.start || ns >= w.end {
		return record{}, errors.New("server returned event outside the requested interval")
	}
	labels, err := logdata.ParseStream(fields["_stream"])
	if err != nil {
		return record{}, errors.New("invalid stream label set")
	}
	shadow := false
	for k, v := range labels {
		if v == "" || !utf8.ValidString(v) || !utf8.ValidString(k) {
			return record{}, errors.New("invalid stream label")
		}
		if fields[k] != v {
			shadow = true
		}
	}
	for k, v := range previous {
		if labels[k] != v {
			return record{}, errors.New("duplicate field is not a matching stream label followed by its visible value")
		}
	}
	if markers != nil {
		if err := markers.observe(ns, fields, labels); err != nil {
			return record{}, err
		}
		if fields["_msg"] == "" {
			return record{marker: true}, nil
		}
	}
	hasID := fields["_stream_id"] != ""
	delete(fields, "_stream_id")
	fields["_time"] = logdata.FormatTime(ns)
	row := logdata.Row{Time: ns, Fields: fields}
	payload, err := ingest.AppendNativeV1(nil, tenant, row)
	if err != nil {
		return record{}, errors.New("event cannot be encoded by the native v1 format")
	}
	// Native records sort and length-prefix both field sets, preserving
	// label/value boundaries, nanoseconds and arbitrary delimiters. Only
	// the tenant prefix and the database-local stream ID are excluded.
	return record{key: sha256.Sum256(payload[8:]), payload: payload, shadow: shadow, hasStreamID: hasID}, nil
}

type endpoint struct {
	url                  string
	tenant               logdata.Tenant
	auth, writer         string
	http                 *http.Client
	timeout              time.Duration
	requireScope         bool
	scopeType            string
	allowDeletionMarkers bool
}

func credential(prefix string, get func(string) string) (string, error) {
	token, user, password := get(prefix+"BEARER_TOKEN"), get(prefix+"USERNAME"), get(prefix+"PASSWORD")
	if token != "" {
		if user != "" || password != "" || strings.ContainsAny(token, "\t \r\n") {
			return "", errors.New("invalid or conflicting authentication settings")
		}
		return "Bearer " + token, nil
	}
	if user != "" || password != "" {
		if user == "" || password == "" || strings.Contains(user, ":") {
			return "", errors.New("expected both username and password")
		}
		r := http.Request{Header: make(http.Header)}
		r.SetBasicAuth(user, password)
		return r.Header.Get("Authorization"), nil
	}
	return "", nil
}

func connect(base string, tenant logdata.Tenant, timeout time.Duration, prefix string, get func(string) string) (*endpoint, error) {
	u, err := url.Parse(base)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, errors.New("expected an HTTP(S) base URL without credentials, query, or fragment")
	}
	auth, err := credential(prefix, get)
	if err != nil {
		return nil, err
	}
	writer := auth
	if prefix == destinationEnv {
		other, err := credential(prefix+"WRITE_", get)
		if err != nil {
			return nil, err
		}
		if other != "" {
			writer = other
		}
	}
	if (auth != "" || writer != "") && u.Scheme != "https" && !strings.EqualFold(u.Hostname(), "localhost") && !net.ParseIP(u.Hostname()).IsLoopback() {
		return nil, errors.New("credentials require HTTPS outside loopback")
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if path := get(prefix + "CA_FILE"); path != "" {
		data, err := os.ReadFile(path)
		tlsCfg.RootCAs = x509.NewCertPool()
		if err != nil || !tlsCfg.RootCAs.AppendCertsFromPEM(data) {
			return nil, errors.New("invalid or inaccessible private CA file")
		}
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = tlsCfg
	tr.MaxResponseHeaderBytes = 64 << 10
	client := &http.Client{Transport: tr, Timeout: timeout, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &endpoint{url: strings.TrimRight(base, "/"), tenant: tenant, auth: auth, writer: writer, http: client, timeout: timeout}, nil
}

type requestMode uint8

const (
	adminRequest requestMode = iota
	tenantRequest
	inventoryRequest
)

func (e *endpoint) request(ctx context.Context, path, contentType, auth string, body io.Reader) (*http.Response, error) {
	return e.do(ctx, path, contentType, auth, body, tenantRequest)
}

func (e *endpoint) do(ctx context.Context, path, contentType, auth string, body io.Reader, mode requestMode) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", e.url+path, body)
	if err != nil {
		return nil, errors.New("malformed server URL")
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("User-Agent", "open-vlogs/ovmigrate")
	req.Header.Set("Cache-Control", "no-cache, no-store")
	if path == nativePath {
		req.Header.Set(ingest.NativeExactHeader, e.tenant.String())
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	if mode == inventoryRequest {
		req.Header.Set(search.RequireDurableRead, "sync")
	}
	if mode != adminRequest {
		e.tenant.SetHeaders(req.Header)
	}
	resp, err := e.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, context.DeadlineExceeded
		}
		return nil, errors.New("transport or TLS failure")
	}
	fail := func(err error) (*http.Response, error) { _ = resp.Body.Close(); return nil, err }
	if mode == inventoryRequest && resp.StatusCode == http.StatusPreconditionFailed {
		return fail(errors.New("cannot confirm storage durability, check for buffered storage or an unsupported bridge"))
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return fail(fmt.Errorf("server returned HTTP %d", resp.StatusCode))
	}
	if mode == adminRequest {
		return resp, nil
	}
	for key, n := range map[string]uint32{"AccountID": e.tenant.Account, "ProjectID": e.tenant.Project} {
		if !slices.Equal(resp.Header.Values(key), []string{strconv.FormatUint(uint64(n), 10)}) {
			return fail(errors.New("server did not confirm the expected tenant"))
		}
	}
	if len(resp.Header.Values(search.DurabilityHeader)) != 0 && !search.ConfirmedSync(resp.Header) {
		return fail(errors.New("cannot confirm storage durability, check for buffered storage"))
	}
	if path == nativePath {
		if !slices.Equal(resp.Header.Values(ingest.NativeExactHeader), []string{e.tenant.String()}) {
			return fail(errors.New("destination did not confirm exact writes for the requested tenant"))
		}
		// Earlier receivers checked field rewrites but could accept volatile
		// writes or discard out-of-retention rows with a successful response.
		if !slices.Equal(resp.Header.Values(ingest.NativeExactDurabilityHeader), []string{"sync"}) {
			return fail(errors.New("destination did not confirm synced exact writes, check server version and storage settings"))
		}
	}
	return resp, nil
}

func incomplete(h http.Header) bool {
	p := h.Values("VL-Partial-Response")
	return len(p) > 0 && !slices.Equal(p, []string{"false"}) || len(h.Values("X-Open-VLogs-Error")) > 0 || len(h.Values("Content-Range")) > 0
}

// Standalone VictoriaLogs v1.56.0 can omit the partial-response header
// and has no assertion of complete visibility. An Open VLogs destination
// must always identify its effective tenant and scope. Never switch between
// marked and unmarked readers within one operation.
func (e *endpoint) checkScope(h http.Header) error {
	scope, tenant := h.Values("X-Open-VLogs-Query-Scope"), h.Values("X-Open-VLogs-Tenant")
	kind := "unmarked"
	if e.requireScope || len(scope)+len(tenant) > 0 {
		if !slices.Equal(scope, []string{"full"}) || !slices.Equal(tenant, []string{e.tenant.String()}) {
			return errors.New("reader must confirm full visibility of the requested tenant")
		}
		if !slices.Equal(h.Values("VL-Partial-Response"), []string{"false"}) {
			return errors.New("reader did not confirm a complete response")
		}
		kind = "full"
	}
	if e.allowDeletionMarkers && kind != "unmarked" {
		return errors.New("deletion markers require a VictoriaLogs source without Open VLogs scope headers")
	}
	if e.scopeType != "" && e.scopeType != kind {
		return errors.New("reader changed scope declarations during comparison")
	}
	e.scopeType = kind
	return nil
}

func queryFinished(res *http.Response) bool {
	for _, k := range []string{"X-Open-VLogs-Query-Scope", "X-Open-VLogs-Tenant", "AccountID", "ProjectID", search.DurabilityHeader, ingest.NativeExactHeader, ingest.NativeExactDurabilityHeader, ingest.NativePreserveHeader, "X-Open-VLogs-Ingested", "X-Open-VLogs-Skipped"} {
		if len(res.Trailer.Values(k)) > 0 {
			return false
		}
	}
	return !incomplete(res.Header) && !incomplete(res.Trailer)
}

func (e *endpoint) query(ctx context.Context, w interval, query string) (*http.Response, error) {
	form := url.Values{"query": {query}, "start": {logdata.FormatTime(w.start)}, "end": {logdata.FormatTime(w.end)}, "allow_partial_response": {"0"}, "timeout": {e.timeout.String()}}
	res, err := e.do(ctx, "/select/logsql/query", "application/x-www-form-urlencoded", e.auth, strings.NewReader(form.Encode()), inventoryRequest)
	if err != nil {
		return nil, err
	}
	ct, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
	if err != nil || res.StatusCode != http.StatusOK || !slices.Contains([]string{"application/stream+json", "application/x-ndjson", "application/ndjson", "application/json"}, ct) {
		_ = res.Body.Close()
		return nil, errors.New("expected a JSON record stream with HTTP 200")
	}
	if incomplete(res.Header) {
		_ = res.Body.Close()
		return nil, errors.New("server reported incomplete query data")
	}
	if err := e.checkScope(res.Header); err != nil {
		_ = res.Body.Close()
		return nil, err
	}
	// Only an unmarked VictoriaLogs source may omit the receipt. An
	// older frontend could hide a buffered leaf even with full visibility.
	if e.scopeType == "unmarked" && len(res.Header.Values(search.DurabilityHeader)) != 0 {
		_ = res.Body.Close()
		return nil, errors.New("a storage durability receipt without Open VLogs scope cannot confirm full visibility")
	}
	if e.scopeType == "full" && !search.ConfirmedSync(res.Header) {
		_ = res.Body.Close()
		return nil, errors.New("reader did not confirm storage durability, upgrade all query and storage nodes")
	}
	return res, nil
}

// A proxy can terminate a successful stream at a line boundary with no
// HTTP error. Ask for the count independently before trusting the scan.
func (e *endpoint) checkCount(ctx context.Context, w interval, query string, n uint64) error {
	res, err := e.query(ctx, w, query)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, 4097))
	if err != nil || len(b) > 4096 || !validCount(b, n) || !queryFinished(res) {
		return errors.New("independent event count did not confirm the streamed row count")
	}
	return nil
}

func validCount(data []byte, n uint64) bool {
	d := json.NewDecoder(bytes.NewReader(data))
	for _, want := range []any{json.Delim('{'), "ovmigrate_count", strconv.FormatUint(n, 10), json.Delim('}')} {
		if got, err := d.Token(); err != nil || got != want {
			return false
		}
	}
	_, err := d.Token()
	return err == io.EOF
}

type scanStats struct {
	shadows, markers uint64
	markerDigest     string
}

func (e *endpoint) read(ctx context.Context, w interval, target logdata.Tenant, emit func(record) error) (scanStats, error) {
	var stats scanStats
	var markers *markerScan
	if e.allowDeletionMarkers {
		markers = newMarkerScan(e.tenant)
		if _, err := e.scan(ctx, w, target, `_msg:""`, markers, nil); err != nil {
			return stats, fmt.Errorf("check empty messages: %w", err)
		}
		markers.selecting = false
	}
	n, err := e.scan(ctx, w, target, "*", markers, func(row record) error {
		if row.shadow {
			stats.shadows++
		}
		return emit(row)
	})
	if err != nil {
		return stats, err
	}
	if err := e.checkCount(ctx, w, "* | stats count() as ovmigrate_count", n); err != nil {
		return stats, err
	}
	if markers != nil {
		stats.markerDigest, err = markers.confirm()
		if err != nil {
			return stats, err
		}
		stats.markers = uint64(len(markers.candidates))
		if err := e.checkCount(ctx, w, "* | stats count(_msg) as ovmigrate_count", n-stats.markers); err != nil {
			return stats, fmt.Errorf("check visible messages: %w", err)
		}
	}
	return stats, nil
}

func (e *endpoint) scan(ctx context.Context, w interval, target logdata.Tenant, query string, markers *markerScan, emit func(record) error) (uint64, error) {
	res, err := e.query(ctx, w, query)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	sc := bufio.NewScanner(res.Body)
	sc.Buffer(make([]byte, 64<<10), maxWireLine)
	var n uint64
	for sc.Scan() {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		n++
		row, err := decodeRecord(line, w, target, markers)
		if err != nil {
			return 0, fmt.Errorf("row %d: %w", n, err)
		}
		if row.marker {
			continue
		}
		if !row.hasStreamID {
			return 0, fmt.Errorf("row %d: missing stream identifier, check for hidden or projected fields", n)
		}
		if err := emit(row); err != nil {
			return 0, err
		}
	}
	if sc.Err() != nil {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		return 0, errors.New("interrupted or oversized query response")
	}
	if !queryFinished(res) {
		return 0, errors.New("query ended with a server error")
	}
	return n, nil
}

func (e *endpoint) send(ctx context.Context, buf []byte, count int) error {
	resp, err := e.request(ctx, nativePath, "application/octet-stream", e.writer, bytes.NewReader(buf))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if !slices.Equal(resp.Header.Values(ingest.NativePreserveHeader), []string{"1"}) {
		return errors.New("destination did not confirm support for independent stream labels")
	}
	if n, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 4097)); err != nil || n > 4096 || !queryFinished(resp) {
		return errors.New("incomplete ingest acknowledgement")
	}
	if !slices.Equal(resp.Header.Values("X-Open-VLogs-Ingested"), []string{strconv.Itoa(count)}) || !slices.Equal(resp.Header.Values("X-Open-VLogs-Skipped"), []string{"0"}) {
		return errors.New("destination did not acknowledge every submitted row")
	}
	return nil
}
