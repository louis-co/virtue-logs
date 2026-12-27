package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/predicate"
	"github.com/louis-co/open-vlogs/internal/ql"
	"github.com/louis-co/open-vlogs/internal/store"
)

const (
	vlReadRequest = 64 << 10
	vlReadBytes   = 8 << 20
	vlReadRows    = 20_000
	vlReadFields  = 200_000
	vlReadTimeout = 15 * time.Second
	vlReadTerms   = 16
	vlReadWindow  = 31 * 24 * time.Hour
)

var (
	errVLReadForm  = errors.New("expected a VictoriaLogs v5 single-tenant multipart request")
	errVLReadQuery = errors.New("unsupported VictoriaLogs storage query or subquery: use a bounded time range, simple filters and supported row or stats stages")
	errVLReadLimit = errors.New("VictoriaLogs storage read limit exceeded, narrow the time range")
	errVLReadData  = errors.New("storage rows cannot be represented by this VictoriaLogs read adapter")
)

// RegisterVictoriaRead is an opt-in for a local storage node only. authorize
// must verify an authenticated administrator on every request. The frontend
// controls the tenant and is responsible for all end-user access checks.
func RegisterVictoriaRead(mux *http.ServeMux, db *store.DB, authorize func(*http.Request) bool) http.HandlerFunc {
	if db == nil || authorize == nil {
		return nil
	}
	slots := make(chan struct{}, 2)
	for _, op := range []string{"query", "field_names", "field_values", "streams", "stream_ids", "stream_field_names", "stream_field_values"} {
		mux.HandleFunc("POST "+rpcRoot+"select/"+op, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			if len(r.Header.Values("Authorization")) != 1 || r.Header.Get("Authorization") == "" || !authorize(r) {
				http.Error(w, "authenticated storage administrator required", http.StatusForbidden)
				return
			}
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			default:
				http.Error(w, "storage busy", http.StatusTooManyRequests)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), vlReadTimeout)
			defer cancel()
			rc := http.NewResponseController(w)
			deadline, _ := ctx.Deadline()
			_ = rc.SetReadDeadline(deadline)
			_ = rc.SetWriteDeadline(deadline)
			r.Body = http.MaxBytesReader(w, r.Body, vlReadRequest)
			q, err := parseVLRead(ctx, r, op)
			if err != nil {
				var tooLarge *http.MaxBytesError
				if errors.As(err, &tooLarge) || r.ContentLength > vlReadRequest {
					http.Error(w, "storage read request too large", http.StatusRequestEntityTooLarge)
				} else if errors.Is(err, errVLReadForm) {
					http.Error(w, errVLReadForm.Error(), http.StatusBadRequest)
				} else {
					http.Error(w, err.Error(), http.StatusBadRequest)
				}
				return
			}
			data, err := q.run(ctx, db.Scan)
			switch {
			case ctx.Err() != nil:
				http.Error(w, "storage read canceled or timed out", http.StatusGatewayTimeout)
			case errors.Is(err, errVLReadLimit), errors.Is(err, errVLReadData):
				http.Error(w, err.Error(), http.StatusUnprocessableEntity)
			case err != nil:
				http.Error(w, "incomplete storage read", http.StatusBadGateway)
			default:
				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("Content-Length", strconv.Itoa(len(data)))
				_, _ = w.Write(data)
			}
		})
	}
	// Tenant discovery also has a native Open VLogs operation on that
	// exact path. The server dispatches it by media type and RPC version.
	return newVictoriaDiscovery(db, authorize, slots)
}

type vlRead struct {
	op, field, contains string
	metadataLimit       int
	tenant              logdata.Tenant
	plain               bool
	filter              ql.Filter
	stats               *vlStatsPlan
	fields              []string
	rows                *vlRowPlan
}

// The caller supplies a MaxBytesReader set to the operation's own limit.
func parseVLReadForm(r *http.Request) (map[string]string, error) {
	if r.Method != http.MethodPost || r.URL.RawQuery != "" || len(r.Header.Values("Content-Type")) != 1 ||
		!strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data;") ||
		r.Header.Values("Content-Encoding") != nil || r.ContentLength > vlReadRequest {
		return nil, errVLReadForm
	}
	for key := range r.Header {
		k := strings.ToLower(key)
		if k == "accountid" || k == "projectid" || k == "x-scope-orgid" || strings.HasPrefix(k, "vl-") || strings.HasPrefix(k, "x-open-vlogs-") {
			return nil, errors.New("internal reads do not accept tenant or query overrides")
		}
	}
	mr, err := r.MultipartReader()
	if err != nil {
		return nil, errVLReadForm
	}
	// Only released form parts are accepted. In particular, dropping a
	// repeated part or an unfamiliar policy option could expose extra rows.
	form := make(map[string]string)
	for {
		p, err := mr.NextRawPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, errors.Join(errVLReadForm, err)
		}
		name := p.FormName()
		if _, seen := form[name]; seen || name == "" || len(form) >= 10 || len(p.Header) != 1 ||
			len(p.Header.Values("Content-Disposition")) != 1 || p.Header.Get("Content-Disposition") != `form-data; name="`+name+`"` {
			return nil, errVLReadForm
		}
		b, err := io.ReadAll(p)
		if err != nil || !utf8.Valid(b) {
			return nil, errors.Join(errVLReadForm, err)
		}
		form[name] = string(b)
	}
	// Drain the bounded reader even when a multipart epilogue was sent.
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		return nil, errors.Join(errVLReadForm, err)
	}
	return form, nil
}

func parseVLRead(ctx context.Context, r *http.Request, op string) (*vlRead, error) {
	form, err := parseVLReadForm(r)
	if err != nil {
		return nil, err
	}
	if form["version"] != "v5" || form["allow_partial_response"] != "false" ||
		form["hidden_fields_filters"] != "null" || (form["disable_compression"] != "true" && form["disable_compression"] != "false") {
		return nil, errors.New("requires v5, no hidden-field filters and allow_partial_response=false")
	}
	var ids [1]logdata.Tenant
	if json.Unmarshal([]byte(form["tenant_ids"]), &ids) != nil {
		return nil, errVLReadForm
	}
	// Require the exact canonical singleton. JSON decoding alone accepts
	// omitted keys, duplicate keys, nulls and trailing array elements.
	canonical, _ := json.Marshal(ids)
	if string(canonical) != form["tenant_ids"] {
		return nil, errVLReadForm
	}
	q := &vlRead{op: op, plain: form["disable_compression"] == "true", tenant: ids[0]}
	if op != "query" {
		if op != "streams" && op != "stream_ids" {
			v, ok := form["filter"]
			if !ok || len(v) > 256 {
				return nil, errVLReadForm
			}
			q.contains = v
			delete(form, "filter")
		}
		if !strings.HasSuffix(op, "_names") {
			n, err := strconv.ParseUint(form["limit"], 10, 31)
			if err != nil {
				return nil, errVLReadForm
			}
			q.metadataLimit = int(n)
			delete(form, "limit")
		}
		if strings.HasSuffix(op, "_values") {
			q.field = form["field"]
			if !vlFieldName.MatchString(q.field) {
				return nil, errVLReadForm
			}
			delete(form, "field")
		}
	}
	ns, err := strconv.ParseInt(form["timestamp"], 10, 64)
	if len(form) != 7 || err != nil || ns <= 0 || form["query"] == "" || len(form["query"]) > 8192 {
		return nil, errVLReadForm
	}
	if !q.compile(ctx, form["query"], ns) {
		return nil, errVLReadQuery
	}
	return q, nil
}

const (
	vlStamp   = `[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{9}Z`
	vlName    = `[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}`
	vlLiteral = `(?:[A-Za-z0-9_]+|"[^"\\\r\n]*")`
	vlLabel   = vlName + `!?="[^"\\\r\n]+"`
)

var (
	vlFieldName = regexp.MustCompile("^" + vlName + "$")
	vlWindow    = regexp.MustCompile(`^_time:\[` + vlStamp + `,` + vlStamp + `\]$`)
	vlTerm      = regexp.MustCompile(`^!?(?:(` + vlName + `|"` + vlName + `"):)?(?:=?` + vlLiteral + `\*?|\*)$`)
	vlStream    = regexp.MustCompile(`^\{` + vlLabel + `(?:, *` + vlLabel + `)*\}$`)
)

func vlSimpleTerm(term string) bool {
	if vlStream.MatchString(term) {
		return true
	}
	m := vlTerm.FindStringSubmatch(term)
	if m == nil || strings.EqualFold(term, "or") || strings.EqualFold(term, "and") || strings.EqualFold(term, "not") {
		return false
	}
	name := strings.Trim(m[1], `"`)
	return name != "_time" && name != "_stream"
}

// Validate the storage-side grammar before using the local predicate
// compiler. In particular, remote reductions are not ordinary result rows.
func (q *vlRead) compile(ctx context.Context, query string, ns int64) bool {
	stages, err := ql.Split(query, '|')
	if err != nil || len(stages) > 3 || (q.op != "query" && len(stages) != 1) {
		return false
	}
	terms, err := ql.Split(stages[0], ' ')
	if err != nil || len(terms) > vlReadTerms {
		return false
	}
	window := false
	for _, term := range terms {
		if vlWindow.MatchString(term) {
			if window {
				return false
			}
			window = true
			continue
		}
		if !vlSimpleTerm(term) {
			return false
		}
	}
	f, err := predicate.Compile(stages[0], ql.Env{Context: ctx, Now: time.Unix(0, ns).UTC()})
	if err != nil || !window || !f.HasStart || !f.HasEnd || f.Start <= 0 || f.End <= f.Start ||
		f.End-f.Start > int64(vlReadWindow) {
		return false
	}
	q.filter = f
	if len(stages) == 2 {
		if raw, ok := strings.CutPrefix(stages[1], "stats_remote "); ok {
			q.stats = compileVLStats(ctx, raw, f, ns, vlReadTerms-len(terms))
			return q.stats != nil
		}
	}
	for _, stage := range stages[1:] {
		if raw, ok := strings.CutPrefix(stage, "fields "); ok && q.fields == nil && (q.rows == nil || !q.rows.group) {
			for name := range strings.SplitSeq(raw, ",") {
				key, err := ql.Unquote(name)
				if err != nil || !vlFieldName.MatchString(key) || len(q.fields) >= 128 || slices.Contains(q.fields, key) {
					return false
				}
				q.fields = append(q.fields, key)
			}
			continue
		}
		if q.rows != nil {
			return false
		}
		q.rows = compileVLRows(stage, q.fields)
		if q.rows == nil {
			return false
		}
	}
	return true
}
