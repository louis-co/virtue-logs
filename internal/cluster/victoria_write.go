package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/klauspost/compress/zstd"
	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// VictoriaLogsInsertOnly identifies clients that cannot serve any reads or deletes.
func (c *Client) VictoriaLogsInsertOnly() bool { return c.victoriaInsert }

var errVictoriaInsertOnly = &rpcError{detail: "VictoriaLogs insert frontend does not support reads or deletes"}

func validateVictoriaURL(raw string, u *url.URL, bare bool, p Profile) error {
	if bare || strings.ContainsAny(raw, ",#") {
		return errors.New("insert.victoriaLogs requires one explicit HTTP(S) base URL per flag")
	}
	if port := u.Port(); port != "" {
		if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
			return errors.New("invalid VictoriaLogs insert port")
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return errors.New("missing VictoriaLogs insert port")
	}
	if p.TLS != nil && p.TLS.InsecureSkipVerify {
		return errors.New("VictoriaLogs inserts require TLS certificate verification")
	}
	if p.Authorization != nil && u.Scheme != "https" && !net.ParseIP(u.Hostname()).IsLoopback() && !strings.EqualFold(u.Hostname(), "localhost") {
		return errors.New("VictoriaLogs storage credentials require HTTPS outside loopback")
	}
	return nil
}

// Check every row before sharding. The v1.57 receiver selects stream fields
// by name from the event. An independent label value would silently change
// the stream, even though the packet itself can represent both values.
func validateVictoriaRows(ctx context.Context, t logdata.Tenant, rows []logdata.Row) error {
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		f := row.Fields
		// _time, _stream and _stream_id are metadata outside the field list.
		if len(f) > 2000+3 || row.Size() > 2<<20 {
			return errors.New("VictoriaLogs insert exceeds native row limits")
		}
		for k, v := range f {
			if k == "" || len(k) > 128 || !utf8.ValidString(k) || v == "" || !utf8.ValidString(v) {
				return errors.New("invalid VictoriaLogs insert field")
			}
		}
		if f["_msg"] == "" || f["_time"] != logdata.FormatTime(row.Time) || f["_stream_id"] != logdata.StreamID(t, f["_stream"]) {
			return errors.New("VictoriaLogs insert requires normalized events for the requested tenant")
		}
		labels, err := logdata.ParseStream(f["_stream"])
		if err != nil {
			return errors.New("invalid VictoriaLogs insert stream")
		}
		for k, v := range labels {
			if v == "" || f[k] != v || k == "_msg" || k == "_time" || k == "_stream_id" || k == "_stream" {
				return errors.New("VictoriaLogs insert requires stream labels to match ordinary event fields")
			}
		}
	}
	return nil
}

func victoriaRequest(ctx context.Context, root, method string, t logdata.Tenant, rows []logdata.Row, plain bool) (*http.Request, error) {
	var body []byte
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var err error
		body, err = ingest.AppendNativeV1(body, t, row)
		if err != nil {
			return nil, err
		}
	}
	compress := len(body) > 0 && !plain
	if compress {
		enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest))
		if err != nil {
			return nil, err
		}
		defer enc.Close()
		body = enc.EncodeAll(body, nil)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, root+rpcRoot+method+"?version=v1", bytes.NewReader(body))
	if err != nil {
		return nil, unavailable()
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	if compress {
		req.Header.Set("Content-Encoding", "zstd")
	}
	return req, nil
}

// The released node returns an empty HTTP 200 without a row count. There
// is no pre-commit retry signal, even for a 429 or 503. Never replay a
// refusal or accept a login page, partial reply or Open VLogs completion.
func checkVictoriaResponse(res *http.Response, method string) error {
	if res.StatusCode != http.StatusOK || res.ContentLength != 0 || len(res.Trailer) != 0 ||
		res.Header.Values("Content-Type") != nil || res.Header.Values("Content-Encoding") != nil ||
		res.Header.Values("Content-Range") != nil || res.Header.Values("Location") != nil ||
		res.Header.Values("VL-Partial-Response") != nil {
		return &rpcError{detail: fmt.Sprintf("unexpected VictoriaLogs %s response (HTTP %d)", method, res.StatusCode)}
	}
	for k := range res.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-open-vlogs-") {
			return &rpcError{detail: "unexpected Open VLogs response from VictoriaLogs insert destination"}
		}
	}
	return nil
}
