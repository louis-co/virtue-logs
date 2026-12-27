package senders

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Telegraf 1.41.0's Elasticsearch output splits a configured CSV list into
// repeated header lines. Exercise all of the list options using both transports.
func TestRepeatedFieldOptions(t *testing.T) {
	values := url.Values{
		"_msg_field":         {"absent, empty", "message"},
		"_time_field":        {"missing", "timestamp"},
		"_stream_fields":     {"region", "service"},
		"ignore_fields":      {"discard", "secret*"},
		"decolorize_fields":  {"first", "second"},
		"extra_fields":       {"room=1, rack=east", "room=2"},
		"preserve_json_keys": {"peer", "http"},
	}
	want := ingest.Options{
		MsgFields:        []string{"absent", "empty", "message"},
		TimeFields:       []string{"missing", "timestamp"},
		StreamFields:     []string{"region", "service"},
		IgnoreFields:     []string{"discard", "secret*"},
		DecolorizeFields: []string{"first", "second"},
		ExtraFields:      map[string]string{"room": "2", "rack": "east"},
		PreserveJSONKeys: map[string]bool{"peer": true, "http": true},
	}
	for _, kind := range []string{"headers", "query", "query overrides all headers"} {
		t.Run(kind, func(t *testing.T) {
			const line = `{"message":"hello","timestamp":"2026-12-25T12:00:00.123456789Z","region":"us","service":"cart","first":"\u001b[31mred\u001b[0m","second":"\u001b[32mgreen\u001b[0m","peer":{"ip":"192.0.2.8"},"http":{"status":501},"discard":true,"secret_line":"drop"}`
			r := httptest.NewRequest(http.MethodPost, "/insert/jsonline", strings.NewReader(line))
			if kind != "headers" {
				r.URL.RawQuery = values.Encode()
			}
			for key, list := range values {
				name := "VL-" + strings.ReplaceAll(strings.TrimPrefix(key, "_"), "_", "-")
				if kind == "headers" {
					for _, v := range list {
						r.Header.Add(name, v)
					}
				} else if kind != "query" {
					r.Header.Add(name, "wrong")
					r.Header.Add(name, "also_wrong")
				}
			}
			got, err := ingest.ParseOptions(r)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, %v", got, err)
			}
			var stored []logdata.Row
			s := &ingest.Server{Write: func(_ context.Context, _ logdata.Tenant, rows []logdata.Row) error {
				stored = append(stored, rows...)
				return nil
			}}
			mux := http.NewServeMux()
			s.RegisterJSON(mux)
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			if w.Code != 200 || len(stored) != 1 {
				t.Fatalf("status %d, rows %d: %s", w.Code, len(stored), w.Body.String())
			}
			row := stored[0]
			expected := map[string]string{"_msg": "hello", "_time": "2026-12-25T12:00:00.123456789Z", "_stream": `{region="us",service="cart"}`, "room": "2", "rack": "east", "first": "red", "second": "green", "peer": `{"ip":"192.0.2.8"}`, "http": `{"status":501}`}
			for k, v := range expected {
				if row.Fields[k] != v {
					t.Errorf("%s=%q, want %q", k, row.Fields[k], v)
				}
			}
			for _, k := range []string{"discard", "secret_line", "peer.ip", "http.status", "timestamp", "message"} {
				if _, ok := row.Fields[k]; ok {
					t.Errorf("unexpected %q", k)
				}
			}
			if time.Unix(0, row.Time).UTC().Format(time.RFC3339Nano) != expected["_time"] {
				t.Fatalf("unexpected timestamp %d", row.Time)
			}
		})
	}
}

func TestScalarOptionsStayScalar(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/insert/jsonline?_stream_fields=&debug=0&debug=1", nil)
	req.Header.Add("VL-Stream-Fields", "app")
	req.Header.Add("VL-Debug", "1")
	got, err := ingest.ParseOptions(req)
	if err != nil || len(got.StreamFields) != 0 || got.Debug {
		t.Fatalf("scalar or empty override changed: %+v %v", got, err)
	}
	for _, header := range []string{"AccountID", "ProjectID"} {
		headers := http.Header{}
		headers.Add(header, "1")
		headers.Add(header, "2")
		if _, err := logdata.TenantFromHeader(headers); err == nil {
			t.Fatalf("duplicate %s was accepted", header)
		}
	}
	for _, kind := range []string{"header", "query"} {
		r := httptest.NewRequest(http.MethodPost, "/insert/jsonline", nil)
		if kind == "header" {
			r.Header.Add("VL-Extra-Fields", "a=b")
			r.Header.Add("VL-Extra-Fields", "no-equals")
		} else {
			r.URL.RawQuery = "extra_fields=a%3Db&extra_fields=no-equals"
		}
		if _, err := ingest.ParseOptions(r); err == nil {
			t.Fatalf("malformed second %s accepted", kind)
		}
	}
}
