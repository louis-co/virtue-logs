package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/louis-co/open-vlogs/internal/logdata"
)

// Compare the measured path with the general decoder and normalizer. Compute
// the expected byte count separately from the fully materialized row.
func checkJSONAccounting(t *testing.T, raw []byte, flags uint8) {
	t.Helper()
	options := Options{}
	if flags&1 != 0 {
		options.MsgFields = []string{"body", "a.message", "when", "_msg"}
		options.TimeFields = []string{"when", "event.ts", "_time"}
	}
	if flags&2 != 0 {
		options.StreamFields = []string{"service", "body", "node", "_msg", "_time", "service"}
	}
	if flags&4 != 0 {
		options.IgnoreFields = []string{"hidden*", "remove", "node"}
	}
	if flags&8 != 0 {
		options.DecolorizeFields = []string{"body", "ansi", "_msg"}
	}
	if flags&16 != 0 {
		options.ExtraFields = map[string]string{"region": "eu", "bad": "\xff", "empty": ""}
	}
	if flags&32 != 0 {
		options.ExtraFields = map[string]string{"_msg": "overridden", "stage": "test"}
	}
	ctx := t.Context()
	if flags&64 != 0 {
		ctx = WithWritePolicy(ctx, logdata.Tenant{Account: 4}, map[string]string{"stage": "protected", "service": "trusted"})
	}
	server := &Server{Now: func() time.Time { return time.Unix(1798200000, 123456789) }}
	newBatch := func() *Batch { return server.NewBatch(ctx, "accounting", logdata.Tenant{}, options) }
	var cache *logdata.StringCache
	if flags&128 != 0 {
		cache = logdata.NewStringCache(500)
	}
	measured, stats, gotErr := cache.FlattenMeasured(raw, nil)
	// A nonempty preserve map selects the general decoder. No entry is true.
	generic, wantErr := logdata.FlattenJSON(raw, map[string]bool{"": false})
	if (gotErr != nil) != (wantErr != nil) || !maps.Equal(measured, generic) {
		t.Fatalf("decoded fields differ (%v vs %v) for %.256q", gotErr, wantErr, raw)
	}
	if gotErr != nil {
		return
	}
	got, want := newBatch(), newBatch()
	gotErr = got.add(Record{Fields: measured}, &stats)
	wantErr = want.Add(Record{Fields: generic})
	if fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
		t.Fatalf("normalization changed (%v vs %v) for %.256q", gotErr, wantErr, raw)
	}
	if gotErr != nil {
		return
	}
	a, b := got.pending[0], want.pending[0]
	if a.Time != b.Time || !maps.Equal(a.Fields, b.Fields) || got.bytes != b.Size() || want.bytes != b.Size() {
		t.Fatalf("flags %d, input %.256q: got size %d, generic %d, row %d", flags, raw, got.bytes, want.bytes, b.Size())
	}
}

var accountingCases = []string{
	`{}`,
	`{"_time":1798200000123456789,"_msg":"order accepted","node":"na","service":"web"}`,
	`{"event":{"ts":1798200000.123456789},"a":{"message":"🌍"},"_msg":"stale","_time":"0","stage":"canary","body":"\u001b[32mgreen\u001b[0m","ansi":"\u001b[0m"}`,
	`{"_time":"-","_stream":"{node=\"n\"}","node":"n","_stream_id":"foreign","_msg":"a","when":"1798200000123456789","hidden.a":12}`,
	`{"n":-1e-23,"value":123456789012345678901234567890,"a":"01","status":20,"body":null,"_msg":"🌎\uD800"}`,
	`{"body":"first","body":"","arr":["x","y"],"_msg":"text","service":"ab","remove":42}`,
	`{"a.b":1,"a":{"b":2}}`,
	`{"_msg":"hi","_stream":"{node=\"bad\"}"}`,
	`{"_time":"rejected","when":0}`,
	`{"_msg":"before","\u005fmsg":"after","service":"red","ser\u0076ice":"blue","_time":123,"\u005ftime":1798200000123456789}`,
	`{"a":{"message":"first"},"\u0061":null,"body":"🙌","node":"x"}`,
	`{"hidden` + strings.Repeat("x", 123) + `":5}`,
}

func TestJSONAccountingPolicyAndCancellation(t *testing.T) {
	tenant := logdata.Tenant{Account: 37, Project: 5}
	forced := map[string]string{
		"service": "worker", "region": "Zürich", "_msg": "trusted 🍫", "owner": "team",
	}
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx := WithWritePolicy(parent, tenant, forced)
	s := &Server{Now: func() time.Time { return time.Unix(1, 2) }}
	opts := Options{Debug: true, MsgFields: []string{"text"}, IgnoreFields: []string{"owner"}}
	b := s.NewBatch(ctx, "policy", logdata.Tenant{Account: 9}, opts)
	for i := range 2 {
		var err error
		if i == 0 {
			err = b.addJSONLine([]byte(`{"text":"before","owner":"fake","service":"db","region":"n","_time":0,"_stream_id":"untrusted"}`))
		} else {
			// Native adapters may keep resource identity separate from visible fields.
			err = b.Add(Record{
				Fields:       map[string]string{"_msg": "original", "text": "sent", "status": "201"},
				StreamLabels: map[string]string{"service": "web", "region": "other"},
				StreamFields: []string{"region", "service"},
			})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	size := 0
	for i, row := range b.pending {
		size += row.Size()
		want := "{}"
		if i == 1 {
			want = `{region="Zürich",service="worker"}`
		}
		if b.Tenant != tenant || b.Options.Debug || row.Fields["_stream"] != want ||
			row.Fields["_stream_id"] != logdata.StreamID(tenant, want) {
			t.Fatalf("untrusted identity or stream: %+v", row)
		}
		for k, v := range forced {
			if row.Fields[k] != v {
				t.Fatalf("missing policy field %q: %v", k, row.Fields)
			}
		}
	}
	if b.bytes != size || len(b.pending) != 2 {
		t.Fatalf("accounted %d bytes, want %d from two rows", b.bytes, size)
	}
	cancel()
	err := b.addJSONLine([]byte(`{"text":"cancelled"}`))
	if !errors.Is(err, context.Canceled) || !errors.Is(b.Flush(), context.Canceled) ||
		b.bytes != size || len(b.pending) != 2 || s.Metrics()["policy"].Ingested != 0 {
		t.Fatalf("cancelled batch wrote or acknowledged rows: %v", err)
	}
}

func TestJSONAccounting(t *testing.T) {
	for _, input := range accountingCases {
		for _, flags := range []uint8{0, 1, 2, 3, 4, 8, 16, 32, 64, 128, 131, 143, 191, 255} {
			checkJSONAccounting(t, []byte(input), flags)
		}
	}
	for _, kind := range []string{"Service", "Sparse", "Wide", "WidePlus"} {
		body := jsonWorkload(kind, 250)
		for line := range bytes.Lines(body) {
			checkJSONAccounting(t, line, 130)
		}
	}
}

func FuzzJSONAccounting(f *testing.F) {
	for i, input := range accountingCases {
		f.Add([]byte(input), uint8(131+i*7))
	}
	f.Fuzz(func(t *testing.T, raw []byte, flags uint8) {
		if len(raw) > 64<<10 || !utf8.Valid(raw) {
			t.Skip()
		}
		checkJSONAccounting(t, raw, flags)
	})
}

// Two exactly 2 MiB normalized rows must trigger the batch byte limit before
// the following line is read. A failing sink must keep that write unacknowledged.
func TestJSONAccountingByteBoundary(t *testing.T) {
	const limit = 2 << 20
	now := time.Unix(1798200000, 123456789)
	stamp := logdata.FormatTime(now.UnixNano())
	row := logdata.Row{Time: now.UnixNano(), Fields: map[string]string{
		"_msg": "", "_time": stamp, "_stream": "{}", "_stream_id": logdata.StreamID(logdata.Tenant{}, "{}"),
	}}
	message := strings.Repeat("x", limit-row.Size())
	record := func(extra string) string { return `{"body":"` + message + extra + `"}` + "\n" }
	for _, fail := range []bool{false, true} {
		writes := 0
		server := &Server{Now: func() time.Time { return now }, MaxLineBytes: limit,
			Write: func(_ context.Context, _ logdata.Tenant, rows []logdata.Row) error {
				writes++
				if writes == 1 {
					if len(rows) != 2 || rows[0].Size() != limit || rows[1].Size() != limit {
						t.Fatal("wrong first flush")
					}
					if fail {
						return errors.New("simulated failed write")
					}
				} else if len(rows) != 1 || rows[0].Fields["_msg"] != "later" {
					t.Fatal("unexpected final flush")
				}
				return nil
			},
		}
		mux := http.NewServeMux()
		server.RegisterJSON(mux)
		input := record("x") + record("") + record("") + `{"body":"later"}`
		req := httptest.NewRequest("POST", "/insert/jsonline?_msg_field=body", strings.NewReader(input))
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, req)
		metrics := server.Metrics()["jsonline"]
		if fail {
			if res.Code != 503 || writes != 1 || metrics.Failures != 2 || metrics.Ingested != 0 || metrics.Bytes != 0 || metrics.Invalid != 1 {
				t.Fatalf("failed write: HTTP %d, %d writes, %+v", res.Code, writes, metrics)
			}
		} else if res.Code != 200 || writes != 2 || metrics.Ingested != 3 || metrics.Invalid != 1 || metrics.Bytes != uint64(2*limit+row.Size()+5) {
			t.Fatalf("success: HTTP %d, %d writes, %+v", res.Code, writes, metrics)
		}
	}
}
