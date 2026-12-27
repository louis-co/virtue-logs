package collector

import (
	"testing"
	"time"

	"github.com/louis-co/open-vlogs/internal/ingest"
)

func TestDockerEnvelopeKeys(t *testing.T) {
	const base = `"stream":"stdout","time":"2026-01-02T03:04:05Z"`
	for _, raw := range []string{
		`{"log":"primary","Log":"extra",` + base + `}`,
		`{"LOG":"uppercase",` + base + `}`,
		`{"log":"primary","Stream":"stderr",` + base + `}`,
		`{"log":"primary","TIME":"2025-01-01T01:02:03Z",` + base + `}`,
		`{"log":"primary","Attrs":{},` + base + `}`,
		`{"log":"primary","log":"second",` + base + `}`,
		`{"log":"primary","l\u006fg":"second",` + base + `}`,
		`{"log":null,` + base + `}`,
		`{"log":"primary",` + base + `} { }`,
	} {
		got := runtimeFrame([]byte(raw), false)
		if got.invalid || got.text != raw || got.stream != "" || got.ts != 0 {
			t.Errorf("application JSON was consumed as a runtime frame: %s -> %+v", raw, got)
		}
	}
	raw := `{"log":"primary","Log":"extra",` + base + `}`
	row := runtimeFrame([]byte(raw), false).record(&checkpoint{}, ingest.Options{}, nil, time.Now())
	if row.Fields["log"] != "primary" || row.Fields["Log"] != "extra" || row.Fields["output_stream"] != "" {
		t.Fatalf("case-sensitive application fields were lost: %v", row.Fields)
	}
	for _, pod := range []bool{false, true} {
		raw := `{"log":"primary\n","attrs":{"tag":"app"},` + base + `}`
		if pod {
			raw = `{"log":"primary\n","Log":"extra","extension":1,` + base + `}`
		}
		got := runtimeFrame([]byte(raw), pod)
		if got.invalid || got.stream != "stdout" || got.text != "primary" || got.ts != time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC).UnixNano() {
			t.Errorf("runtime frame pod=%v: %+v", pod, got)
		}
	}
}
