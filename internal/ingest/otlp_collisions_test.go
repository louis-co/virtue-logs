package ingest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"testing"

	"github.com/louis-co/open-vlogs/internal/logdata"
	"github.com/louis-co/open-vlogs/internal/testoracle"
	collector "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func collisionWire(t *testing.T) []byte {
	t.Helper()
	var req collector.ExportLogsServiceRequest
	if err := protojson.Unmarshal(telemetryFixture(t, "collisions.json"), &req); err != nil {
		t.Fatal(err)
	}
	wire, err := proto.Marshal(&req)
	if err != nil {
		t.Fatal(err)
	}
	return wire
}

func collisionHeaders(prefix, explicit bool) map[string]string {
	h := map[string]string{"VL-Msg-Field": "message,body.message,body"}
	if explicit {
		h["ProjectID"] = "7"
		h["VL-Stream-Fields"] = "service.name,region"
		if prefix {
			h["VL-Stream-Fields"] = "resource.attribute.service.name,resource.attribute.region"
		}
	}
	return h
}

func TestOTLPCollisions(t *testing.T) {
	for _, prefix := range []bool{false, true} {
		for _, explicit := range []bool{false, true} {
			for media, data := range map[string][]byte{
				telemetryProtoType: collisionWire(t), "application/json": telemetryFixture(t, "collisions.json"),
			} {
				t.Run(fmt.Sprintf("%s/prefix=%t/explicit=%t", media, prefix, explicit), func(t *testing.T) {
					notices := map[string]int{}
					s := &Server{OpenTelemetryConsistentPrefix: prefix, ReportOTLPCollision: func(name string) { notices[name]++ }}
					_, got := telemetryRequest(t, s, otlpPath, data, media, collisionHeaders(prefix, explicit), 200)
					if len(got.rows) != 4 {
						t.Fatalf("got %d records", len(got.rows))
					}
					want := map[string]int{"service.name": 4, "level": 1, "region": 1, "stage": 1}
					key := "region"
					attr := "stage"
					if prefix {
						key, attr = "resource.attribute.region", "log.attribute.stage"
						want = map[string]int{key: 1, attr: 1}
					}
					if !maps.Equal(notices, want) {
						t.Fatalf("collision reports %v, want %v", notices, want)
					}
					for i, service := range []string{"gateway", "gateway", "billing"} {
						row := got.rows[i]
						labels := `{service.name="checkout"}`
						if prefix {
							labels = `{resource.attribute.service.name="checkout"}`
							telemetryFields(t, row, map[string]string{"resource.attribute.service.name": "checkout", "scope.attribute.service.name": "library"})
						} else {
							telemetryFields(t, row, map[string]string{"service.name": service, "scope.attributes.service.name": "library"})
							if explicit {
								labels = `{service.name="` + service + `"}`
							}
						}
						telemetryFields(t, row, map[string]string{"_stream": labels})
					}
					if prefix {
						telemetryFields(t, got.rows[1], map[string]string{"body.service.name": "cart", "log.attribute.service.name": "gateway", "body.level": "warning", "log.attribute.level": "info"})
					} else {
						telemetryFields(t, got.rows[1], map[string]string{"level": "info"})
					}
					telemetryFields(t, got.rows[3], map[string]string{key: "east", attr: "last", "_stream": "{" + key + `="east"}`})
					for _, row := range got.rows {
						labels := row.Fields["_stream"]
						if _, err := logdata.ParseStream(labels); err != nil || row.Fields["_stream_id"] != logdata.StreamID(got.tenant, labels) {
							t.Fatalf("invalid unique stream: %q", labels)
						}
					}
				})
			}
		}
	}
}

// Compare projected values as decoded by a last-key-wins JSON reader.
// Also check the literal stream string before accounting for the reference
// server's repeated labels. Open VLogs deliberately keeps names unique.
func TestOTLPCollisionReference(t *testing.T) {
	wire := collisionWire(t)
	for _, prefix := range []bool{false, true} {
		base, client := testoracle.StartWithFlags(t, "-opentelemetry.consistentPrefix="+strconv.FormatBool(prefix))
		for _, explicit := range []bool{false, true} {
			headers := collisionHeaders(prefix, explicit)
			headers["Content-Type"] = telemetryProtoType
			call := func(path string, data []byte) []byte {
				t.Helper()
				req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+path, bytes.NewReader(data))
				if err != nil {
					t.Fatal(err)
				}
				for k, v := range headers {
					req.Header.Set(k, v)
				}
				resp, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				reply, err := io.ReadAll(io.LimitReader(resp.Body, 65536))
				if err != nil || resp.StatusCode/100 != 2 {
					t.Fatalf("HTTP %d: %v %.256s", resp.StatusCode, err, reply)
				}
				return reply
			}
			call(otlpPath, wire)
			call("/internal/force_flush", nil)
			data := call("/select/logsql/query?query=%2A", nil)
			_, local := telemetryRequest(t, &Server{OpenTelemetryConsistentPrefix: prefix}, otlpPath, wire, telemetryProtoType, headers, 200)
			want := map[string]map[string]string{}
			for _, row := range local.rows {
				f := maps.Clone(row.Fields)
				delete(f, "_stream_id")
				want[f["_msg"]] = f
			}
			if len(want) != 4 {
				t.Fatal("missing local records")
			}
			region, stage := "region", "stage"
			if prefix {
				region, stage = "resource.attribute.region", "log.attribute.stage"
			}
			want["repeated attributes"]["_stream"] = fmt.Sprintf(`{%s="east",%s="west"}`, region, region)
			for _, name := range []string{region, stage} {
				if bytes.Count(data, []byte(`"`+name+`":`)) != 2 {
					t.Fatalf("expected the reference to emit both %q fields", name)
				}
			}
			if !prefix && explicit {
				want["record shadows resource"]["_stream"] = `{service.name="checkout",service.name="gateway"}`
				want["record and body overlap"]["_stream"] = `{service.name="cart",service.name="checkout",service.name="gateway"}`
				want["body and resource overlap"]["_stream"] = `{service.name="billing",service.name="checkout"}`
			}
			dec := json.NewDecoder(bytes.NewReader(data))
			for dec.More() {
				var got map[string]string
				if err := dec.Decode(&got); err != nil {
					t.Fatal(err)
				}
				delete(got, "_stream_id")
				key := got["_msg"]
				if !maps.Equal(got, want[key]) {
					t.Fatalf("prefix=%t, explicit=%t, reference %v, expected %v", prefix, explicit, got, want[key])
				}
				delete(want, key)
			}
			if len(want) != 0 {
				t.Fatalf("missing %d events from reference", len(want))
			}
		}
	}
}
