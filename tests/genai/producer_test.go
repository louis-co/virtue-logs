package genai

import (
	"context"
	"fmt"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploggrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"
)

// Model the documented event shapes, without running a model or any CLI.
// The same five records (including IDs and wire times) go to every receiver.
type event struct {
	name, body string
	severity   log.Severity
	attrs      []attribute.KeyValue
	filter     string
}

func events(at time.Time) []event {
	return []event{
		{"gen_ai.client.inference.operation.details", "Résumé prêt ☕", log.SeverityDebug, []attribute.KeyValue{
			attribute.String("gen_ai.operation.name", "chat"),
			attribute.String("gen_ai.provider.name", "synthetic"),
			attribute.String("gen_ai.request.model", "fixture-1"),
			attribute.Float64("gen_ai.request.temperature", 0.25),
			attribute.Int("gen_ai.usage.input_tokens", 327),
			attribute.Int("gen_ai.usage.output_tokens", 42),
			attribute.StringSlice("gen_ai.response.finish_reasons", []string{"stop"}),
			attribute.Slice("gen_ai.input.messages", attribute.MapValue(
				attribute.String("role", "user"),
				attribute.Slice("parts", attribute.MapValue(
					attribute.String("type", "text"), attribute.String("content", "Résumé 冬"))))),
		}, `gen_ai.usage.input_tokens:="327" AND gen_ai.provider.name:="synthetic"`},
		{"gen_ai.client.inference.exception", "Inference timed out", log.SeverityWarn, []attribute.KeyValue{
			attribute.String("gen_ai.operation.name", "chat"),
			attribute.String("gen_ai.provider.name", "synthetic"),
			attribute.String("gen_ai.request.model", "fixture-1"),
			attribute.String("error.type", "TimeoutError"),
			attribute.String("exception.type", "TimeoutError"),
			attribute.String("exception.message", "Synthetic deadline exceeded"),
			attribute.Map("retry", attribute.Bool("exhausted", true), attribute.IntSlice("delay_ms", []int{100, 200})),
		}, `error.type:="TimeoutError" AND retry.exhausted:="true"`},
		{"claude_code.api_request", "Synthetic API response", log.SeverityInfo, []attribute.KeyValue{
			attribute.String("event.name", "api_request"),
			attribute.String("event.timestamp", at.Add(2*time.Nanosecond).Format(time.RFC3339Nano)),
			attribute.String("model", "fixture-2"), attribute.Int("duration_ms", 1890),
			attribute.Int("input_tokens", 97), attribute.Int("output_tokens", 31),
			attribute.Int("cache_read_tokens", 1024), attribute.Float64("cost_usd", 0.0125),
		}, `event.name:="api_request" AND cache_read_tokens:="1024"`},
		{"codex.api_request", "Synthetic API failure", log.SeverityError, []attribute.KeyValue{
			attribute.String("event.name", "codex.api_request"),
			attribute.Int("attempt", 2), attribute.String("duration_ms", "55"),
			attribute.Int("http.response.status_code", 429), attribute.String("error.message", "Synthetic rate limit"),
		}, `http.response.status_code:="429" AND attempt:="2"`},
		{"gemini_cli.tool_call", "Read synthetic fixture", log.SeverityInfo, []attribute.KeyValue{
			attribute.String("function_name", "read_file"), attribute.Int("duration_ms", 7),
			attribute.String("decision", "accept"), attribute.Bool("success", true),
			attribute.String("tool_type", "native"), attribute.String("prompt_id", "fixture-3"),
		}, `function_name:="read_file" AND success:="true"`},
	}
}

func (s receiver) send(t *testing.T, tenant tenantID, at time.Time, batch []event) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	headers := map[string]string{"accountid": tenant.account, "projectid": tenant.project}
	var exporter sdklog.Exporter
	var err error
	if s.grpcAddr != "" {
		exporter, err = otlploggrpc.New(ctx, otlploggrpc.WithEndpoint(s.grpcAddr), otlploggrpc.WithInsecure(),
			otlploggrpc.WithHeaders(headers), otlploggrpc.WithRetry(otlploggrpc.RetryConfig{}))
	} else {
		exporter, err = otlploghttp.New(ctx, otlploghttp.WithEndpointURL(s.httpURL+"/insert/opentelemetry/v1/logs"),
			otlploghttp.WithHeaders(headers), otlploghttp.WithCompression(otlploghttp.GzipCompression),
			otlploghttp.WithRetry(otlploghttp.RetryConfig{}))
	}
	if err != nil {
		t.Fatal(err)
	}
	provider := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)),
		sdklog.WithResource(resource.NewSchemaless(attribute.String("service.name", "synthetic-assistant"),
			attribute.String("deployment.environment.name", "test"))))
	logger := provider.Logger("fixture.genai", log.WithInstrumentationVersion("1.0.0"),
		log.WithInstrumentationAttributes(attribute.String("language", "go")))
	for i, e := range batch {
		var r log.Record
		r.SetTimestamp(at.Add(time.Duration(i)))
		r.SetObservedTimestamp(at.Add(time.Second))
		r.SetEventName(e.name)
		r.SetSeverity(e.severity)
		r.SetSeverityText(e.severity.String())
		r.SetBody(attribute.StringValue(e.body))
		r.AddAttributes(e.attrs...)
		r.AddAttributes(attribute.String("fixture.tenant", fmt.Sprintf("%s/%s", tenant.account, tenant.project)))
		sc := trace.NewSpanContext(trace.SpanContextConfig{
			TraceID: trace.TraceID{0xab, 0xcd, 15: 0x12},
			SpanID:  trace.SpanID{0xef, 7: byte(i + 1)}, TraceFlags: trace.FlagsSampled,
		})
		logger.Emit(trace.ContextWithSpanContext(ctx, sc), r)
	}
	if err := provider.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
