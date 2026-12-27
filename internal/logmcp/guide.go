package logmcp

import (
	"cmp"
	"slices"
	"strings"
	"unicode"
)

// Short original reference entries travel in the binary. The URLs are
// citations only. No documentation query makes a network request.
type guideEntry struct {
	Title   string `json:"title"`
	Text    string `json:"text"`
	Example string `json:"example"`
	Source  string `json:"source"`
}

const docsBase = "https://docs.victoriametrics.com/victorialogs/"
const syntax = docsBase + "logsql/"

var guide = []guideEntry{
	{"LogsQL query syntax", "Start with * or a filter. Pipes transform the matching rows in order. Use fields for explicit projections, sort for order, then limit for samples.", "error | fields _time,app,_msg | sort by (_time desc) | limit 20", syntax + "#query-syntax"},
	{"Word, phrase, prefix and substring filters", "A term searches _msg at word boundaries. Use quotes for phrases, err* for word prefixes and *err* for substrings inside words. Match exact values with :=.", "level:=error (timeout or \"payment failed\")", syntax + "#filters"},
	{"Case and regular expressions", "Wrap text in i() for case-insensitive matching. The ~ operator accepts a quoted RE2 expression. Quote special characters before interpolating them into LogsQL.", "i(timeout) path:~\"^/orders/\"", syntax + "#regexp-filter"},
	{"Time filters and UTC offsets", "Use _time:15m to search recent events. Mixed brackets specify inclusivity. A duration comparison such as _time:>1h selects older events. Prefer explicit UTC times for investigations.", "_time:[2026-06-01T12Z,2026-06-01T13Z) level:=error", syntax + "#time-filter"},
	{"Log streams and labels", "A stream groups events by selected low-cardinality fields. Use braces to match stored stream labels. Ordinary fields with the same name may hold different values.", "{app=\"cart\",zone=~\"west|east\"} level:=warn", syntax + "#stream-filter"},
	{"Fields and facets", "Use field_names to discover fields, field_values for a known key, or facets for frequent values. A field:* condition asks for a nonempty value. Prefix field names can search nested keys.", "k8s.*:checkout trace_id:* | fields _time,app,trace_id", syntax + "#searching-over-multiple-fields"},
	{"Statistics, count and rates", "The stats pipe reduces events to groups. Conditional aggregations count selected events alongside the total. Use stats_query for an instant vector or stats_query_range for a matrix.", "* | stats by (app) count() total, count() if (level:=error) errors", syntax + "#stats-pipe"},
	{"Latency and quantiles", "Compare numeric measurements with a range filter. Grouped quantiles and histogram buckets describe distributions. Verify the unit stored by the source.", "ms:* | stats by (app) quantile(0.95,ms) p95, max(ms) slowest", syntax + "#stats-pipe"},
	{"Hits and time series", "Use hits to count rows per interval. A step of 1m is useful for short incidents. Add a field array such as [\"level\"] for groups. Use a bounded window and enough step to keep the number of buckets manageable.", "* | stats by (_time:1m,level) count() events", docsBase + "querying/"},
	{"Trace and request investigation", "Use compare_counts for the two halves of a selection. Follow one trace_id, request_id or user_id with investigate. Set include_message to false for metadata only. Compare the sampled timeline with grouped counts. Missing rows in a sample cannot prove an event never happened.", "trace_id:=\"example-id\" | fields _time,service.name,level,_msg", docsBase + "logsql-examples/"},
	{"Subqueries and correlation", "Use in() with a subquery ending in fields or uniq selecting one field. Both selections run in the authorized tenant. The outer expression can recover successful events for the same users.", "user_id:in(level:=error | fields user_id)", syntax + "#subquery-filter"},
	{"Parsing JSON and logfmt", "Use unpack_json or unpack_logfmt on structured strings, followed by filter to search the extracted fields. Ingested structured objects can already expose dotted field names.", "* | unpack_json | filter status:>=500", syntax + "#unpack_json-pipe"},
	{"JSON lines ingestion", "Use /insert/jsonline for newline-delimited JSON events. _time carries the timestamp and _msg carries the primary message. Select stable labels with _stream_fields.", "{\"_msg\":\"order accepted\",\"app\":\"cart\",\"status\":201}", docsBase + "data-ingestion/"},
	{"OpenTelemetry OTLP logs", "Send logs to /insert/opentelemetry/v1/logs. Resource attributes define the default stream. Trace and span IDs are lowercase hexadecimal. Check the consistent-prefix setting before selecting service.name.", "service.name:=cart trace_id:* | fields _time,trace_id,span_id,_msg", docsBase + "data-ingestion/opentelemetry/"},
	{"Grafana Alloy and Loki push", "Use /insert/loki/api/v1/push for Snappy protobuf or Loki JSON streams. Structured metadata belongs to the event. Stream labels belong to the source.", "{job=\"storefront\"} | fields _time,app,_msg", docsBase + "data-ingestion/promtail/"},
	{"Tenants and authorization", "The tenant consists of AccountID and ProjectID. The MCP operator fixes a default tenant and can explicitly allow others. The upstream authorization policy still controls access and hidden fields.", "7:9", docsBase + "#multitenancy"},
	{"Live tail and the terminal client", "The vlogscli command follows events via the tail endpoint. The MCP tools use bounded reads. Select _time and _msg for a compact terminal view.", "\\tail level:=error | fields _time,_msg;", docsBase + "querying/vlogscli/"},
	{"Storage limits and retention", "Retention controls how long the server keeps events. The flags tool returns selected safe settings only when authorized. Reduce time and field scope when a query exceeds a memory or execution budget.", "_time:15m | fields _time,_msg | limit 25", docsBase + "#list-of-command-line-flags"},
}

func searchGuide(text string, limit int) []guideEntry {
	terms := strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' })
	type match struct {
		entry guideEntry
		score int
	}
	var found []match
	for _, entry := range guide {
		title := strings.ToLower(entry.Title)
		body := strings.ToLower(entry.Text + " " + entry.Example)
		score := 0
		for _, term := range terms {
			if strings.Contains(title, term) {
				score += 4
			}
			if strings.Contains(body, term) {
				score++
			}
		}
		if score > 0 {
			found = append(found, match{entry, score})
		}
	}
	slices.SortStableFunc(found, func(a, b match) int { return cmp.Compare(b.score, a.score) })
	out := make([]guideEntry, min(limit, len(found)))
	for i := range out {
		out[i] = found[i].entry
	}
	return out
}
