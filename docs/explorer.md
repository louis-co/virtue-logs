# Investigate a log interval

Open [the local explorer](http://127.0.0.1:9428/select/vmui/) with the server running. Start from your own tenant or [try the isolated checkout incident](http://127.0.0.1:9428/select/vmui/?sample=1&view=overview). The application, fonts and icons are served by the same binary.

[Open a VictoriaLogs bookmark](integrations/vmui-links.md) by keeping its entire `/select/vmui/` path and fragment on this server. A link that requests a different tenant asks for confirmation before searching.

## Check which tenant answered

An [authorization proxy](https://docs.victoriametrics.com/victorialogs/security-and-lb/) can replace the tenant headers before forwarding a search. Explorer checks the [AccountID and ProjectID response headers](https://docs.victoriametrics.com/victorialogs/querying/) before displaying the data. When the server returns a different tenant, the workspace badge, next requests, query history, saved searches and copied link use that tenant. Previous history and saved searches stay in their original workspace. A confirmed VMUI tenant switch remains temporary.

Both IDs must be unsigned 32-bit decimal integers. Explorer checks error responses too. It can display successful responses from older servers that omit both IDs, but skips history when no response confirms the workspace. A partial or malformed pair, conflicting responses for one search, or a mismatch with a pinned tenant clears the results and stops auto refresh.

The badge can change while a search is running. Until the initial requests agree on a new tenant, its results are read-only. Explorer waits to enable filters, save the change, update the link and record history. If **Show logs** replaces a pending search, the new requests must confirm the change. Cancelling a pending change clears its results and restores the last confirmed tenant.

Starting a search clears the previous results before Explorer checks the time range. If the range is invalid, the previous Overview is unavailable for copying or downloading. A syntax error can still confirm a tenant change, including during **Live tail**. Explorer shows the server's error in the workspace that answered.

When **Check connection** detects that the server added, changed or removed a tenant pin, Explorer cancels the old search and starts a fresh `*` query, even if the badge already shows that tenant. Removing the pin restores the selection you made or opened from a link, even after a reload. **Copy link** shares only the effective tenant.

Proxies must preserve `X-Open-VLogs-Workspace: sample` on both requests and responses for the sample workspace. Sample responses may omit both IDs. If present, the pair must be `0:0`. Explorer rejects sample responses without the marker and tenant responses with it.

## Explore volume without loading logs

In **Logs**, **Groups** or **JSON**, choose **Hide logs** beside the result controls. On narrow screens, use the crossed-out eye. Press Enter or Space on the focused button to toggle it. The chart expands, even if you previously collapsed it. You can still filter by fields, labels or streams, change the grouping, zoom, pan and refresh.

Explorer discards the current page and stops requesting rows from `/select/logsql/query` while logs are hidden. The volume and filter requests continue, including during auto refresh. **Copy link** includes `hide_logs=true`, which also works in a VMUI query bookmark. **Show logs** loads the first page for the chart's current query and bounds. An unsubmitted edit stays in the editor. You can save that draft without running it or changing the chart. The previous chart visibility preference applies again.

**Stats** and **Overview** keep their own results and requests. Returning to a log view restores the visibility choice. Starting **Live tail** or opening a breakdown from **Overview** shows logs.

## Overview

Choose **Overview** to inspect all matching events in the selected interval. This view, the log volume chart and the filter sidebar use the selector before the first pipe. For instance, `level:=warn | limit 1` still describes all warnings. Opening a breakdown replaces the current pipeline with the displayed analysis or drill-down query. Use **History** to recover a previous query.

- **Events** compares the selected interval against the immediately preceding interval of the same duration. A prior count of zero has no percentage change. All time and selectors containing `_time` omit this comparison. Relative time within the selector could otherwise exclude the comparison interval.
- **Active streams** counts groups of the returned stream ID and label set. The stream cards rank the eight busiest streams, show up to eight with just one or two events, and find streams with the most distinct nonempty messages. Click a stream to inspect its events using its ID.
- **Errors & critical** counts each event once when `level`, `severity`, `severity_text`, `log.level` or `priority` begins with err, fatal, crit, alert, emerg, panic or severe, ignoring case. Click the number to inspect or edit the rule.
- **JSON volume** measures UTF-8 bytes in the LogsQL `pack_json` representation of visible fields, including metadata. The size distribution shows the largest event and uses inclusive lower and exclusive upper bounds. This measure differs from wire traffic and compressed disk usage.
- **Repeated message patterns** groups messages after `collapse_nums prettify`. This is a heuristic. Open a pattern to check the original messages before acting on a count.

The arrow on each card opens its LogsQL query in the editor with the same time bounds. The cards use normal tenant-scoped query requests, with up to two breakdowns loading concurrently. The time bounds are fixed, but new arrivals or deletes can change counts between requests. Check the partial response banner when a storage node is unavailable. A failed breakdown shows its own error. **Export results → Download overview JSON** includes the selectors, intervals, results and any errors. Exports and shared links may contain sensitive log data.

## Select fields, labels or entire streams

**Fields** uses the values on the event. **Labels** uses the original stream labels. If metadata from a Loki event overwrites `app`, the label and the field can differ. Open or expand the event to inspect both. Green layers identify stream-label filters, including in **Surrounding logs** and above the chart. Each filter chip shows the generated LogsQL in its tooltip.

In **Labels**, find a name or a loaded value, expand a label, then search its values. Choose **Hits** or **Name** to change the order. Choose it again to reverse it. Use the pin icon to keep active choices at the top. Select multiple allowed values of one label to match any of them. Different labels and exclusions each narrow the results. **Any value** checks for a nonempty label. Click an active choice again to clear it. The picker omits its own choices when loading alternatives, while preserving the other filters and access policy.

Lists show 30 items at a time. When there are more than 1,000 values, narrowing the search requests a case-insensitive server-side substring match. The explorer requests exact counts before truncation with `include_total=1` on the stream field APIs. If the query reaches its memory limit, the picker falls back to bounded discovery. A dash means an exact hit count is unavailable. In **Streams**, search the label text to see up to 300 of the busiest matching streams. Selecting a stream uses its exact ID, so a stream with extra labels remains separate and an unlabelled stream is selectable.

## Time windows and time zones

The UTC offset next to the time picker opens **Time zone & query range**. Choose `local`, `UTC` or an IANA name such as `America/New_York` or `Asia/Kathmandu`. Shared links name the effective zone. The time picker, chart and event table display local civil time. Exports keep the stored timestamps. An interval crossing a daylight saving transition shows the offset at both ends. The chart API accepts a single fixed bucket offset, so it uses the offset at the interval start even if the clock changes later in that interval.

**Custom range** uses the selected zone, including its rules on the selected date. Nonexistent spring times are rejected. For a repeated autumn time, choose the earlier or later occurrence. The custom picker accepts milliseconds. The end is exclusive.

By default, a query such as `_time:1h offset 90m` controls the explorer interval. The server resolves the filter once and supplies its clock instant and exclusive end via `/select/logsql/query_time_range?include_bounds=1`. Follow-up requests use that instant so a relative offset applies once, and exact nanosecond bounds survive paging and exports. A lower bound without an end runs up to the evaluation time. An upper bound alone uses the selected duration ending there. Repeating hour or weekday filters keep the picker interval.

To narrow the view further, zoom or choose a time range. To resume following the query, open the time menu and choose **Follow query time**. Uncheck **Follow the LogsQL _time filter** in time zone settings to keep the picker independent.

## Group logs and compare series

The **Group by** selector above the chart and the selector on **Groups** work independently. You can chart severity, group the current page by service and read messages with their region and trace ID. Both selectors offer ten recent fields for the current workspace, fields on loaded rows, then the rest of the server's field list as it arrives. **None** removes the grouping.

- In the chart menu, choose bars or lines. For grouped bars, choose stacked or side by side. Set the series limit to any integer from 1 to 100. **Other** combines all remaining values. The chart counts the entire selected interval before pipes.
- In **Groups**, use the columns button to select display fields and sort groups by name, event count or first appearance. Messages appear without a prefix. Other values display their key. An event missing every selected field shows a dash. With only `_msg` selected, an event without a message falls back to its fields. A numeric OpenTelemetry `severity_number` from 1 through 24 takes precedence over the severity text for the group badge.
- A group's open or closed state is remembered per tab and tenant through refresh and reload. The chart visibility preference persists across tabs. A shared link includes both grouping choices, the series limit, chart mode, wrapping, group order, selected fields, and table widths. Browser-local preferences stay local.
- In the table and group field picker, use **Select all** or **Clear** to change just the matches of a search. The arrows change field order. Table headings also support dragging and resizing.

## Browser settings

Open the gear icon or **Workspace navigation → Explorer settings** to change row density, wrapping, ANSI colors, Markdown link rendering or the installation's tab icon color. Only explicit Markdown links to HTTP or HTTPS destinations become clickable. They open in a separate tab. Raw HTML, images and other schemes stay text. ANSI rendering accepts numeric SGR sequences for colors, weight, italics and underline. These settings affect presentation only. The event's JSON retains the original message.

The page-size menu accepts 1 to 10,000 rows. Values above 1,000 ask for confirmation unless you disable the warning. A change to this preference applies to other tabs on the same site.

## Save what you see or export the whole query

Saved searches and history are local to this browser and scoped to the workspace. Tabs read the latest stored lists when you save or remove a search or run a query. Saving the same query again updates its name in that workspace.

The **Export results** menu separates two workflows.

- **Current page** saves just the rows loaded on this page. JSON and CSV use the displayed columns. In **Groups**, only the selected display fields are included. **Copy displayed fields** uses JSON Lines. To save every original field of the current page, choose **Export options → Page · all fields**. Check the partial-results warning before relying on a page.
- **Full query** sends the last executed query and its bounds again, without a page offset or page size. Explicit LogsQL pipes, including a `limit` in the query itself, still apply. Newly ingested or deleted events can change this result. The server requires every storage node and rejects `options(allow_partial_response=true)` for this export, even inside a subquery.

Choose **Export options** to name the file. Browsers that support the file picker can stream a full export directly to a file. Other browsers assemble the download locally before saving it. For large exports, use JSON Lines or [streaming CSV](query/csv.md) with an explicit projection such as `| fields _time,app,level,_msg`. CSV with dynamic columns or partial results enabled collects the matching rows under the query memory limit. Sorting and aggregating can also require memory before rows appear. Treat CSV from untrusted sources as text when importing it into a spreadsheet. **Stats** exports the returned measurements, and **Overview** exports the breakdowns and their queries.

### Completion checks

Ordinary `/select/logsql/query` clients continue to get CSV or JSON Lines. Clients that cannot read HTTP trailers can opt in to `stream_framing=1`. Expect `X-Open-VLogs-Framing: chunks-v1` and a binary stream of unsigned 32-bit big-endian lengths, each followed by exactly that many payload bytes. A nonempty block contains up to 1 MiB. Blocks can split rows and Unicode characters. Concatenating the payloads reconstructs the original file. Only a zero-length block followed by EOF signals successful completion, even for an empty file. Discard an unconfirmed export on an error, trailing bytes, a partial response, or EOF without the final block.

## Explore a slow search

Rows and volume load independently. For a bounded, splittable chart that times out or takes more than three seconds, the browser requests up to eight bucket-aligned intervals starting with the newest. The progress strip shows the number covered. **Explore loaded** narrows the search to those bounds. **Stop chart** leaves the event list intact. A timed-out row request gets one retry after the chart attempt finishes.

Each progressive update ranks groups across all intervals received so far. The full event total appears only at completion. The explorer avoids splitting requests that could change meaning when the time range changes, including membership subqueries and certain query options. If an interval exceeds 2,000 series, or the combined breakdown exceeds the browser's series or point limits, narrow the interval or remove grouping. The explorer does not combine local top lists into a misleading global ranking.

Click a bar to zoom into one bucket, drag to select several, Shift-drag to pan, or pinch with two fingers. With the chart focused, use the left and right arrow keys to pan by half a window, and **+** or **−** to zoom. **Zoom out** restores the preceding interval. Click a legend item to toggle its visibility, Shift-click to filter, or use right-click or **Alt + Enter** to copy, include or exclude the label.
