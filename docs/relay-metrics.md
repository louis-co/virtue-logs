# Remote write delivery metrics

Scrape `GET /metrics` on [ovagent](agent.md). Each destination has its own
`url` label, numbered in flag order starting at `1:secret-url`.
`-remoteWrite.showURL` reveals the scheme and host, including an explicit
port. Paths, query strings, response bodies and transport errors never
become labels. Counters reset on restart. A recovered packet starts a new
delivery attempt.

## Reading a delivery

For a block that receives HTTP 503, loses the connection on its next
attempt and succeeds with HTTP 204, the destination records one `503`
and one `2XX` response, one transport error, two retries and one sent
block. To count completed attempts, add HTTP responses and transport
errors. Adding retries again would count some attempts twice.

The following counters use the [vlagent remote write metric names](https://docs.victoriametrics.com/victorialogs/vlagent-metrics/#remote-write-metrics).

| Counter | When it increases |
| --- | --- |
| `vlagent_remotewrite_requests_total` | Once per receiver HTTP response. The `status_code="2XX"` series starts at zero and groups all 200–299 responses. Other codes such as `503` appear individually on first use. |
| `vlagent_remotewrite_errors_total` | A receiver request fails without a response, including connection failures, DNS errors and timeouts. Local spool failures and OAuth token requests are excluded. |
| `vlagent_remotewrite_retries_count_total` | A worker starts another delivery attempt for the same block after a receiver failure, once backoff and any rate limit wait have ended. |
| `vlagent_remotewrite_blocks_sent_total` | A worker finishes removing a successfully acknowledged block from the spool. Coalesced packets count as one block. |
| `vlagent_remotewrite_bytes_sent_total` | Compressed payload bytes of those blocks, excluding spool headers. |
| `vlagent_remotewrite_send_duration_seconds_total` | A block reaches a successful or configured terminal response. The elapsed seconds include retries and backoff from the first receiver attempt, excluding subsequent local spool cleanup. Parallel workers contribute independently. |
| `vlagent_remotewrite_rate_limit_reached_total` | A send has to wait for bandwidth. A worker that wakes and has to wait again counts only once for that attempt. |
| `vlagent_remotewrite_packets_dropped_total` | Packets discarded by policy, including optional overflow and HTTP 400 or 404 with `-remoteWrite.dropInvalid`. By default both statuses trigger retries. |

The gauges `vlagent_remotewrite_queues` and `vlagent_remotewrite_rate_limit`
give the configured workers and bytes per second for that destination.
Zero bytes per second means unrestricted delivery.

## Distinguishing local and remote outcomes

The existing `vlagent_remotewrite_retries_total` counts retries as soon
as they are scheduled, including local preparation failures. A shutdown
or optional eviction during backoff can prevent the retry from starting.
`ovagent_remote_last_http_status` is zero when no HTTP status was available.

The HTTP counter can advance before local cleanup finishes. A failed
unlink retries cleanup without resending. A revoked optional claim cannot
confirm a replacement packet. Cancellation itself adds no HTTP response
or transport error, even if the receiver already stored the original
request. See [queue loss and uncertainty](agent-queue.md#monitor-loss)
for the pending, drop and overflow counters.
