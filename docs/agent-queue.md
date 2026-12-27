# Remote queue overflow in ovagent

By default every destination is required. When any required queue runs out of
room, the agent rejects the entire new sink batch before publishing any copy.
HTTP senders can see 503 and file readers retry from their last checkpoint.
Existing queued packets stay on disk. A successful insert still waits for
local sync. Remote delivery is asynchronous and a lost acknowledgement can
cause duplicates.

## Keep a recent copy at a secondary receiver

Use `drop-oldest` only for a replica where gaps are acceptable. This example
keeps the first URL required and gives the second URL a small rolling backlog.

```sh
ovagent \
  -tmpDataPath=/var/lib/ovagent \
  -remoteWrite.url=http://127.0.0.1:9428,http://127.0.0.1:19428 \
  -remoteWrite.overflowPolicy=reject,drop-oldest \
  -remoteWrite.maxDiskUsagePerURL=256MiB,32MiB \
  -remoteWrite.maxBlockSize=1MiB
```

Options pair with URLs by position. Repeated flags and comma lists work.
An omitted or empty policy selects `reject`. The second receiver can be
offline or its queue full while the first continues to accept logs.
Explicit flush and shutdown still try to drain **all** retained packets.
A shutdown deadline alone leaves the remainder on disk and logs a warning. A simultaneous storage failure still causes a nonzero exit. A failed publication sync
or overflow cleanup can leave a persistent error even after delivery. In
that case a flush or shutdown reports failure even with zero pending packets.

- Each optional replica requires its own explicit positive byte budget.
  Keep at least one required replica with ordinary retries. Startup rejects
  all-optional configurations and combinations with `-remoteWrite.shardByURL`,
  `-remoteWrite.dropInvalid`, tracked [mirror control](mirror.md) or a nonzero
  `-remoteWrite.flushInterval`. A coalesced request cannot be retired one
  packet at a time. The same restrictions apply to programmatic configurations,
  including `DropInvalid` on any destination.
- Multiple workers may deliver out of order. They share the destination's
  rate limit. An optional packet evicted while waiting for bandwidth costs
  no rate allowance. Once a send attempt starts, it consumes its allowance
  even if canceled. A slow receiver can still lose every race with eviction.
- The queue keeps whole packets in local publication order, independent of
  event timestamps. A batch can span packets. When space runs out, the newest
  packets that fit survive, even within one batch. An individually oversized
  packet is skipped on that replica without displacing older deliverable
  packets. Choose a budget comfortably above the largest compressed packet.
  An input record exceeding the uncompressed block or JSON line limit
  fails the sink write. The file and pod collectors check beforehand and
  can use an independent [quarantine](agent-quarantine.md). For example, with 300 bytes available, a 125-byte
  backlog followed by 220- and 150-byte packets leaves only the last 150.
  Keeping the 125-byte packet would skip a newer packet that could fit alone.
- A URL's default byte budget is 256 MiB. Zero selects that same default.
  To deliberately remove the byte limit from the first URL above use
  `-remoteWrite.maxDiskUsagePerURL=unlimited,32MiB`. The 32,768 packet limit
  per URL, block limit, checksum and disk error handling remain active.
  Monitor free disk space and use a dedicated volume or filesystem quota.
- Budgets count compressed bytes plus a 20-byte header per packet. Allow
  room for allocation overhead, directories, eviction records, checkpoints
  and temporary writes. New packets are synced before old ones are deleted,
  so one additional optional queue budget can be in use during replacement.
  An actual disk failure can still stop ingestion on the shared volume.

## Restart and delivery uncertainty

Keep the same URL, tenant and policy together when reordering flags. Drain
a destination before changing its policy. The agent refuses to reinterpret
pending required files as optional or vice versa. Lowering a budget while
`drop-oldest` remains enabled can discard older packets at startup. Recovery honors any previously recorded eviction first. It skips packets that no longer fit individually, then keeps the newest consecutive set of remaining packets within both limits. With a new budget of 138 bytes, a 138-byte packet followed by a 198-byte packet retains the first packet.

Existing required OVA1 files keep their original identities. Adding a new
optional destination starts it with an empty backlog. It receives future
writes only. For older optional batches without eviction records, recovery
can enforce the current limits only against packets still present on disk.

Before replacing optional packets, the agent checks their checksums. It
writes a checksummed `.evict` record identifying the last old packet to
remove for each affected replica. It syncs these records with the new
packets, publishes the batch by directory rename and syncs the parent.
Only then does it retire old claims. Each record stays until the old files
are durably removed, even if the replacement has already been delivered.
The write waits for cleanup and its syncs before returning success.

After a crash the agent validates the records and affected optional packets
before starting workers. It finishes the recorded removals even if the
budget increased. Invalid records or a missing optional destination prevent
startup. A failed sync after publication or failed overflow cleanup stops
further writes until restart. Inspect the filesystem before restarting and
leave the records in place. Recovery syncs the latest surviving batch and
the spool directory before starting delivery, even when the last record
has already disappeared. A visible record requires syncing every surviving
batch directory.

A late response cannot remove a replacement. Cancellation cannot undo a
POST already received by the server. Retrying an uncertain local commit
can also produce duplicates at required receivers.

## Monitor loss

Use the `url` label on `/metrics` to distinguish destinations, for example
`2:secret-url`. Counters reset with the process. Pending gauges include
recovered data. A scrape can miss increments just before a crash.

| Metric | Meaning |
| --- | --- |
| `ovagent_queue_rejected_rows_total` | Rows refused across the entire sink batch because a required queue was full |
| `vlagent_remotewrite_pending_packets`, `vlagent_remotewrite_pending_data_bytes` | Retained backlog including active claims |
| `ovagent_remote_capacity_bytes` | Configured budget, zero for explicit unlimited mode |
| `vlagent_remotewrite_{packets,rows,bytes}_dropped_total` | Local policy discards, including invalid-response drops when enabled. Only the row counter includes receiver-reported skips |
| `ovagent_remote_overflow_{packets,rows,bytes}_total` | Subset discarded locally by overflow, including oversized packets never staged |
| `ovagent_remote_overflow_uncertain_{packets,rows,bytes}_total` | Subset of overflow discards where delivery cannot be excluded. Includes any attempted send and recovered packets with unknown attempt history |

Braces in the table stand for three separate metrics. Discarded bytes use
the compressed on-disk packet size including its header. Do not add the
uncertain counters to the totals or interpret a local discard as proof that
a receiver lacks the event.
