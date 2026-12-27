# File rotation and JSON detection

For migrations, compare the vlagent guides to [log rotation](https://docs.victoriametrics.com/victorialogs/vlagent/#log-rotation) and [metadata and fields](https://docs.victoriametrics.com/victorialogs/vlagent/#metadata-and-fields). See [agent configuration](agent.md) for the full flag list.

## Rename and reopen

Prefer rename with `create` or `nocreate`. Have the writer reopen the file and keep the renamed file uncompressed in the same directory until collection finishes. Copy-truncate can lose writes between polls.

Open VLogs drains complete records from the old handle before reading its replacement. Each pass reads a bounded window, so a backlog of 513 plain lines takes at least two passes. Other open paths can still make progress.

Each successful queue flush advances the local checkpoint, including automatic flushes within a single read. If the queue refuses a later flush, the replacement waits and the collector retries the unaccepted records. Multiline checkpoints follow complete events. When one CRI stream has a pending fragment, the collector re-reads from the last complete boundary to reconstruct it. It skips previously accepted events only if the replayed bytes and event boundaries still match.

Delivery is at least once. The collector saves checkpoints at the end of the pass, including after a queue refusal. Queue acceptance and checkpoint persistence are separate operations. A crash between them can repeat records.

An open renamed handle can receive late writes. Once it reaches EOF, the replacement can proceed if a slot is available. A partial last line waits for a newline until both the rotation and the last observed change are at least `-fileCollector.rotationWait` old (default 1m). At that point the collector releases the handle without emitting the partial line or moving its checkpoint past it. For interleaved CRI streams, the collector checks for a safe checkpoint after multiline grouping. If a full read window has no such boundary, it releases the held group. A partial fragment still unfinished at that limit is counted as skipped. A later full frame can arrive as a separate record. Writes arriving after an earlier drain can appear after replacement records.

With `-fileCollector.maxFiles=1`, the old handle occupies the only slot until retirement. A temporary file-limit status can persist until the next discovery pass. Leave room for overlapping rotations and all simultaneous live paths.

## First discovery

Use [`skipExisting`](agent.md#files) when deploying a collector to nodes that already contain historical data. It takes a separate end position as it opens each file. It does not establish a common timestamp across the node. A failed Kubernetes list, unreadable directory or too few file slots prevents the initial scan from committing any positions. A new full scan can skip bytes written during the failure, so fix readiness before relying on capture. A missing literal path can be discovered later.

The collector saves the complete set, including an empty set, before reading more bytes. If saving fails, the running collector holds the sampled offsets and retries the save first. Restarting before any save succeeds repeats initial discovery. Wherever reliable creation times are available, they distinguish reused inodes even when the preceding content matches. Other filesystems depend on the saved fingerprint.

Point a wildcard at an actual directory. If the root is a symlink or file, `/ready` returns 503 and `ovagent_collector_paused` reports `glob_root` until the next successful scan. On macOS the standard `/tmp` and `/var` aliases are recognized. After initialization, other independent file patterns continue collecting. For Kubernetes the whole discovery must succeed.

## Restart and recovery

Keep the checkpoint directory across restarts. For a renamed file outside its glob, recovery requires the original directory, a matching device and inode, and evidence that the file is the same one. A discovered regular file waiting behind an older rotation can still have offset zero. The collector fingerprints up to its first 128 bytes without advancing that offset. Once reading advances, the fingerprint covers up to 128 bytes before the checkpoint.

When every slot is occupied, the collector can remember up to 4,096 waiting regular files by their original name, device, inode and subsecond creation time. This also covers an empty replacement that temporarily yields its slot to an older file. On recovery it verifies the creation time against the open handle and switches to a content fingerprint as soon as bytes are available. The open-file limit still applies. A quiet live checkpoint gets refreshed even while the file waits.

This fallback needs a filesystem with reliable creation times, including Linux support for `statx` birth time. It does not apply to Kubernetes discovery, `startAtEnd`, an old checkpoint with no identity, ordinary empty files that never waited for a slot and have no saved creation time, or files beyond the waiting limit. A file rotated between polls without ever being discovered can still go missing. Investigate file-limit warnings and keep rotations for longer than the maximum expected backlog.

The old file gets priority over its replacement even with one slot. An unchanged retired tail stays closed in memory. After restart it may wait through another idle interval. A later append can complete that line while the file and its checkpoint remain recoverable. Even if the glob also matches the rotated name, recovered records retain the original file label and the handle retires again after the idle interval. When several rotations await recovery, the collector uses the discovery order saved in new checkpoints. A checkpoint written by older versions still loads, but cannot reconstruct that order. A known regular file retains its original rule, tenant and file label while that rule remains eligible. This includes a sibling glob that matches only the rotated name or excludes the live name. A second hard link cannot take over an existing live file. If the original rule explicitly excludes the new name and a different rule accepts it, only unread bytes pass to the new rule. After restart that handoff requires a matching fingerprint. A reused inode with different contents starts as a new file.

The collector refreshes checkpoints for quiet live files daily. Missing files lose their checkpoints after seven days.

[Docker pod links](docker-log-links.md) have separate validation rules. The agent can drain an open handle while the link remains authorized for the same container. It never searches the Docker data directory for rotated siblings.

## Application JSON and runtime envelopes

Given this ordinary file record

```json
{"message":"primary","log":"fallback","time":"2026-08-03T12:00:00Z","stream":"stdout","request_id":"r1"}
```

the default message is `primary`. The row keeps `log`, `stream` and `request_id`. It uses the supplied time and the default `file` and `hostname` stream labels. The message candidates are `message`, `msg`, then `log`. The time candidates are `time`, `timestamp`, then `ts`.

Ordinary files recognize a Docker envelope with a string `log`, a `stdout` or `stderr` stream, an RFC 3339 timestamp in `time` and optional `attrs`. Additional top-level fields select application JSON. An application emitting exactly the Docker shape is indistinguishable from a runtime record. Docker envelopes and CRI records expose `output_stream`. Kubernetes pod collection continues to expect runtime framing and allows Docker envelope extensions.
