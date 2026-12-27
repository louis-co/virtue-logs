# Reading immutable storage parts

Open VLogs applies the [VictoriaLogs filesystem flags](https://docs.victoriametrics.com/victorialogs/#command-line-flags) to local part reads. Both the row and column query paths use these settings. They also apply to the history portion of live tails. Set the flags on each process that owns local storage. Restart it to change the settings.

| Flag | Default | Effect |
| --- | --- | --- |
| `-fs.maxConcurrency` | 16 × Go's available CPU parallelism, capped at 256 | Limits simultaneous part file reads per database. A value of 0 selects the default. Negative values fail startup. |
| `-fs.disableMmap` | `false` on 64-bit Linux and macOS | Set to `true` for positional reads only. Other targets, including 32-bit builds, always use positional reads. |
| `-fs.disableMincore` | `false` | Set to `true` to skip residency sampling of mapped pages. The mapping may then block on a page fault. |
| `-fs.disableAdviseRandomRead` | `true` | Keeps normal readahead. Set to `false` to request random-read hints for selective queries. |
| `-filestream.disableFadvise` | `false` | Set to `true` to skip the sequential and cache hints on large background rewrites. |

## Read behavior

In automatic mode, a scalar count with literal equality tests can read narrow columns from multiple parts concurrently. The reader counts one part first. When it reads physical bytes and the remaining projections are small, it can borrow up to seven additional workers shared across the database. This stays within both the CPU and filesystem concurrency settings. A warm initial part, an explicit reader setting, wide columns or busy workers keep the scan serial. Pending writes and sealed parts always come from a single snapshot.

A scan opens a part when it first needs a physical column. A skipped block, constant value or decoded [cache hit](operations.md) can avoid opening a file. The concurrency limit covers part index reads, query reads and compaction input. Time waiting for a query read slot is cancellable. The reader releases the slot before handing rows to a caller. This also allows a query callback to start a nested read at a limit of one.

The first exact lookup on a resident high-cardinality text vector can build an in-memory Bloom filter. It reserves about one byte per row within the decoded cache budget. It skips definite misses, including on pending packed batches. Every possible match still goes through the original predicate. Word and substring searches ignore this filter.

A [positional read](https://pkg.go.dev/os#File.ReadAt) copies the requested bytes into a private buffer. The first 16 small reads in a 1 MiB region use this path. Subsequent requests up to 16 KiB that fit within the region can use a read-only mapping. Each scan holds at most one window, and a database has at most 64 MiB of windows or one per read slot, whichever is smaller. When the mapping budget is busy, the scan continues with positional reads.

By default the reader samples page residency once per window using [mincore on Linux](https://man7.org/linux/man-pages/man2/mincore.2.html) or [mincore on macOS](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/mincore.2.html). A column touching a page reported cold goes through a positional read so the Go scheduler can run other work during disk I/O. A sample is only a point-in-time observation. A mapping or residency check failure selects positional reads for the rest of the part scan.

- On Linux the opt-in random hints are `FADV_RANDOM` and `MADV_RANDOM`. Large rewrites request `FADV_SEQUENTIAL` and `FADV_NOREUSE`. The latter has page-replacement semantics on [Linux 6.3 and later](https://man7.org/linux/man-pages/man2/posix_fadvise.2.html).
- On macOS random reads disable readahead for the open descriptor and request `MADV_RANDOM` on its mappings. Large rewrites request [`F_NOCACHE`](https://developer.apple.com/library/archive/documentation/System/Conceptual/ManPages_iPhoneOS/man2/fcntl.2.html).
- Merges and deletion rewrites read parts of at least 4 MiB with a 128 KiB buffer for requests up to 32 KiB. Larger requests read directly. These operations use positional reads regardless of the mapping flags. Unsupported file hints are harmless.

The limit applies to active reads. Query workers, idle descriptors, decoded columns and the OS page cache have separate lifetimes. Write-ahead log sync, sealing, atomic manifest replacement, [snapshot publication and offline backups](backup.md) retain their own I/O paths.

## Failure handling

Keep published parts immutable. A query pins its snapshot through the last callback, including when a merge replaces a part. Mapping views never escape into returned rows or the decoded cache. A reader checks the file type and size on open. It copies mapped bytes under Go's [per-goroutine fault handler](https://pkg.go.dev/runtime/debug#SetPanicOnFault) and retries a failed copy through the file descriptor. This handles the [mapping fault caused by truncation](https://man7.org/linux/man-pages/man2/mmap.2.html). Both paths verify the same column checksums before decoding. A short read or checksum failure fails the scan. Values already in the decoded cache can be served without rereading the part.

Use `-fs.disableMmap` if the filesystem cannot support stable mappings. On older ZFS installations, check the [VictoriaLogs compatibility note](https://docs.victoriametrics.com/victorialogs/#command-line-flags) before enabling `mincore`. Set `-fs.disableMincore` or disable mapping entirely where necessary. For sparse selectors on high-latency storage, compare `-fs.disableAdviseRandomRead=false` with the default using representative data. Measure both query latency and background merge throughput.

## Reproduce the checks

```sh
go test -race ./internal/store ./cmd/open-vlogs -run '^Test(Read|StorageIO)'
go test ./internal/store -run '^$' -bench '^BenchmarkPartReads$' \
  -benchmem -benchtime=250ms -count=5
```

The benchmark opens, reads and closes a synthetic 8 MiB file for each iteration. It isolates storage access from decompression and query execution. The following medians in microseconds per scan come from five warm-file runs on macOS arm64, Apple M6, Go 1.26.12.

| Read pattern | Default | Positional only | Skip residency checks |
| --- | ---: | ---: | ---: |
| One 256-byte read | 10.57 | 10.44 | 10.55 |
| Eight sparse 1 KiB reads | 15.80 | 15.84 | 15.79 |
| 128 reads of 256 bytes | 69.47 | 70.48 | 53.54 |
| 512 reads of 512 bytes | 144.72 | 241.77 | 116.35 |
| 1,024 reads of 8 KiB | 620.12 | 722.27 | 504.27 |

The separate buffered merge case measured 462.73 µs with the default hints and 451.96 µs with hints disabled. The purpose of the hints is to limit cache pollution during a background rewrite. This isolated timing does not measure that impact on competing queries. Cold disks, network volumes and other operating systems need their own measurements.

## Part format

New parts use Open VLogs `OVL7`. Existing `OVL1` through `OVL6` parts remain readable in place. A manual merge rewrites eligible parts. A background merge can copy verified dense blocks from `OVL3` onward without re-encoding them. Before upgrading, follow the [backup procedure](backup.md) and [test your upgrade](benchmarks.md#upgrade-drill). Rolling back requires a backup readable by the previous server.

The file contains packed columns, optional token filters, one compressed binary index and a 16-byte footer. The footer contains little-endian compressed size, uncompressed size and an index checksum, followed by `OVL7`. From `OVL5` onward, CRC32C covers the compressed index, the two size fields and the format marker in that order. Earlier versions cover the compressed index alone. Column names are interned per file. The index fixes the end of the column area. Lengths must account for every byte before the index. Readers check the index CRC before decoding it and check each data column and out-of-line filter when reading it. [Backup verification](backup.md) visits every filter and column, including fields a normal query may skip.

- Each block has at most 4,096 rows. Time deltas, sparse values, constants, dictionaries and bit-packed unsigned integers retain their previous semantics.
- Scans keep wide unsigned integers in numeric form. The decoded cache reserves space for their text and offsets before the first reader needs them. Exact and whole-word decimal searches can compare the integers directly. Prefix, substring and regular-expression searches keep their text semantics.
- Fixed-width time counts use a block's first and last timestamps when the entire block fits a single bucket. Within a sorted block that crosses a boundary, the reducer searches for the next bucket among the exact matches. Calendar groups and unsorted pending writes use their regular timestamp path.
- The decoded cache can index up to 64 distinct dictionary values plus the missing code. A single lookup in a wider dictionary starts with the matching bitmap alone. The cache reserves space for this and the complete index before admission. Queries outside those limits compare the dictionary or the rows directly.
- For one-field `count_uniq`, a bounded range of canonical unsigned IDs can share a bitmap. Each group starts sparse and switches only once the charged keys cover the bitmap. Out-of-range and noncanonical values are distinct, so `0`, `00` and `+0` remain separate across parts and pending batches. The limit and query memory charges are unchanged. This optimization does not affect `count_uniq_hash`.
- A `labels` column stores the keys needed to reconstruct `_stream`. It is used only if every row reproduces the exact stream text from the same dense fields. Missing fields, unusual escaping and attributes that shadow a label keep the original identity. Where the proof holds, a conjunction of label conditions can use the underlying fields directly.
- A `mapped` dictionary records one code per source label value. The encoder checks every row, including missing values. Any disagreement uses an ordinary column for the entire block. Sources are independently stored label dictionaries, with no chains. The reader verifies the reconstructed row codes against a second checksum, even when the query requests only the dependent field.
- A `typed` column uses a presence bit per event plus the values of the present fields. It can store IPv4 addresses and sparse unsigned integers, UUIDs and hexadecimal identifiers. The encoder validates every occurrence and the decoder checks the original text, lengths and row positions with CRC32C. Zero remains distinct from an absent field.
- The UUID filter indexes the first eight-character word. An exact UUID or that word can rule out a block. Tests of the four- and twelve-character components still check candidate events. A positive filter result never substitutes for matching the original value.
- Canonical hexadecimal IDs and UUIDs may use a compact binary representation. A varying counter in a contiguous hexadecimal string can supply a block range. UUID word queries retain the semantics of each hyphen-separated token.
- A `message` column can store repeated `_msg` patterns and substitute values from other fields of the same row. For example, `no response after 251ms` can reuse `duration_ms=251`. The encoder checks the exact bytes, retains punctuation and line breaks, and stores incidental constant matches as literals. The reader verifies the column dependencies, expanded size and CRC32C of the reconstructed messages. A query that needs only `_msg` may read additional columns internally. They stay out of the result. For a whole-word search unaffected by decimal digits, the reader can test one representative per pattern if every substituted value consists of digits.
- Repeated text with varying digit runs may use a dictionary of templates and separate numeric or verbatim streams. The reader preserves padding, case, punctuation and exceptional rows. The original expanded size bounds decoding.
- A `words` column splits text on spaces or slashes within one block. A local dictionary holds up to 254 words. The writer groups codes by the preceding word, which keeps recurring phrases together for compression. Literal words, empty segments, case, repeated separators and omitted fields survive exactly. The reader bounds every code stream and checks a CRC32C of the reconstructed column. The token filter visits the dictionary and each literal. Both supported separators are token boundaries.
- Small dictionary filters stay in the index. Longer text uses a separate token filter when the filter costs at most one third of the packed column. Missing tokens can rule out a block. A possible hit always goes through the exact predicate. Punctuation-only text can require scanning. These filters share the bounded decoded column cache and its admission threshold.
- `* | block_stats` exposes `type`, `values_bytes` and `bloom_bytes` per column. File-level metadata, compression and constant sharing mean their sum can differ from file length.

The storage format is internal to Open VLogs. Use [ovmigrate](migration.md) to bring data from VictoriaLogs.

## Preparing a block

A single background writer can compress up to eight blocks concurrently, limited by GOMAXPROCS and 24 MiB of normalized source rows in a group. Each block still has an 8 MiB and 131,072-field limit. The group limit excludes the indexes, compressed output and compression scratch. Workers can reuse temporary transposition buffers up to 3 MiB each and output buffers up to 1 MiB each. No temporary buffer is referenced by a published block. An encoded column may use the unused tail of the output buffer. Its bytes become part of the file only after the writer chooses the shorter representation.

Automatic compaction combines small files after the requested checkpoints are durable. Writers can continue appending to the journal while the server builds the replacement. Publication takes the write lock again, retains any intervening checkpoints and records only the last sealed sequence. A crash before or after publication will replay later journal entries. Detach, retention cleanup, deletion, manual merges and shutdown wait for an active compaction. Explicit merges and deletions still block writes while each day is rewritten.

## Write log

Each UTC day has its own `active.wal`. A frame starts with a four-byte format marker, the payload length, its CRC32C and the CRC32C over the first twelve header bytes. The integer fields use little-endian byte order. The current writer assigns a monotonic eight-byte sequence ahead of the encoded body. Readers still accept the original `OWL1` layout with a sequence inside its compressed body.

- `OWL2` stores ordinary rows in a Snappy block. The per-row encoding includes timestamp, field names and values.
- `OWL3` handles packed batches. It records the tenant, dictionary of field names, timestamp deltas, repeated field layouts and value lengths in a control stream. The value stream concatenates the original bytes. Each stream is stored as raw bytes or S2, whichever is shorter. Replay rechecks dimensions, required and duplicate fields, timestamps, lengths and normalized sizes. It reconstructs owned packed vectors and assigns new in-process cache identities.
- Both formats use the same sync, checksum and sequence rules. A torn final append is trimmed to the last complete frame. A bad checksum, invalid frame or missing unsealed sequence fails recovery. Keep the original files for diagnosis. The manifest records which sequences are already durable, so replay cannot double-count a retained prefix.

### Sharing a disk sync

Concurrent local writers targeting the same UTC day can share one disk sync. A group takes up to 128 transactions. The usual limit is 4 MiB of normalized bytes. When more than eight prepared transactions overlap, the current group can expand to 12 MiB. A new group can reuse this limit for the same day if the prior commit observed that much overlap and finished less than 4 ms ago. Larger individual transactions keep their original frame boundaries. Checksums and sequence numbers still cover individual transactions. The default `sync` mode publishes the rows only after the write log has synced. The first request and serial traffic have no coalescing delay.

On a busy day, the next group can briefly wait for concurrent clients to rejoin after receiving the previous response. The wait is enabled only if the last successful commit took at least 500 µs, completed less than 4 ms ago, and the projected request sizes still fit. The timer is one fifth of the last commit time, capped at 600 µs. A leader already queued during the prior sync can use twice this interval. A full group, a change of day, a larger batch that no longer fits, or cancellation of the leader ends the wait early. This is a scheduling allowance. Actual completion also depends on OS scheduling, disk latency and other writers. The timer runs outside the database lock. Buffered mode bypasses the queue.

Compare `open_vlogs_wal_transactions_total` with `open_vlogs_wal_syncs_total` over the same window to measure how many transactions shared each sync. To measure request throughput, compare the [HTTP benchmarks](benchmarks.md) at the same writer count, batch size and durability.

Reproduce the codec comparison using `go test -run '^$' -bench '^BenchmarkWALPackedVsOWL2$' -benchmem ./internal/store`. This measures CPU and allocations for individual frames. The HTTP benchmark also includes disk synchronization and network handling.
