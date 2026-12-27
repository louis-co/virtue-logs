# Crash and repair across three Linux guests

[Run the drill](../tests/multihost/run.py) to check the [ovagent disk queue](agent.md), two independent Open VLogs servers with synced WALs, and [missing-only recovery](recovery.md). Everything written is synthetic. This is an opt-in virtualization test on Apple silicon. Running `go test` alone does not start the guests.

## Run offline

Use an Apple silicon Mac with Virtualization.framework, Python 3.9 or later with `lzma`, `cpio`, and the project's Go toolchain and module dependencies already cached. The harness builds the current checkout for Linux ARM64 with CGO and module downloads disabled. It needs no elevated privileges, credentials, Docker daemon or running services.

Provide a read-only SDK directory containing these files. Use trusted binaries and packages verified before the test.

- `vfkit` is the macOS ARM64 executable. The tested version was v0.6.4.
- `kernel` is the uncompressed ARM64 Linux Image. The tested Debian 13 cloud kernel was `6.12.117+deb13-cloud-arm64`, with ext4, virtio PCI and console built in.
- `root/usr/lib/modules/<release>/` contains the matching kernel modules in the Debian directory layout. Supply one release with `virtio-rng`, `virtio_blk`, `failover`, `net_failover` and `virtio_net` as `.ko.xz` files.
- `root/` also contains the extracted Debian ARM64 files from `busybox-static`, `e2fsprogs`, `libc6`, `libext2fs2t64`, `libcom-err2`, `libuuid1` and `libblkid1`. The image builder copies only the static BusyBox, mke2fs, its config and listed libraries. Keep the original library symlinks and targets. The guest [init](../tests/multihost/init) is exclusively for the generated initramfs.

Set `GUEST_SDK` to that directory. Run from the repository root with Go on PATH. Choose a short private output path for macOS Unix sockets, at most 63 bytes after resolving symlinks.

```sh
umask 077
work=$(mktemp -d "$HOME/ovlab.XXXXXXXX")
GOMAXPROCS=2 python3 tests/multihost/run.py "$GUEST_SDK" "$work"
```

Look for `PASS` and exit status zero. The first line names a fresh log directory. Its `timeline.txt` records VM launches, the intercepted write, kill statuses and boot count. Files ending in `.vm` record vfkit settings. Guest serial logs end in `.log`. Read the four relay logs in order, `1-new`, `1-recover`, `1-repair` and `1-verify`. Keep these logs private because they include local paths. The harness reaps its guests and removes the temporary disks, sockets, root and initramfs at exit, including on test failures.

## Isolation and failure model

Three guests run at once, each with 704 MiB of RAM (2,112 MiB total). Each boots an independent Linux kernel and mounts a private 128 MiB ext4 volume on `/data`. The replacement uses a fourth new volume. Only the first mount of a new image formats it. Subsequent boots check its identity file. No host directory or writable disk is shared.

The Python switch forwards Ethernet frames between three private Unix datagram sockets. It has no host IP interface, bridge, NAT or external uplink. Each guest has only loopback and the isolated `192.0.2.0/24` link, with no default route. Node 1 runs the [writer and verifier](../tests/multihost/driver.go) and a loopback-only relay. The relay copies each batch to nodes 2 and 3 over HTTP. Each server listens only on its own guest address.

The switch intercepts the next cleartext replica insert after a confirmed, drained prefix. It withholds that frame and kills the replica's vfkit process with SIGKILL. This makes the interrupted attempt unambiguous. Losing a reply **after** a remote commit could still cause duplicates. The writer continues during the storage outage and reboot, with a separate pause while the relay VM itself is killed and restarted. The host and its filesystem stay up. This exercise does not simulate physical disk failure, host power loss, damaged media or independent physical failure domains.

## Checks and observed counts

Each writer request must return HTTP 200, the intended tenant, the exact ingested count and zero skipped rows. The writer never retries. Each of tenants `7:9` and `7:10` receives 64 different events at nanosecond spacing. Sixteen occur three times apiece. A full unfiltered query compares JSON row multisets including timestamp, stream labels, message and fields. Only the opaque stream ID is removed, after checking its presence. The verifier also checks that `8:9` and `0:0` stay empty. These checks cover tenant routing and separation, not access control.

| Stage | Expected evidence |
| --- | --- |
| Before the crash | Both stores hold 12 occurrences per tenant. Both queues are empty. |
| Replica killed during forwarding | The relay accepts 72 more occurrences across both tenants. The source has 48 per tenant and the replica queue holds 48 packets. |
| Relay killed and rebooted on its original disk | The same 48 packets are pending before new writes. Another 24 occurrences bring the backlog to 64 packets and the source to 60 per tenant. |
| Replica rebooted on its original disk | The writer submits the final 72 occurrences. Both queues drain. Both stores match all 192 acknowledged occurrences, 96 per tenant. |
| Replica replaced with an empty disk | The old disk stays detached. After checking the new store is empty, the driver seeds each tenant with 23 matching occurrences, including two of three copies of one event, and one local extra. |
| Historical interval closed to writes | For each tenant, `ovmigrate -reconcile` previews 73 missing and one excess. `-write` appends exactly 73. The replacement has 97 occurrences per tenant. |
| Replacement and relay killed and rebooted | The repaired contents and checkpoint files survive. `-write -resume` appends zero. `-verify` reports coverage, preserving the one extra per tenant. Full queries confirm both datasets. |

Three consecutive runs on December 26, 2026 matched every count above with Go 1.26.12, vfkit v0.6.4 and the Debian kernel listed above. Each run recorded nine distinct Linux boot IDs across the three guest roles, ext4 mounts on every boot and NAT disabled on all nine adapters. No product defect was observed in this scenario.
