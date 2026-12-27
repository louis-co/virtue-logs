# BSD release runtime check

[The process test](../tests/bsd/runtime_test.go) runs two local executables on FreeBSD or OpenBSD. It creates a temporary store, starts the server on an ephemeral IPv4 loopback port and sends synthetic JSON lines. It interrupts the server, waits for a successful exit, then starts a new process against the same directory. Only the first process receives inserts. Both processes must return the exact messages, counts and nanosecond timestamps for each tenant.

The second process also serves a live snapshot to `ovbackup`. The test checks the three-row inventory, verifies the archive against an independently computed SHA-256 digest, and runs a restore dry run. An actual restore must fail with the explicit atomic directory restore error and leave no destination. See [backup and recovery](backup.md) for supported publication platforms.

## Repeat with a trusted build

Use a disposable amd64 BSD host with loopback enabled, a writable temporary directory on a filesystem supporting hard links and directory sync, and the matching [release](build.md) binaries. OpenBSD needs its system loader and libraries. No external network is needed.

Build the test executable from the repository root with the same Go toolchain as the release. Set `target=openbsd` for OpenBSD.

```sh
target=freebsd
GOOS="$target" GOARCH=amd64 GOAMD64=v1 CGO_ENABLED=0 GOMAXPROCS=2 \
  go test -mod=readonly -trimpath -buildvcs=false -tags=netgo,osusergo,timetzdata \
  -ldflags='-s -w -buildid=' -c -o check ./tests/bsd
```

Place `check`, `open-vlogs` and `ovbackup` together in the guest and run from that directory.

```sh
OV_BINARY="$PWD/open-vlogs" OV_BACKUP_BINARY="$PWD/ovbackup" \
  GOMAXPROCS=2 ./check -test.v
```

Require `--- PASS: TestBSDRelease`, both clean exits and the expected build versions. A skip gives no runtime evidence. The ordinary Go test suite skips this check outside BSD or when both binary paths are unset.

## Verified run on 2026-12-26

Both guests passed with `open-vlogs` and `ovbackup` reporting `0.1.0+3f5dcb2162a2`. The binaries came from a clean archive of `3f5dcb2162a2334d2d69c4d62ce643df3caec2c7` built with Go 1.26.12 and the [release script](../scripts/release.py) settings. The test executable was built separately. QEMU 11.2.0 TCG on macOS arm64 ran one guest at a time with `-cpu max -smp 1 -m 1024 -nic none`. A read-only ISO supplied the test and application binaries.

| Guest | Boot environment | Temporary store |
| --- | --- | --- |
| FreeBSD 14.5-RELEASE amd64 | GENERIC releng/14.5-n274872-4099b5c82880, single-user shell | 128 MiB UFS memory disk |
| OpenBSD 8.0 amd64 | RAMDISK_CD#79 installer shell, matching base set loader, libc and libpthread | 180 MiB FFS virtual disk |

The [FreeBSD boot-only image](https://download.freebsd.org/releases/amd64/amd64/ISO-IMAGES/14.5/) and compressed download matched the release SHA-256 list before configuring the guest loader for serial single-user boot. The [OpenBSD cd80.iso and base80.tgz](https://cdn.openbsd.org/pub/OpenBSD/8.0/amd64/) matched the signed SHA-256 list verified with the OpenBSD 8.0 base public key.

Both runs returned two identical `alpha` rows for `7:4` and one `beta` for `7:5` at `2026-12-25T03:04:05.123456789Z`. Tenants `8:4` and `0:0` stayed empty. This covers graceful process restart and the BSD backup boundary. Crash recovery, host reboots and the other release commands were outside this check.
