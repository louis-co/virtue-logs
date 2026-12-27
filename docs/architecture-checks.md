# Linux server runtime checks under QEMU

[The opt-in Go test](../tests/architecture/runtime_linux_test.go) runs the Linux server as a separate process under each QEMU user-mode emulator. A native Linux ARM64 client checks the build settings and sends real requests over loopback. The test skips when `OPEN_VLOGS_TEST_QEMU_DIR` is unset.

## What the test checks

Each writer receives 513 JSON lines and one separate line in tenant `7:9`. There are 512 different UTC nanoseconds in reverse order, with three occurrences at the earliest instant. The last occurrence uses a `+01:00` offset. Both requests must acknowledge every row and skip zero. A 512 ns query checks all 514 occurrences, including stream labels, escaped text, Unicode and decimal strings larger than 32 bits. A 1 ns query must return exactly the three duplicates and exclude the adjacent nanosecond.

The test repeats both queries at five points for each writer.

1. Read the live data after both acknowledgments in sync mode.
2. Send SIGKILL to the writer process, require an OWL3 frame followed by an OWL2 frame and no immutable part, then restart the same build. Save an independent copy of the stopped store before replay.
3. Send SIGTERM, require OVL7 parts and an empty WAL, then reopen with the same build.
4. Open the sealed store on a CPU with opposite byte order.
5. Replay the saved pre-recovery WAL on that opposite-endian CPU.

## Recorded run

On December 26, 2026 (Zurich), the server from commit `1f50b1a56d133ff8fb2b4145d67d0061d48621d7` was built with Go 1.26.12, cgo disabled and the [release settings](../scripts/release.py). ARMv7 was an additional build. Each row below covers both WAL replay and OVL7 reads by the writer and its paired reader.

| Writer | Emulator | Opposite-endian reader | Result |
| --- | --- | --- | --- |
| linux/386, GO386=sse2 | qemu-i386 | s390x | Pass |
| linux/s390x | qemu-s390x | 386 | Pass |
| linux/arm, GOARM=5 | qemu-arm -cpu arm926 | s390x | Pass |
| linux/arm, GOARM=7 | qemu-arm -cpu cortex-a15 | s390x | Pass |
| linux/amd64, GOAMD64=v1 | qemu-x86_64 | s390x | Pass |

A private vfkit v0.6.4 guest on Apple Silicon ran Debian Linux `6.12.117+deb13-cloud-arm64` with two vCPUs, 1,280 MiB of RAM, a temporary RAM filesystem, loopback only and no shared directories. The static ARM64 emulators came from [Debian qemu-user 1:10.0.13+ds-0+deb13u1](https://deb.debian.org/debian/pool/main/q/qemu/qemu-user_10.0.13+ds-0+deb13u1_arm64.deb). The package SHA-256 matched the Debian Packages index (`c73711af02b97cd5e2667e735d9c06890c57165517110ca4e646c95a7083158d`).

This covers process crashes and restarts within one running guest. It gives no evidence about power-loss durability, physical media, native foreign kernels or hardware, throughput, large address spaces, the six other commands or final archive contents.

## Repeat the check

From the repository root, use a local Go toolchain and a populated module cache. The following POSIX shell commands prepare an isolated source tree and one temporary cache at a time. Set `revision` to the full recorded commit above to check that server with the current test harness.

```sh
set -eu
revision=$(git rev-parse HEAD)
work=$(mktemp -d)
git archive "$revision" cmd/open-vlogs internal go.mod go.sum > "$work/source.tar"
tar -xf "$work/source.tar" -C "$work"
mkdir -p "$work/tests/architecture"
cp tests/architecture/runtime_linux_test.go "$work/tests/architecture/"
(
    cd "$work"
    export GOOS=linux CGO_ENABLED=0 GOMAXPROCS=2 GOWORK=off GOPROXY=off GOTOOLCHAIN=local
    export GO386=sse2 GOAMD64=v1 GOFLAGS= GOEXPERIMENT=
    mkdir bin
    for target in 386 s390x arm armv7 amd64; do
        export GOARCH=$target GOARM=5
        if [ "$target" = armv7 ]; then
            export GOARCH=arm GOARM=7
        fi
        export GOCACHE="$work/cache" GOTMPDIR="$work/cache"
        mkdir cache
        go build -trimpath -buildvcs=false -mod=readonly \
            -tags=netgo,osusergo,timetzdata \
            -ldflags="-s -w -buildid= -X github.com/louis-co/open-vlogs/internal/buildinfo.revision=$revision" \
            -o "bin/server-$target" ./cmd/open-vlogs
        rm -rf cache
    done
    export GOARCH=arm64
    mkdir cache
    go test -c -trimpath -ldflags="-s -w" -o bin/probe ./tests/architecture
    rm -rf cache
)
printf 'Fixture directory %s/bin\n' "$work"
```

Copy the six files in that fixture directory to `/fixture` in a disposable Linux ARM64 guest image. Include the four static QEMU executables in its PATH, enable loopback and provide a writable `/tmp`. No service manager, binfmt registration or network interface beyond loopback is needed. Run this command **inside Linux**.

```sh
GOMAXPROCS=2 OPEN_VLOGS_TEST_QEMU_DIR=/fixture /fixture/probe -test.v -test.timeout=180s
```

Require five passing subtests and a zero exit status. A skipped test gives no runtime coverage. Discard the guest image and the temporary build directory after the run.
