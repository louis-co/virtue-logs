# Build, verify and package

Open VLogs needs a storage directory and the machine’s operating system. A source build requires Go 1.26.9 or later. The checked build used Go 1.26.12. Python 3.9 or later is used for release packaging and process tests. Make is a convenience. Node and Playwright are only used by browser checks.

## Release targets

The seven commands build with `CGO_ENABLED=0` for the nine Unix targets distributed in the [VictoriaLogs v1.57.0 release](https://github.com/VictoriaMetrics/VictoriaLogs/releases/tag/v1.57.0). Open VLogs uses Unix file locking and directory operations and does not ship a Windows build.

| OS | Target names for `--target` |
| --- | --- |
| Linux | `linux-386`, `linux-amd64`, `linux-arm`, `linux-arm64`, `linux-s390x` |
| macOS | `darwin-amd64`, `darwin-arm64` |
| FreeBSD | `freebsd-amd64` |
| OpenBSD | `openbsd-amd64` |

Releases pin `GO386=sse2`, `GOARM=5` (32-bit ARM with software floating point), `GOAMD64=v1` and `GOARM64=v8.0` on the corresponding CPUs. The 32-bit and BSD builds read parts without memory mapping. On 32-bit hosts, keep the cache and working set within the process address space even when the machine has more RAM.

On FreeBSD and OpenBSD, `ovbackup` can create archives on filesystems with hard links and directory sync. It can list, verify and run `restore -dry-run`. **Publish a restored directory on Linux or macOS.** The BSD builds refuse the final restore because they cannot guarantee atomic directory publication without replacing a concurrent destination. The BSD backup smoke test checks archive creation, verification, dry run and refusal of a live restore.

## Run an extracted build

Verify the SHA-256 checksum against the one delivered by your distributor. Extract to a fresh location. Run these commands from the extracted directory.

```sh
./bin/open-vlogs -version
./bin/open-vlogs -demo
```

Open the [explorer](http://127.0.0.1:9428/). On macOS, `scripts/demo.command` runs the same local demo in a terminal. Quit with Ctrl+C. Sample rows are temporary. The live store is in `./data` and persists after exit. Choose a separate durable directory outside a release bundle for actual service data. See [operations](operations.md) before exposing a listener to other machines.

Each bundle contains the tools, source tree, dashboard and deployment examples, guides, `THIRD-PARTY.txt`, and `BUILD.json` with the revision, target, Go version and hashes of the other files. The executables have no external Go runtime requirement. These development bundles have no publisher signature or macOS notarization. Check the source and build locally if your organization requires its own signing process.

| Program | Use |
| --- | --- |
| `open-vlogs` | Serve the database, explorer or a [cluster role](cluster.md) |
| `ovagent` | [Collect and forward events](agent.md) with per-destination queues |
| `vlogscli` | [Query from the terminal](integrations/cli.md) |
| `ovtranslate` | [Translate SQL or LogQL](query/translate.md) without sending anything |
| `ovmigrate` | [Compare tenants](migration.md), [repair historical gaps](recovery.md) and [rebalance a cluster](rebalancing.md) |
| `ovbackup` | [Copy, check and restore snapshots](backup.md) |
| `ovmcp` | [Connect a read-only MCP client](integrations/mcp.md) |

## Work from source

```sh
make build
make check
make install-browsers
make browsers
```

`make build` produces all seven tools in `bin/`. `make demo` builds only the server and starts the local sample. `make check` verifies modules, runs vet, executes the Go race suite, then uses temporary storage for a six-process cluster outage drill, a two-to-three-node rebalancing drill and a backup exercise. Race instrumentation needs cgo, a C toolchain and a platform supported by Go’s race detector. For a native check without race instrumentation, run `CGO_ENABLED=0 go test ./...` and `make smoke`. The optional browser setup downloads pinned test packages and the matching Chromium and WebKit builds. On Linux use Playwright’s documented system dependencies for your distribution. Browser tests use fresh local data, disposable ports and the compiled executable.

The optional reference suite accepts trusted executables that you have already installed. Both go in the environment as **absolute paths**. None are needed by the running product.

```sh
OPEN_VLOGS_TEST_REFERENCE_BINARY=/absolute/path/to/victoria-logs-prod \
OPEN_VLOGS_TEST_VLAGENT_BINARY=/absolute/path/to/vlagent-prod \
  make test
```

The release-based checks cover the [query API](query/compatibility.md), [LogsQL](query/pipelines.md), [native wire protocol](sources/native.md), [sender conversions](sources/clients.md), [historical recovery](recovery.md) and the CLI flag inventory. An option name check is only a discovery aid. Defaults, accepted syntax and behavior can vary. Use the [listener](listeners.md), [storage](storage-io.md) and [cluster](cluster.md) guides for deployment-specific differences.

For broader runtime checks see the [cross-architecture WAL and storage tests](architecture-checks.md), the [FreeBSD and OpenBSD server and backup drill](bsd-checks.md) and the [crash and repair drill across separate Linux guests](multihost.md).

## Reproducible archives

Run from a Git checkout. The builder always reads the committed `HEAD`. Working tree edits, untracked files, databases, environment files and local dependencies are outside its input. Inspect tracked files before packaging. The script downloads and verifies the Go modules, then disables module downloads during the build. With the same toolchain and platform, the archive uses fixed entry ordering, timestamps and permissions.

```sh
make release
make verify-release
```

This creates `dist/<short-commit>/` with a gzip-compressed tar archive for the host and `SHA256SUMS`. To build all nine targets, use `make release-all` in place of `make release`. For a single cross-build, select a target and a fresh output directory.

```sh
python3 scripts/release.py --target linux-arm --out /path/to/new/directory
python3 scripts/release.py --verify --out /path/to/new/directory
```

Use `--all` in place of `--target linux-arm` for the entire set. The builder discards each cross-build’s private Go cache before starting the next target. An existing output directory is never overwritten. Build and verify run against the same revision.

Verification reopens every archive, checks its outer checksum and the complete file inventory, and inspects each executable for OS, CPU, architecture settings and disabled cgo. OpenBSD binaries use the system dynamic loader even with cgo disabled. On a matching host the verifier also checks the seven version strings and runs the cluster, rebalancing and backup drills from the extracted files. Cross-build inspection alone cannot establish runtime behavior on a different operating system or CPU. Only run verification on local artifacts you trust, as it executes the bundled test code and binaries. Keep a trusted copy of the checksums separate from the files being verified.

No GitHub release, public tag, package upload or container push is made by these commands. For image and manifest checks see [deployment](deployment.md).
