#!/bin/sh
# Build in disposable caches, then run the SDK with no ambient OTLP settings.
set -eu

cd "$(dirname "$0")/../.."
go_bin=$(command -v "${GO:-go}")
ref=${OPEN_VLOGS_TEST_REFERENCE_BINARY:?supply an absolute path to victoria-logs-prod v1.57.0}
case "$ref" in
    /*) test -x "$ref" || { echo "Cannot execute $ref" >&2; exit 1; } ;;
    *) echo 'Reference binary must be an absolute path' >&2; exit 1 ;;
esac

tmp=$(mktemp -d "${TMPDIR:-/tmp}/genai.XXXXXXXX")
cleanup() {
    chmod -R u+w "$tmp"
    rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM HUP

# The optional file proxy reads existing archives without modifying them.
# No direct VCS fallback or credentials. Dependencies are pinned by go.sum.
run_go() {
    env -i PATH="$PATH" HOME="$tmp" TMPDIR="$tmp" GOMAXPROCS=2 \
        GOCACHE="$tmp/cache" GOPATH="$tmp/gopath" GOTOOLCHAIN=local \
        GOENV=off GOWORK=off GOPROXY="file://$HOME/go/pkg/mod/cache/download,https://proxy.golang.org" \
        "$go_bin" "$@"
}
run_go build -mod=readonly -o "$tmp/open-vlogs" ./cmd/open-vlogs
cd tests/genai
run_go test -mod=readonly -c -o "$tmp/genai.test" .
env -i HOME="$tmp" TMPDIR="$tmp" GOMAXPROCS=2 \
    OPEN_VLOGS_BINARY="$tmp/open-vlogs" OPEN_VLOGS_TEST_REFERENCE_BINARY="$ref" \
    "$tmp/genai.test" -test.v -test.timeout=90s
