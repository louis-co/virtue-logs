#!/bin/sh
# Only the pinned, unmodified public generator and its dependency metadata.
set -eu
if [ "$#" -ne 2 ]; then
    echo 'Usage: generate.sh /path/to/logs-benchmark ROWS > input.ndjson' >&2
    exit 2
fi
rev=7f1a6921b2abcc82b14ca98f4bb24ad0abe6a732
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
git -C "$1" archive -o "$tmp/fixture.tar" "$rev" go.mod go.sum internal/source/synthetic
tar -xf "$tmp/fixture.tar" -C "$tmp"
cp "$(dirname "$0")/emit.go" "$tmp/emit.go"
cd "$tmp"
export GOWORK=off
go test -mod=readonly ./internal/source/synthetic >&2
go build -trimpath -mod=readonly -o emit emit.go
./emit "$2"
