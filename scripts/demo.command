#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
if [ ! -x ./bin/open-vlogs ]; then
    echo "Build the server with make server, or use an extracted release bundle." >&2
    exit 1
fi
echo "Open the URL printed by the server below. Press Ctrl+C to stop."
echo "The sample is synthetic. Your live store is in $PWD/data."
exec ./bin/open-vlogs -demo -httpListenAddr=127.0.0.1:9428 -storageDataPath=./data
