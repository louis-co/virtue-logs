#!/bin/sh
# Prepare a new fixture directory. No kubeconfig, cluster or Docker daemon needed.
set -eu
umask 077
if [ "$#" != 1 ]; then
    echo "usage: $0 /absolute/new/fixture-directory" >&2
    exit 2
fi
case "$1" in
    /*) out=$1 ;;
    *) echo "use an absolute path" >&2; exit 2 ;;
esac
arch=${TARGETARCH:-arm64}
case "$arch" in
    amd64|arm64) ;;
    *) echo "choose TARGETARCH=amd64 or arm64" >&2; exit 2 ;;
esac
cd "$(dirname "$0")/../.."
mkdir "$out"
mkdir "$out/deploy" "$out/deploy/converted" "$out/deploy/helm"
cp -R deploy/helm/open-vlogs "$out/deploy/helm/"
cp -R deploy/values "$out/deploy/"
cp tests/kubernetes/pod-audit.yaml "$out/"
for name in single cluster-agent; do
    python3 deploy/operator-migration/convert.py \
        < "deploy/operator-migration/examples/$name.json" > "$out/deploy/converted/$name.json"
done
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 go test -c -mod=readonly -trimpath \
    -ldflags='-s -w' -o "$out/kube.test" ./tests/kubernetes
echo "Staged disposable K3s test inputs for linux/$arch in $out"
