#!/bin/sh
# Synthetic inputs only. No API server, kubeconfig, remote chart or module download.
set -eu
cd "$(dirname "$0")/../.."
dir=deploy/operator-migration
chart=deploy/helm/open-vlogs
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
trap 'exit 1' HUP INT TERM
mkdir "$work/helm"
touch "$work/kubeconfig"
export KUBECONFIG="$work/kubeconfig" HELM_CACHE_HOME="$work/cache"
export HELM_CONFIG_HOME="$work/config" HELM_DATA_HOME="$work/data"
python3 "$dir/test_convert.py" -v
render() {
    python3 "$dir/convert.py" < "$dir/examples/$1.json" > "$work/$1.json"
    helm lint --strict "$chart" -f "$work/$1.json"
    helm template trial "$chart" --namespace logs --kube-version 1.34.0 \
        -f "$work/$1.json" > "$work/helm/$2.yaml"
}
render single single-none-secure
render cluster-agent cluster-receiver-secure
grep -q -- '-retentionPeriod=62d' "$work/helm/single-none-secure.yaml"
grep -q -- '-remoteWrite.maxDiskUsagePerURL=2GiB' "$work/helm/cluster-receiver-secure.yaml"
export OPEN_VLOGS_DEPLOY_CHECK_DIR="$work" GOPROXY=off GOTOOLCHAIN=local
go test -mod=readonly -count=1 -v ./deploy \
    -run '^TestRenderedHelm(Topology|SecurityAndRollouts)$/^(single-none|cluster-receiver)-secure(\.yaml)?$'
