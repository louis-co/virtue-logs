#!/bin/sh
# Render and exercise the examples without contacting a cluster or Docker daemon.
set -eu
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
trap 'exit 1' HUP INT TERM
mkdir -p "$work/helm" "$work/schemas"
touch "$work/empty.env" "$work/kubeconfig"
export KUBECONFIG="$work/kubeconfig"
export HELM_CONFIG_HOME="$work/helm-config" HELM_CACHE_HOME="$work/helm-cache" HELM_DATA_HOME="$work/helm-data"
export DOCKER_HOST="unix://$work/no-engine.sock"
unset DOCKER_CONTEXT COMPOSE_FILE COMPOSE_PROFILES COMPOSE_ENV_FILES

compose_config() {
    if command -v docker-compose >/dev/null 2>&1; then
        docker-compose --env-file "$work/empty.env" "$@" config --quiet
    else
        docker compose --env-file "$work/empty.env" "$@" config --quiet
    fi
}
hadolint Dockerfile
for file in deploy/compose.yaml deploy/compose.cluster.yaml; do
    compose_config -f "$file"
    compose_config -f "$file" --profile agent
done

chart=deploy/helm/open-vlogs
helm package "$chart" --destination "$work"
archive=$(find "$work" -name 'open-vlogs-*.tgz' -type f)
render() {
    name=$1
    shift
    helm lint --strict "$chart" "$@"
    helm template trial "$archive" --namespace logs --kube-version 1.34.0 "$@" > "$work/helm/$name.yaml"
}
rejections=0
reject() {
    if helm template trial "$archive" --namespace logs "$@" > /dev/null 2>&1; then
        echo "invalid values accepted: $*" >&2
        exit 1
    fi
    rejections=$((rejections + 1))
}
# Cover each topology and agent mode in plaintext, TLS-only and authenticated
# configurations. Exercise both orders of the additive agent/security overlays.
for topology in single cluster; do
    for agent in none receiver node-logs docker-logs; do
        set --
        if [ "$topology" = cluster ]; then set -- -f deploy/values/cluster.yaml; fi
        case "$agent" in
            none) ;;
            docker-logs) set -- "$@" -f deploy/values/node-logs.yaml --set-string agent.daemonset.dockerRoot=/var/lib/docker/containers ;;
            *) set -- "$@" -f "deploy/values/$agent.yaml" ;;
        esac
        render "$topology-$agent" "$@"
        render "$topology-$agent-tls" "$@" --set security.tlsSecret=logs-serving-tls
        render "$topology-$agent-secure" "$@" -f deploy/values/secure.yaml
    done
done
render discovery -f deploy/values/cluster.yaml -f deploy/values/node-logs.yaml -f deploy/values/secure.yaml \
    --set agent.daemonset.discovery=true,cluster.storageReplicas=3
render custom-node-logs -f deploy/values/node-logs.yaml \
    --set agent.daemonset.logsPath=/podlogs,agent.daemonset.statePath=/agentstate
render docker-discovery -f deploy/values/cluster.yaml -f deploy/values/secure.yaml -f deploy/values/node-logs.yaml \
    --set agent.daemonset.discovery=true,agent.daemonset.dockerRoot=/mnt/docker/containers \
    --set agent.daemonset.logsPath=/mnt/pods,agent.daemonset.statePath=/mnt/docker/containers-state
render watch -f deploy/values/cluster.yaml -f deploy/values/node-logs.yaml -f deploy/values/secure.yaml \
    --set agent.daemonset.discovery=true,agent.daemonset.watch=true,agent.daemonset.skipExisting=true
render metadata -f deploy/values/cluster.yaml -f deploy/values/node-logs.yaml -f deploy/values/secure.yaml \
    --set agent.daemonset.discovery=true,agent.daemonset.nodeMetadata=true,agent.daemonset.namespaceMetadata=true
render budgets -f deploy/values/cluster.yaml -f deploy/values/secure.yaml -f deploy/values/receiver.yaml \
    --set cluster.insertReplicas=3,cluster.selectReplicas=4,cluster.podDisruptionBudget.minAvailable=2 \
    --set agent.receiver.replicas=3,agent.receiver.podDisruptionBudget.enabled=true,agent.receiver.podDisruptionBudget.minAvailable=2 \
    --set security.authReloadInterval=1s,security.tlsSecret=custom-tls,security.tokenSecret=custom-access \
    --set agent.tenant.account=42,agent.tenant.project=9
render unbudgeted -f deploy/values/cluster.yaml --set cluster.podDisruptionBudget.enabled=false,cluster.insertReplicas=1
render isolated --set-json 'networkPolicy.clients=[]' --set storage.storageClassName=-
reject --set security.tokenSecret=missing-tls
reject --set agent.daemonset.discovery=true,agent.daemonset.watch=true
reject -f deploy/values/node-logs.yaml --set agent.daemonset.watch=true
reject --set agent.daemonset.skipExisting=true
reject -f deploy/values/receiver.yaml --set agent.daemonset.skipExisting=true
reject -f deploy/values/node-logs.yaml --set-string agent.daemonset.skipExisting=true
reject -f deploy/values/node-logs.yaml --set agent.daemonset.namespaceMetadata=true
reject -f deploy/values/receiver.yaml --set agent.daemonset.discovery=true,agent.daemonset.nodeMetadata=true
reject -f deploy/values/receiver.yaml --set agent.daemonset.discovery=true,agent.daemonset.watch=true
for invalid in 0s 500ms -1s 0 1d 9999999999999h ""; do
    reject -f deploy/values/secure.yaml --set-string "security.authReloadInterval=$invalid"
done
reject --set cluster.podDisruptionBudget.enabled=true
reject -f deploy/values/cluster.yaml --set cluster.insertReplicas=1
reject -f deploy/values/cluster.yaml --set cluster.selectReplicas=1
reject -f deploy/values/cluster.yaml --set cluster.podDisruptionBudget.minAvailable=0
reject -f deploy/values/cluster.yaml --set cluster.podDisruptionBudget.minAvailable=2
reject -f deploy/values/cluster.yaml --set cluster.podDisruptionBudget.minAvailable=50%
reject --set agent.receiver.podDisruptionBudget.enabled=true,agent.receiver.replicas=2
reject -f deploy/values/node-logs.yaml --set agent.receiver.podDisruptionBudget.enabled=true,agent.receiver.replicas=2
reject -f deploy/values/receiver.yaml --set agent.receiver.podDisruptionBudget.enabled=true
reject -f deploy/values/receiver.yaml --set agent.receiver.podDisruptionBudget.enabled=true,agent.receiver.replicas=2,agent.receiver.podDisruptionBudget.minAvailable=3
reject --set mode=cluster,cluster.storageReplicas=0
reject --set agent.enabled=true,agent.mode=daemonset,agent.daemonset.statePath=/var/log/pods/state
reject --set agent.enabled=true,agent.mode=daemonset,agent.daemonset.logsPath=/
docker_root=agent.daemonset.dockerRoot=/var/lib/docker/containers
reject --set "$docker_root",agent.mode=daemonset
reject -f deploy/values/receiver.yaml --set "$docker_root"
reject -f deploy/values/node-logs.yaml --set agent.daemonset.dockerRoot=true
reject -f deploy/values/node-logs.yaml --set agent.daemonset.logsPath=/mnt/pods,agent.daemonset.dockerRoot=/var/log/pods/containers
for invalid in / /containers relative/containers /var/lib/docker /var/lib/docker/containers/ /var/lib/docker/containers.bak \
    /var/lib/docker/containers/id /mnt//containers /mnt/./containers /mnt/../containers '/mnt/*/containers' \
    '/mnt/$(NODE_NAME)/containers' /var/run/docker.sock /etc/open-vlogs/tokens/containers \
    /var/run/secrets/kubernetes.io/serviceaccount/containers /var/lib/kubelet/pods/containers \
    /data/containers /tmp/docker/containers /var/log/containers /var/log/pods/containers; do
    reject -f deploy/values/node-logs.yaml --set-string "agent.daemonset.dockerRoot=$invalid"
done
for key in logsPath statePath; do
    reject -f deploy/values/node-logs.yaml --set "agent.daemonset.$key=/mnt/docker,agent.daemonset.dockerRoot=/mnt/docker/containers"
    for path in /var/lib/docker/containers /var/lib/docker/containers/state /run/secrets /var/run/docker.sock; do
        reject -f deploy/values/node-logs.yaml --set "agent.daemonset.$key=$path" --set "$docker_root"
    done
done
reject -f deploy/values/node-logs.yaml --set "$docker_root" --set agent.daemonset.dockerRootReadOnly=false
reject -f deploy/values/node-logs.yaml --set "$docker_root" --set 'agent.daemonset.extraVolumes[0].hostPath.path=/'
reject -f deploy/values/node-logs.yaml --set "$docker_root" --set 'agent.daemonset.extraVolumeMounts[0].mountPath=/data'
reject -f deploy/values/node-logs.yaml --set "$docker_root" --set security.tlsSecret=invalid..name
reject -f deploy/values/node-logs.yaml --set "$docker_root" --set security.tokenSecret=/run/secrets/token,security.tlsSecret=logs-tls
reject --set agent.tenant.account=4294967296
reject --set image.digest=invalid

echo "Rejected $rejections invalid Helm configurations"
schema='https://raw.githubusercontent.com/yannh/kubernetes-json-schema/d1c4696e4196b30341bd6831f1eaead0585ce936/{{.NormalizedKubernetesVersion}}-standalone{{.StrictSuffix}}/{{.ResourceKind}}{{.KindSuffix}}.json'
if [ -n "${OPEN_VLOGS_SCHEMA_LOCATION:-}" ]; then
    schema=$OPEN_VLOGS_SCHEMA_LOCATION
fi
for version in 1.30.0 1.34.0 1.36.0; do
    echo "Checking Kubernetes $version"
    kubeconform -strict -summary -kubernetes-version "$version" -cache "$work/schemas" \
        -schema-location "$schema" "$work/helm"
done

go build -mod=readonly -o "$work/" ./cmd/open-vlogs ./cmd/ovagent
OPEN_VLOGS_DEPLOY_CHECK_DIR="$work" go test -count=1 -v ./deploy
