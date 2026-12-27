# Deploying Open VLogs

The repository includes a [multi-stage Dockerfile](../Dockerfile), [single-node Compose project](../deploy/compose.yaml), [split-role Compose project](../deploy/compose.cluster.yaml) and a [Helm chart](../deploy/helm/open-vlogs/Chart.yaml). Use a new data directory or volume for each deployment. The examples assume a trusted local machine or isolated namespace. No published images or external services are required.

## Build the images

Use Linux containers with Docker BuildKit. From the repository root, build the server and, if needed, the relay.

```sh
docker buildx build --platform linux/amd64 --target server -t open-vlogs:local --load .
docker buildx build --platform linux/amd64 --target agent -t ovagent:local --load .
```

Use `linux/arm64` for ARM64 nodes. The Dockerfile uses the build host's architecture and Go cross-compilation, following the [multi-platform build guide](https://docs.docker.com/build/building/multi-platform/). The compiler image is pinned by multi-platform digest to Go 1.26.12 on Debian Bookworm. Go verifies the module cache before compiling without network access. The binaries omit local file paths, VCS metadata and generated build IDs. An optional `--build-arg GOPROXY=https://your-module-mirror.example` selects a module mirror for that first step. Use an address with no credentials because build arguments can appear in build records. Both build commands and runtime processes use UID and GID 65532. Runtime images contain one static binary, trusted CA roots and writable directories. They have no shell.

For a standalone container, the server uses `/data` for its database. Supply explicit arguments to the agent image, including `-tmpDataPath=/data` and at least one `-remoteWrite.url`. Keep `/data` writable by UID 65532 and provide a writable `/tmp` when using a read-only root. The default health commands call `/ready` on loopback. Adjust the image health check if changing the listener address or protocol.

## Local Compose

For one database and an optional relay, run the following. Omit `--profile agent` throughout if a relay is unnecessary.

```sh
docker compose -f deploy/compose.yaml --profile agent build
docker compose -f deploy/compose.yaml --profile agent up -d --wait
```

The server listens at [127.0.0.1:9428](http://127.0.0.1:9428/) and the relay at `127.0.0.1:9429`. The split-role example uses the same ports for queries and relay, plus `127.0.0.1:9430` for direct ingestion. Choose a single example, or set `OPEN_VLOGS_PORT`, `OPEN_VLOGS_AGENT_PORT` and `OPEN_VLOGS_INSERT_PORT` to unused ports in the second project's environment.

```sh
docker compose -f deploy/compose.cluster.yaml --profile agent build
docker compose -f deploy/compose.cluster.yaml --profile agent up -d --wait
```

The cluster builds one server image and reuses it for two storage nodes, one insert frontend and one select frontend. Storage nodes have no host ports and communicate through a private backend network. Frontends start after both storage processes report ready. The optional relay waits for the ingestion service. See [Compose dependency health checks](https://docs.docker.com/compose/how-tos/startup-order/).

Send a synthetic record through the relay and query its tenant. To bypass the relay, change the first port to 9428 for single-node or 9430 for split roles.

```sh
curl -fsS -H 'AccountID: 7' -H 'ProjectID: 4' \
  --data-binary '{"_msg":"synthetic dispatch","service":"shipping"}' \
  'http://127.0.0.1:9429/insert/jsonline?_stream_fields=service'
curl -fsS -H 'AccountID: 7' -H 'ProjectID: 4' --data-urlencode 'query=service:shipping' \
  http://127.0.0.1:9428/select/logsql/query
```

Relay delivery is asynchronous. Retry the query if the event is still queued. To stop a project while retaining the database and queue volumes, use `docker compose -f deploy/compose.yaml --profile agent down` or the corresponding cluster file. Avoid volume-removal flags while retained history or undelivered logs matter.

## Kubernetes and Helm

Moving from a VictoriaLogs Operator deployment? The [offline converter and migration guide](operator-migration.md) map supported VLSingle, VLCluster and paired VLAgent exports to reviewed values for a fresh release. They leave existing resources and volumes untouched.

The chart targets Kubernetes 1.30 and newer. Start with [values.yaml](../deploy/helm/open-vlogs/values.yaml). Default images are `open-vlogs:local` and `ovagent:local` with `pullPolicy: Never`. Load the applicable images on every eligible node using your cluster's approved process. For a private registry, supply `image.repository`, `image.digest` or `image.tag`, and `image.pullPolicy`. The same fields live under `agent.image` for the relay. An immutable digest takes precedence over the tag. `imagePullSecrets` accepts references to existing namespace Secrets.

Review the generated manifests before deploying. This renders a two-shard cluster and a receiver into a temporary file without applying it.

```sh
chart=deploy/helm/open-vlogs
out=$(mktemp)
helm template trial "$chart" --namespace logs \
  -f deploy/values/cluster.yaml -f deploy/values/receiver.yaml >"$out"
printf 'Rendered manifests in %s\n' "$out"
```

After preparing a suitable namespace, images, storage and access policy, an operator can install the chosen configuration with Helm.

```sh
helm upgrade --install trial deploy/helm/open-vlogs --namespace logs \
  -f deploy/values/cluster.yaml -f deploy/values/receiver.yaml \
  --wait --timeout 10m
```

The values files are additive. Keep the same topology and image overrides on upgrades.

| Configuration | Workloads and services for release `trial` |
| --- | --- |
| No overlay | One StatefulSet and `trial-open-vlogs:9428` for ingestion and queries. |
| [cluster.yaml](../deploy/values/cluster.yaml) | Two persistent storage ordinals, two insert and two select replicas, with an eviction budget for each frontend. Send to `trial-open-vlogs-insert:9428` and query `trial-open-vlogs-select:9428`. |
| [receiver.yaml](../deploy/values/receiver.yaml) | A persistent relay StatefulSet and `trial-open-vlogs-agent:9429`. Each replica has its own queue. |
| [node-logs.yaml](../deploy/values/node-logs.yaml) | A DaemonSet collecting mounted pod logs locally. Its listener is loopback-only. Choose this or the receiver overlay. |
| [secure.yaml](../deploy/values/secure.yaml) | Existing TLS and authentication Secret names, a write-only relay tenant and a client pod label selector. |

Only ClusterIP and headless services are created. For an isolated development namespace, forward a service to loopback with `kubectl -n logs port-forward service/trial-open-vlogs-select 9428:9428`. Use the appropriate service and port for the topology. Keep the storage RPC service private. No ingress or cloud load balancer is provisioned.

## Storage, resources and rollout

Storage and receiver [StatefulSets](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/) use one ReadWriteOnce claim per replica. Database claims default to 20 GiB and receiver queues to 2 GiB. Choose `storage.storageClassName` and `agent.receiver.storageClassName` before installation. An empty value uses the default class and a dash requests a classless volume. Ensure the storage driver supports UID/GID 65532 and the configured `fsGroup`. Check reclaim and snapshot behavior in the target cluster. The server retains seven days by default and refuses new writes below 512 MiB of free space. Provision space for compaction, backups and queue overhead.

Set resource requests, limits and `goMemoryLimit` independently under `storage`, `cluster` and `agent`. The cluster section controls the stateless frontends. Keep Go's memory target below the pod memory limit. Tune `query.maxMemoryPerQuery` and `query.maxConcurrentRequests` together. Check `/metrics` for ingestion failures and relay backlog. Readiness uses `/ready`. Startup and liveness use `/health`, so a blocked queue can stop admission while remaining available to drain. The node collector uses executable probes against its loopback listener. See [Kubernetes probe behavior](https://kubernetes.io/docs/concepts/workloads/pods/probes/).

One storage ordinal represents one independent shard. The chart generates every ordinal's DNS address explicitly using the headless service. Additional storage replicas increase capacity without replicating historical data. A missing shard can make a strict query fail during a rollout. Keep all historical shards reachable until records expire or have been migrated and reconciled. Moving between `single` and `cluster` changes workload and claim names. Plan a data migration for that change. Before replacing a release, drain the relay and take snapshots of each storage node. See [cluster operations](cluster.md), [backup and restore](operations.md) and [delivery guarantees](agent.md).

Insert and select Deployments use `maxUnavailable: 0` and `maxSurge: 1` for rolling updates. Each replacement must stay ready for three seconds before it counts as available. Terminating frontends report unhealthy and continue serving normal requests for five seconds while Service routing converges. Reserve capacity for surging and terminating pods, which can overlap during upgrades. A rollout can stall if a replacement cannot be scheduled or pass readiness checks.

The cluster overlay enables separate [PodDisruptionBudgets](https://kubernetes.io/docs/tasks/run-application/configure-pdb/) for insert and select with `cluster.podDisruptionBudget.minAvailable: 1`. This protects one ready replica of each during voluntary evictions such as a node drain. For a replicated receiver set `agent.receiver.replicas` to at least two and `agent.receiver.podDisruptionBudget.enabled` to `true`. Its `minAvailable` also defaults to one. Each enabled budget requires a positive integer below every covered replica count. Disable the relevant budget before scaling down to one. Budgets do not control workload rollouts or prevent node failures. The chart omits budgets for independent storage shards, single servers and node collectors. A healthy receiver replica cannot drain a different replica's queue.

## Network access and credentials

By default the examples use plaintext HTTP and no application credentials. The chart's [NetworkPolicies](https://kubernetes.io/docs/concepts/services-networking/network-policies/) allow same-namespace clients on public services and only this release's insert and select frontends on storage. They require a network implementation that enforces ingress policies. Use a dedicated namespace and narrow `networkPolicy.clients` to the intended callers. An empty list permits only the chart's agent on its upstream write service. The policies do not restrict egress.

For the secure overlay, provision the following Secrets in the same namespace through an approved secret-management process. Supply only Secret names in values.

- `security.tlsSecret` references `tls.crt`, `tls.key` and `ca.crt`. Include all service hostnames clients use in the certificate SANs. For the example cluster this includes `trial-open-vlogs-insert`, `trial-open-vlogs-select`, the receiver name if enabled, and each storage DNS name such as `trial-open-vlogs-storage-0.trial-open-vlogs-peer`. A single-node installation uses `trial-open-vlogs`. Include any fully qualified hostnames used by clients. The example uses a shared server certificate. Node collectors mount just the CA.
- `security.tokenSecret` references distinct entries `admin` and, if a relay is enabled, `agent`. Bearer authentication requires TLS. The secure overlay allows client pods labeled `logs-client=true` in the release namespace. Administrators can use the API and internal storage connections. The relay forwards to `/insert/native` under the fixed `agent.tenant`. The receiver also authenticates clients with this writer token. Without authentication, the relay preserves incoming tenant IDs through `/insert/multitenant/native`. See [native routing](sources/native.md).

### Rotate mounted tokens

The chart mounts [Secret volumes](https://kubernetes.io/docs/concepts/configuration/secret/#using-secrets-as-files-from-a-pod) as read-only directories with mode `0440` on files and pod group 65532. It uses neither environment variables nor `subPath` for these credentials. Each server mounts only its policy file from the access ConfigMap. The policy references absolute paths under `/etc/open-vlogs/tokens`.

When upgrading from the environment-based chart, deploy a server image supporting `token_file` and `-auth.reloadInterval` with the new chart. Keep current token values unchanged until all workloads finish rolling out.

| Workload | Projected token keys | How changes take effect |
| --- | --- | --- |
| Single server or insert | `admin`, plus `agent` when the relay is enabled | Polls the access policy. Insert also reads `admin` for each storage RPC. |
| Storage or select | `admin` | Polls the access policy. Select also reads `admin` for each storage RPC. |
| Receiver or node collector | `agent` | Reopens the file for remote writes. The receiver also checks it for incoming requests. |

1. Update the existing mutable Secret through the approved secret manager. Preserve all required keys and rotate one credential at a time. Keep the administrator and writer values distinct. For file format and reload behavior see [access rotation](operations.md#rotate-access-without-restarting).
2. Allow for kubelet propagation on each node plus `security.authReloadInterval` on servers. This setting defaults to `10s` and accepts one to six digits starting above zero followed by `s`, `m` or `h`. The chart passes `-auth.reloadInterval` only with bearer authentication. No Helm upgrade or pod restart is necessary for token value changes.
3. Check `GET /api/access` with administrator authorization on each affected server. Verify the new credentials, rejection of retired credentials, a relayed write and a query. Monitor queue depth and storage RPC failures. A failed server reload leaves its last valid policy active. Correct the Secret and verify another reload.

Pods can observe updates at different times. The chart configures one active credential per role. During rotation, requests can be rejected, streams interrupted and queued deliveries retried. Schedule a quiet window and reconcile writes before retrying. Changing TLS certificates or CA roots requires a separate rollout of affected pods. Drain existing queue destinations before changing URLs, TLS mode or tenant routing.

## Node collector prerequisites

[DaemonSet](https://kubernetes.io/docs/concepts/workloads/controllers/daemonset/) mode uses two existing [host directories](https://kubernetes.io/docs/concepts/storage/volumes/#hostpath) by default. The node's `agent.daemonset.logsPath` tree is mounted read-only at `/var/log/pods`. The default `agent.daemonset.statePath` of `/var/lib/open-vlogs/ovagent` holds checkpoints and queued packets under `/data`. Pre-provision a dedicated writable state directory per node and release. Ensure UID 65532 can read only the intended logs and write state. The chart performs no host permission changes. A namespace enforcing [Restricted Pod Security](https://kubernetes.io/docs/concepts/security/pod-security-standards/) normally disallows hostPath. Use the receiver where host access is unavailable.

Use separate, non-overlapping host directories without symlink components. The [chart schema](../deploy/helm/open-vlogs/values.schema.json) requires clean absolute paths. Dedicated single-component mounts such as `/podlogs` and `/agentstate` remain valid. It rejects broad roots such as `/var/lib`, system paths such as `/etc` and `/var/run`, socket names and Secret directories. Check custom paths on each eligible node before upgrading. Helm cannot inspect the host filesystem.

Local parsing needs no cluster token. `agent.daemonset.discovery=true` explicitly adds an agent ServiceAccount, a ClusterRole allowing only `list` on pods, and a binding. The agent requests metadata using the current node's name. This RBAC permission covers pods across namespaces, even though the client applies a field selector. Leave discovery off unless that scope is appropriate. To follow membership and label changes between scheduled lists, also set `agent.daemonset.watch=true`. This adds `watch` on pods. It requires an enabled DaemonSet with discovery. The process pauses reads after a failed metadata refresh. Check `ovagent_collector_paused` and the fixed troubleshooting hint in the pod log if readiness fails. The chart explicitly enables offline collection when discovery is disabled. With discovery enabled, `agent.daemonset.namespaceMetadata` grants namespace list access and `agent.daemonset.nodeMetadata` grants node get access. See [discovery modes and permissions](kubernetes-discovery.md) and [pod collection](agent.md#kubernetes-pod-logs).

### Docker pod log symlinks

Set `agent.daemonset.skipExisting=true` only to [start at the current ends](collector-rotation.md#first-discovery) of existing files on a node with no saved positions. Keep the state directory across pod restarts. An empty saved set also counts. Later container logs start at byte zero. This option works with local and API discovery and grants no extra permissions.

Leave `agent.daemonset.dockerRoot` empty for ordinary CRI or Docker JSON files. Only enable it on nodes where numbered pod logs link directly into Docker's `containers` directory. Render the opt-in configuration for review with this command.

```sh
helm template trial deploy/helm/open-vlogs --namespace logs \
  -f deploy/values/node-logs.yaml \
  --set-string agent.daemonset.dockerRoot=/var/lib/docker/containers
```

The chart requires an enabled DaemonSet and a path ending in `/containers`. Use the exact absolute directory from the link targets, including any custom Docker data root. The chart mounts that existing directory read-only at the same path and passes it to `-kubernetesCollector.dockerRoot`. Keep it separate from the pod logs, state and other container mounts. The agent needs directory traversal and log read access as UID 65532. Grant access narrowly because the mount exposes the entire containers directory. The option adds no Docker socket, elevated privileges or Kubernetes permissions.

The example uses offline collection, which trusts the node-managed pod tree. Enable discovery separately to check the Docker ID against pod status. See [Docker log links](docker-log-links.md) for target validation, restarts and rotation.

## Verify the examples

Run `deploy/verify.sh` with Go 1.26.12, Hadolint, Compose, Helm and kubeconform available. It works without a Docker daemon or Kubernetes credentials. It downloads public JSON schemas from a pinned revision. To use an approved local schema mirror, set `OPEN_VLOGS_SCHEMA_LOCATION` to a kubeconform schema path template.

The script packages the chart and renders 32 configurations. It covers both topologies, each agent mode, plaintext, TLS alone, bearer authentication, discovery with and without watches and disruption budgets. Docker link fixtures cover offline collection and a custom root with discovery. The latest run rejected 70 invalid settings and validated all 340 rendered resources against each of the Kubernetes 1.30, 1.34 and 1.36 schemas, with zero skipped resources. The [rendered chart tests](../deploy/helm_test.go) check the full volume sources and mounts, security contexts, projected keys, policies, flags, selectors and rolling update settings. The process tests run the Compose argument lists with local binaries, substituting temporary directories and loopback addresses. They check executable readiness probes and query a direct event and a relayed event. Separate Linux AMD64 and ARM64 cross-builds produced byte-identical static binaries on repeated builds.

The [disposable K3s checks](kubernetes-checks.md) install the converted single and cluster examples, exercise TLS, authorization and network policy, and check live queries throughout an upgrade and rollback. They verify volume recovery, tenant isolation, projected credential changes and the non-root node collector on a real kubelet.

## Exercise Docker with isolated projects

After building both local images, run [deploy/compose-smoke.sh](../deploy/compose-smoke.sh) against a disposable local Linux Docker engine. It needs Compose, curl and free loopback ports 29428 through 29430. It creates a fresh project per layout and removes its own containers, networks and volumes on exit. It uses `--no-build --pull never`. Keep normal deployments and existing data separate.

An isolated Linux ARM64 run used Docker Engine 29.9.3, Buildx 0.39.1 and Compose 5.8.1. BuildKit consumed the pinned Go image and a loopback mirror containing the modules from `go.mod`. The server and relay built with no external network in the guest. The test started both the two-container single-node deployment and the five-container split deployment with the agent profile. Each container passed the configured health check with a read-only root and UID/GID 65532.

For each deployment the test sent one direct write and one relay write, stopped the receiver, sent a third event through the queue and removed the containers. Recreating them on the same named volumes recovered exactly the three expected messages and no events in the neighboring tenant. The test used graceful shutdown. It does not simulate a disk or power failure. Swap limits were unavailable in this guest. Kubernetes scheduling, admission, persistent volume permissions and network policy need separate checks.
