# Convert a VictoriaLogs Operator export to Helm values

Use the [offline converter](../deploy/operator-migration/convert.py) to plan a **new** Open VLogs release. It reads one UTF-8 JSON document from stdin and writes a JSON values overlay for the [local chart](../deploy/helm/open-vlogs/values.yaml). Python 3.9+ and its standard library suffice. The converter has no cluster, network, filesystem output or Helm dependency. It neither reconciles CRs nor transfers logs.

**Keep the source intact.** Use a fresh namespace, release name and newly provisioned empty PVCs. Check for retained StatefulSet claims, prebound PVs and classless volumes before installing. Never mount VictoriaLogs data, snapshots, VLAgent queues or checkpoints into Open VLogs. A matching StorageClass and size establish no format compatibility.

The [K3s lifecycle drill](kubernetes-checks.md) uses both synthetic examples with a local StorageClass, test-size volumes, TLS and a restricted client overlay. It tests Helm install, upgrade and rollback. The converter does not run an Operator or reconcile subsequent source changes.

## Try an offline export

From the repository root, start with the synthetic [single server](../deploy/operator-migration/examples/single.json) or [cluster with receiver](../deploy/operator-migration/examples/cluster-agent.json). This example only renders manifests.

```sh
set -eu
umask 077
dir=deploy/operator-migration
work=$(mktemp -d)
input="$dir/examples/cluster-agent.json"
python3 "$dir/convert.py" < "$input" > "$work/values.json"
helm lint --strict deploy/helm/open-vlogs -f "$work/values.json"
helm template trial deploy/helm/open-vlogs --namespace new-logs \
  --kube-version 1.34.0 -f "$work/values.json" > "$work/manifests.yaml"
printf 'Review values and manifests in %s\n' "$work"
```

For a real migration, point `input` at an existing private export in the shape produced by `kubectl get vlsingle/events -n logs -o json` or `kubectl get vlcluster/events vlagent/receiver -n logs -o json`. Obtaining that export is a separate, authorized source-cluster operation. Treat raw CRs as sensitive, including annotations, environment variables, URLs, arguments and status. Keep them out of repositories, logs and shared directories. Never include Secret objects or fetch credentials for conversion.

- Supply one `operator.victoriametrics.com/v1` VLSingle or VLCluster, directly or inside a complete `v1/List`. A list may also contain one VLAgent in either order. A pair requires explicit matching namespaces. Names and namespaces must be DNS labels. The size limit is 8 MiB.
- **Check the exit status before using any output.** Rejection exits nonzero with empty stdout. An empty values file could otherwise render the insecure chart defaults. Duplicate JSON keys, unsupported APIs, incomplete lists, deleting resources, invalid types, unmapped spec subtrees and conflicting mappings fail conversion. Diagnostics identify known fields and use one-based key positions for unknown names within their parent object. Array indices start at zero. Input values are never logged.
- Read every `REVIEW` message on stderr. Status and object metadata, including labels, annotations, ownership and finalizers, stay behind. Names and namespaces only help validate the input and match the receiver. Audit admission mutations, external policies, generated workloads and effective flags separately. The CR alone cannot establish those settings.
- Resolve each rejected setting in a separate migration plan. If necessary, convert a private, reviewed subset after accounting for every removed field. Leave live resources unchanged. There is no permissive conversion flag.

## Supported settings

All paths below are relative to `spec`. The converter validates a conservative subset of the release schemas. It does not implement Kubernetes admission, operator defaulting or full CRD validation.

| Source | Result and constraints |
| --- | --- |
| VLSingle | `mode: single`, one StatefulSet replacing the Operator Deployment. Optional `replicaCount` must be 1. |
| VLCluster | `mode: cluster`. Require `vlstorage`, `vlinsert`, `vlselect`, each with integer `replicaCount` from 1 to 64. Maps to `cluster.storageReplicas`, `insertReplicas`, `selectReplicas`. Each storage ordinal is an independent shard. |
| Single or `vlstorage.retentionPeriod` | `storage.retentionPeriod`. Positive whole `h`, `d`, `w`, `y`, from 24 hours to 36,525 days. A bare numeric **string** or capital `M` means 31 days per month in the [VictoriaLogs v1.57.0 parser](https://github.com/VictoriaMetrics/VictoriaLogs/blob/v1.57.0/vendor/github.com/VictoriaMetrics/VictoriaMetrics/lib/flagutil/duration.go). The converter writes explicit days, so `"2M"` becomes `"62d"`. Verify this assumption for other binaries. Omission selects 7d. |
| Single `storage`, storage role or receiver `storage.volumeClaimTemplate.spec` | `resources.requests.storage` becomes `storage.size` or `agent.receiver.size` per replica. Accept whole Ki, M through E or Mi through Ei. Only filesystem and ReadWriteOnce claims. `storageClassName` maps to the corresponding chart field, with explicit empty converted to `"-"` (classless) and omission selecting the destination default class. Missing storage changes potentially ephemeral storage to persistent 20Gi or 2Gi respectively. |
| Role `resources` | Complete CPU and memory requests and limits only. Use positive whole cores or millicores and whole M, G, T, Mi, Gi or Ti memory strings. Requests must fit limits. Mapped under `storage`, `cluster` or `agent`. Insert and select must match. When needed the converter lowers the chart's Go memory target to 75% of the memory limit rounded down to MiB. Check headroom under load. |
| Frontend or receiver `podDisruptionBudget.minAvailable` | Enable the respective chart budget with a positive integer below every covered replica count. Insert and select must match. Absent budgets stay disabled. |
| Single or storage `extraArgs["storage.minFreeDiskSpaceBytes"]` | `storage.minFreeBytes`. Default 512MiB. The PVC must exceed this floor. This setting stops writes when space is low. It cannot replace [size-based retention](https://docs.victoriametrics.com/victorialogs/#retention-by-disk-space-usage). |
| Single or select `extraArgs["search.maxConcurrentRequests"]` | `query.maxConcurrentRequests`, decimal string 1–100000 converted to integer. Review alongside the chart's 96MiB per-query target and default concurrency of three. |
| VLAgent receiver | `agent.enabled`, `mode: receiver`, `agent.receiver.replicas` from `replicaCount` (1–64, default one). Each replica receives its own new queue PVC. |

For sizes in bytes, supply a positive decimal string, optionally suffixed KB through TB or KiB through TiB. Use canonical whole numbers without leading zeros. Check actual capacity for replication outside the chart, compaction, queue overhead and growth.

### One receiver and one tenant

The converter only accepts one `remoteWrite` item targeting the supplied database's standard Service via HTTP or HTTPS. It checks the exact host, port and `/insert/native` path. Supported hosts are `vlsingle-<name>:9428` or `vlinsert-<name>:9481`, optionally qualified with `.<namespace>.svc` or `.<namespace>.svc.cluster.local` before the port. The target becomes the new release's HTTPS write service on 9428. The original URL is never copied.

Only separate `AccountID: 7` and `ProjectID: 4` style strings in `headers` are accepted, once each, with unsigned 32-bit decimal values. Missing IDs default to zero. The chart binds the write-only agent token to this tenant. Confirm incoming tenant behavior before routing traffic. `maxDiskUsage` maps to `agent.queueBytes` and must fit below the new PVC size. Omission selects 256MiB even if the [Operator derived a different limit from storage](https://github.com/VictoriaMetrics/operator/blob/459199b62bd78c30a8bda6d826ca98a07b4cc25a/internal/controller/operator/factory/vlagent/vlagent.go) or left the queue unlimited. A full Open VLogs queue rejects new batches. Check [delivery and retry behavior](agent.md).

**Everything else in spec requires manual review.** Examples include custom images, pull Secrets, environment settings, authentication, TLS, arbitrary flags, security contexts, selectors and scheduling, Service overrides, NetworkPolicies, scrape resources, syslog, load balancing, autoscaling, maintenance exclusions, retention caps, existing volume references, data sources, claim lifecycle policies and extra mounts. Standalone agents, Kubernetes collectors, multiple destinations, multitenant URLs, custom headers and credentials are unsupported. Helm does not reproduce Operator reconciliation or manage the old CR lifecycle.

## Review before cutover

1. The bare chart uses plaintext, no application authentication and same-namespace client access. The overlay requires **TLS and bearer authentication**, referencing only the destination Secret names `logs-serving-tls` and `logs-access`. Provision fresh credentials, verify certificate SANs and key names, and review the chart's privileged admin access and shared receiver token in [deployment](deployment.md#network-access-and-credentials). Never put secret values in Helm files. Do not layer another overlay that changes the tenant or removes these safeguards.
2. The generated `networkPolicy.clients: []` permits no ordinary client peers. Chart-internal agent and storage paths remain. Check enforcement and [additive policies](https://kubernetes.io/docs/concepts/services-networking/network-policies/), then explicitly allow only required clients. Review local images with pull policy Never, Linux scheduling, UID/GID 65532, storage permissions, resource defaults and disruption budgets. Check new Service DNS names and ports, including 9429 for the receiver.
3. Back up the source. Test authorized and denied access, TLS, ingestion and representative queries on the isolated destination. Plan [historical migration and reconciliation](migration.md) per tenant over stable intervals. Check retention before backfill. Drain old queues, account for late writes, compare results, then switch traffic separately. Keep the original system and a rollback plan until verified. Deleting a CR can delete associated resources.

## Evidence and repeatable checks

Reference release [VictoriaMetrics Operator v0.76.0](https://github.com/VictoriaMetrics/operator/releases/tag/v0.76.0), commit `459199b62bd78c30a8bda6d826ca98a07b4cc25a`. Pinned official guides cover [VLSingle](https://github.com/VictoriaMetrics/operator/blob/459199b62bd78c30a8bda6d826ca98a07b4cc25a/docs/resources/vlsingle.md), [VLCluster](https://github.com/VictoriaMetrics/operator/blob/459199b62bd78c30a8bda6d826ca98a07b4cc25a/docs/resources/vlcluster.md) and [VLAgent](https://github.com/VictoriaMetrics/operator/blob/459199b62bd78c30a8bda6d826ca98a07b4cc25a/docs/resources/vlagent.md). Compare your installed schemas and binary versions before relying on these mappings.

```sh
python3 deploy/operator-migration/test_convert.py -v
# Includes the Python suite, Helm lint and template, then the repository's
# topology, security and rollout checks. Requires Helm, Go and cached modules.
deploy/operator-migration/verify.sh
```

For the optional fixture check, stage the [released CRD bundle](https://raw.githubusercontent.com/VictoriaMetrics/operator/459199b62bd78c30a8bda6d826ca98a07b4cc25a/config/crd/overlay/crd.yaml) separately. With PyYAML and jsonschema available, run `python3 deploy/operator-migration/check_examples.py /path/to/crd.yaml`. It verifies SHA-256 `9362fcf82df73584aa6d97651090be324475345e8e48495eedf810557f00af84`, checks the three synthetic objects against the served v1 OpenAPI schemas with extra typo checks, and tests rejection of malformed specs. The VLCluster schema preserves unknown claim template fields, so the nested PVC also goes through VLSingle's PVC schema. These checks exercise offline conversion and rendering only. They do not test a running Operator, admission webhooks, storage binding or a live cutover.
