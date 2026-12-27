# Kubernetes discovery in ovagent

Run one agent per node with the node's `/var/log/pods` mounted read-only and a writable, persistent checkpoint directory. With the standard Kubernetes service environment and service account mount, the agent can start without an explicit API URL or node name.

```sh
ovagent -kubernetesCollector -tmpDataPath=/data \
  -remoteWrite.url=http://open-vlogs:9428/insert/native \
  -kubernetesCollector.excludeFilter='kubernetes.pod_annotations.logging.vlagent.io/exclude:=true or kubernetes.pod_namespace:in(test,logging)'
```

This example follows the [vlagent DaemonSet and filter conventions](https://docs.victoriametrics.com/victorialogs/vlagent/#filtering-kubernetes-logs). It skips annotated pods and both named namespaces before opening their log files. The annotation is available to the filter even when it is omitted from forwarded logs. Pod labels are forwarded by default. Other label and annotation groups are opt-in.

## Choose the discovery mode

- **Automatic in-cluster discovery** uses HTTPS with `KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT_HTTPS`, falling back to `KUBERNETES_SERVICE_PORT` for the port. The [projected service account](https://kubernetes.io/docs/tasks/run-application/access-api-from-pod/) supplies `token`, `ca.crt` and, when needed, `namespace` under `/var/run/secrets/kubernetes.io/serviceaccount`. Set `-kubernetesCollector.serviceAccountDir` for a different mount. Explicit CA and bearer source flags override the corresponding files. The agent reopens the token for each request. A missing token, invalid CA or partial service address fails startup.
- **Explicit API discovery** uses `-kubernetesCollector.apiServer`, `-kubernetesCollector.nodeName` and either `-kubernetesCollector.bearerTokenFile` or `-kubernetesCollector.bearerTokenEnv`. Supply `-kubernetesCollector.tlsCAFile` for a private CA. An explicit origin never inherits service account credentials. Use HTTPS outside loopback.
- **Path-only collection** uses `-kubernetesCollector.offline` to disable Kubernetes API access even inside a pod. Remote write still runs. Without any service host, port or API options, path-only collection is also the default outside Kubernetes. The path supplies pod namespace, name, UID, container name and restart count. A node-name filter requires an explicit `-kubernetesCollector.nodeName` in this mode. No pod labels are available. API-dependent exclusions and explicit requests for annotations, node metadata or namespace metadata fail startup.

In automatic mode, `-kubernetesCollector.nodeName` takes precedence over `NODE_NAME`. With neither set, the agent looks up its own pod by namespace and `HOSTNAME` (or the OS hostname) using a namespaced pod list and the [metadata.name selector](https://kubernetes.io/docs/concepts/overview/working-with-objects/field-selectors/). If the hostname differs from the pod name, inject `NODE_NAME` from the downward API's `spec.nodeName`.

## Grant only the permissions in use

The [official example role](https://docs.victoriametrics.com/victorialogs/vlagent/#deploy-on-kubernetes-without-helm) covers these requests. All resources are in the core API group. The node selector limits what the agent requests. A cluster-wide pod list permission still authorizes access across namespaces.

| Resource | Verbs | When used | Helm value under `agent.daemonset` |
| --- | --- | --- | --- |
| Pods | `list` | All API discovery, scoped by `spec.nodeName` after node resolution | `discovery: true` |
| Pods | `watch` | Early refresh on pod changes | `watch: true` |
| Namespaces | `list` | Namespace labels or annotations in filters or output | `namespaceMetadata: true` |
| Nodes | `get` | Node labels or annotations in filters or output | `nodeMetadata: true` |

The [Helm chart](deployment.md) explicitly selects offline mode by default. Discovery uses an explicit API origin and node name. Watches and additional permissions require discovery and are off by default. The two metadata switches grant access only. For example, this excludes namespaces whose `team` label is `restricted` without attaching namespace labels to logs.

```yaml
agent:
  enabled: true
  mode: daemonset
  daemonset:
    discovery: true
    namespaceMetadata: true
    excludeFilter: 'kubernetes.namespace_labels.team:=restricted'
```

## Failure and recovery

- Use one LogsQL filter with explicit metadata field names. Pipes, unknown fields and field-name wildcards whose dependencies cannot be determined are rejected. A missing key on a successfully retrieved Kubernetes object has ordinary LogsQL missing-field semantics. An unavailable object cannot stand in for an empty label map.
- Each refresh builds a new snapshot from [paginated lists](https://kubernetes.io/docs/reference/using-api/api-concepts/#retrieving-large-results-sets-in-chunks). A failed request, missing required namespace or mismatched node pauses reads until a complete refresh succeeds. The agent never falls back to path-only reads after an API error. Check `/ready` and `ovagent_collector_paused{source="kubernetes",reason="kubernetes_api"}`. Unmatched pod identities are skipped. Files that need a pod IP or container ID for filtering are skipped when that status is absent. A container ID must match the log file’s [restart count](https://kubernetes.io/docs/reference/kubernetes-api/core/pod-v1/). Older restarts can therefore remain uncollected when filtering by ID.
- Automatic discovery watches pods by default. Set `-kubernetesCollector.watch=false` for list-only discovery. An explicit API origin defaults to polling unless `-kubernetesCollector.watch` is enabled. A watch change or expiration triggers a fresh list. A denied watch falls back to polling. Node and namespace changes take effect at the next successful refresh.
- A refresh allows 30 seconds, 64 MiB of responses, 16 MiB per response, up to 128 pages of 250 objects per collection and 512 distinct namespaces referenced by discovered pods when namespace metadata is needed.

The [synthetic agent test](../cmd/ovagent/kubernetes_test.go) exercises two remote receivers and a private TLS API. The [collector tests](../internal/collector/kubernetes_discovery_test.go) cover permissions, pagination, missing status, token rotation and offline behavior. See the [Kubernetes drill](kubernetes-checks.md) for live deployment checks.
