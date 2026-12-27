# OpenShift application logs

Use one of these ClusterLogForwarder examples to forward the built-in `application` input through an authenticated HTTPS gateway to Open VLogs. Both examples manage the same resource, `openshift-logging/open-vlogs`. Applying the second replaces the first.

| Example | Logging Operator feature | Destination | Sample tenant |
| --- | --- | --- | --- |
| [HTTP JSON Lines](../../examples/openshift/http.yaml) | 6.5.0+ with `http.format: ndjson` | POST `/insert/jsonline` | `71:41` |
| [Elasticsearch bulk](../../examples/openshift/elasticsearch.yaml) | 6.4.2+ with `elasticsearch.headers` | Base `/insert/elasticsearch` | `71:42` |

[VictoriaLogs](https://docs.victoriametrics.com/victorialogs/data-ingestion/openshift/) documents those version thresholds. Its short snippets use `logging.openshift.io/v1` and `http.encoding`. The [Red Hat forwarding guide](https://docs.redhat.com/en/documentation/red_hat_openshift_logging/6.6/configure-set_up_log_forwarding) and [6.6 bundle CRD](https://github.com/openshift/cluster-logging-operator/blob/7428cdd12b3e1902ad17a06344da30bd8e01223c/bundle/manifests/observability.openshift.io_clusterlogforwarders.yaml) are the basis for these manifests. Use **`observability.openshift.io/v1`** and **`http.format`**. The [HTTP generator](https://github.com/openshift/cluster-logging-operator/blob/7428cdd12b3e1902ad17a06344da30bd8e01223c/internal/generator/vector/output/http/http.go) selects newline framing for `ndjson`. The [Elasticsearch generator](https://github.com/openshift/cluster-logging-operator/blob/7428cdd12b3e1902ad17a06344da30bd8e01223c/internal/generator/vector/output/elasticsearch/elasticsearch.go) selects `create`. The example supplies the required version (8) and index (`app-write`). Vector appends `/_bulk` to the base URL and probes `/_cluster/health`.

## Deploy one forwarder

1. Install the Red Hat OpenShift Logging Operator and confirm that the installed CRD supports the chosen fields. Review existing collectors to avoid duplicate collection. The built-in input covers application logs across the cluster. These examples request no audit or infrastructure logs.
2. Replace `logs.example.com` and the sample account and project IDs in a local copy. The gateway must authenticate the bearer token and enforce the authorized tenant. Treat tenant headers as routing metadata only. Allow the write path and, for bulk, the health probe. Preserve the `VL-*` headers and gzip bodies.
3. In `openshift-logging`, provision the gateway trust chain as ConfigMap `open-vlogs-ca` key `ca.crt` and a dedicated gateway token as Secret `open-vlogs-auth` key `token` through your secret manager. Keep certificate and hostname verification enabled. Use the raw token value without a `Bearer ` prefix. Keep credentials out of manifests, URLs and custom headers.
4. Apply the [service account and binding](../../examples/openshift/rbac.yaml) before creating the forwarder. The binding grants only `collect-application-logs`. Missing collection permissions can stop the collector. From the repository root, with the adjusted HTTP example (or substitute the bulk file), run

```sh
oc apply -f examples/openshift/rbac.yaml
forwarder=examples/openshift/http.yaml
oc apply --dry-run=server --validate=strict -f "$forwarder"
oc apply -f "$forwarder"
oc -n openshift-logging get clusterlogforwarders.observability.openshift.io open-vlogs -o yaml
```

Check the status conditions, then query the selected tenant for a known application event, for example `log_type:="application" kubernetes.namespace_name:="shop"`. The [ViaQ mapping](https://github.com/openshift/cluster-logging-operator/blob/7428cdd12b3e1902ad17a06344da30bd8e01223c/internal/generator/vector/filter/openshift/viaq/v1/filter.go) supplies `@timestamp`. The examples select the first available message from `msg,_msg,message` and group streams by namespace and container name. Pod names and labels remain searchable without creating a separate stream on each pod replacement. The bulk index does not select a tenant.

## Offline schema check

[validate.py](../../examples/openshift/validate.py) reads a local bundle CRD and checks its served v1 OpenAPI schema using PyYAML and jsonschema (tested with 6.0.3 and 4.25.1 respectively). It checks types, required fields, enums, patterns, bounds, API group and kind, and rejects unknown properties on structured objects. It skips Kubernetes CEL rules, admission, RBAC and resource resolution.

Both manifests passed the pinned [6.5](https://github.com/openshift/cluster-logging-operator/blob/8006810eb6fb61eda7e81b65e8ce0e0da4f3d7f1/bundle/manifests/observability.openshift.io_clusterlogforwarders.yaml), [6.6](https://github.com/openshift/cluster-logging-operator/blob/7428cdd12b3e1902ad17a06344da30bd8e01223c/bundle/manifests/observability.openshift.io_clusterlogforwarders.yaml) and [6.7](https://github.com/openshift/cluster-logging-operator/blob/0786d8d7c7488485552963b58b58a10a3b3c6d1b/bundle/manifests/observability.openshift.io_clusterlogforwarders.yaml) release branch schemas. The [6.4 branch](https://github.com/openshift/cluster-logging-operator/blob/a1242018cd9d300bc81d73b32f2d8ffb43dce81a/bundle/manifests/observability.openshift.io_clusterlogforwarders.yaml) accepted bulk and rejected HTTP `format`. These results apply to the linked branch snapshots. Check the CRD installed with your patch release.

To reproduce with a local copy of the 6.6 bundle file, verify its digest and run

```sh
crd=/path/to/observability.openshift.io_clusterlogforwarders.yaml
printf '%s  %s\n' af021fdfec60edfbd9bad1f5f9196cb66ef94262ccea26fa84e6831a0fa9edb6 "$crd" | shasum -a 256 -c - &&
python3 examples/openshift/validate.py "$crd" examples/openshift/http.yaml examples/openshift/elasticsearch.yaml
```

## Released Vector check

[The sender test](../../tests/senders/openshift_test.go) uses a real [Vector 0.64.0](https://github.com/vectordotdev/vector/releases/tag/v0.64.0) process and a standalone Open VLogs server. A [handwritten Vector configuration](../../tests/senders/config/openshift-vector.yaml) parses two synthetic CRI-O lines, models pod enrichment and a structured message, and uses the example paths and headers. A loopback TLS gateway checks a synthetic bearer marker and strips it before relaying the request. No OpenShift cluster, operator reconciliation, Secret mount or Kubernetes metadata lookup was exercised.

On macOS ARM64 both sinks sent gzip `application/x-ndjson` and received HTTP 200. Bulk returned a 201 acknowledgement per `create`. Both tenants returned the two expected messages with nanosecond timestamps, stream labels, pod metadata and no default-tenant rows. With a pre-write 503 on each path, Vector retried the same payload and each event appeared once. This check does not cover ambiguous failures after commit or guarantee exactly-once delivery.

The default Go test checks the manifests locally. The process test requires both binary paths and downloads nothing.

```sh
go test -run '^TestOpenShiftExamples$' ./tests/senders
export OPEN_VLOGS_TEST_SERVER=/absolute/path/to/open-vlogs
export OPEN_VLOGS_TEST_VECTOR=/absolute/path/to/vector
go test -race -count=1 -v -run '^TestReleasedVectorOpenShift$' ./tests/senders
OPEN_VLOGS_TEST_RETRY=1 go test -race -count=1 -v -run '^TestReleasedVectorOpenShift$' ./tests/senders
```
