# Run the chart on a disposable K3s node

The [lifecycle suite](../tests/kubernetes/lifecycle_test.go) exercises real Helm releases, workloads, service routing, projected credentials and persistent volume claims. A normal `go test` skips these checks. Build from a clean checkout and use a **fresh disposable Linux VM with no external network, user data or credentials**. The test creates namespaced workloads and cluster-wide RBAC, temporarily removes an insert deployment's replicas, replaces pods, and uninstalls each test release. Discard the guest and its disks after the run.

## What the tests exercise

| Scenario | Actions and required results |
| --- | --- |
| Single server | Ingest two identical rows, upgrade the query settings, write two more, recreate the pod, then roll back the release. The same claim and backing volume must serve four rows in the original tenant. |
| Cluster | Three storage, two insert, three select and two receiver pods. Check two disruption budgets, five distinct claims, direct writes, forwarded writes and tenant enforcement. Probe the query Service with new TLS connections throughout upgrade and rollback. Each request must return the expected rows or the expected empty result for its tenant. |
| Receiver outage | Scale both insert pods down. Write directly to a particular receiver, confirm a pending packet on that pod, recreate it and verify the backlog before restoring insert capacity. Replace a storage pod. All acknowledged occurrences and all five volume identities must survive. |
| Credential rotation | Rotate the administrator, then the relay writer using projected Secrets. Check the retired and current credentials on individual pods. Verify unchanged pod identities and a new write to reach eight occurrences after rollback. |
| Pod collection | Start with list-only discovery. Collect stdout, enable watches via Helm, then collect stderr and update a label while the pod keeps running. A third record must carry the changed label. Check the pod UID, IP, node, container name and ID. Rollback must revoke watch permission and preserve all three events without replay. Check that excluded namespaces and the default tenant remain empty. |
| NetworkPolicy | Enable a client, remove its label, then restore it. The same pod must reach the public health endpoint, lose access while DNS still works, and regain access. The uncredentialed BusyBox health probe skips certificate verification. Authenticated requests use the generated test CA. |

The suite stages the [Operator examples](operator-migration.md) through the real converter and applies the [secure overlay](../deploy/values/secure.yaml). It uses local-path volumes sized for the fixture, a 32 MiB free-space floor, a 64 MiB queue and one-second server policy reloads. Administrative and writer values and the temporary TLS key are generated inside the guest. The Helm values reference Secret names only.

## Prepare the inputs

Install Go, Python 3 and the module dependencies on the build host. Use the [Docker build instructions](deployment.md#build-the-images) for your guest architecture. Save both local tags, for example with `docker save open-vlogs:local ovagent:local -o ov-images.tar`. Use the same checkout for both images.

```sh
work=$(mktemp -d)
TARGETARCH=arm64 tests/kubernetes/stage.sh "$work/test"
```

The [staging script](../tests/kubernetes/stage.sh) refuses an existing output directory. It compiles a static Linux test executable, renders both Operator exports to JSON and copies the input chart, values and metadata audit policy. Use `TARGETARCH=amd64` for a corresponding guest. Copy the staged `test` directory to `/test` inside the VM.

## Inside the isolated VM

1. Provision [K3s with its matching airgap image bundle](https://docs.k3s.io/installation/airgap/) and Helm. Put the exported image archive with the K3s airgap images before startup. Ensure the guest has `rancher/mirrored-library-busybox:1.38.0`, CoreDNS, the `local-path` StorageClass, an enforcing NetworkPolicy controller and enough room for deployment surge. All application and fixture images use pull policy `Never`.
2. Before any pods start, give the agent's group read and traversal access to the **empty test** log tree. The recorded guest used `/var/log/pods` owned by root with group 65532 and mode `2750`. New CRI files inherited the group with mode `0640`. Pre-create `/var/lib/open-vlogs/ovagent` owned by UID and GID 65532 with mode `0700`. This group can read all logs in that fixture tree. Do not change a shared host's permissions to reproduce this setup.
3. Start a fresh single-node server named `oven` with a private kubeconfig for `https://127.0.0.1:6443`. The suite rejects other server addresses or node lists. The recorded run used a dummy interface with address `192.0.2.19/24`, host-gw Flannel and no external NIC. The kubelet sync frequency was five seconds to exercise projected volume updates promptly. Production propagation can take longer.
4. For an independent watch check, give K3s `--kube-apiserver-arg=audit-policy-file=/test/pod-audit.yaml` and `--kube-apiserver-arg=audit-log-path=/tmp/pod-audit.jsonl`. This [fixture policy](../tests/kubernetes/pod-audit.yaml) records metadata only for list/watch operations on pods by service accounts. The suite checks an accepted watch and a subsequent successful list for the test identity. Do not replace any existing audit policy.
5. Once DNS and the volume provisioner are ready, run the suite **only in this VM**.

```sh
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
export OPEN_VLOGS_TEST_DEPLOY=/test/deploy
export OPEN_VLOGS_TEST_K3S=disposable
export OPEN_VLOGS_TEST_POD_AUDIT=/tmp/pod-audit.jsonl
/test/kube.test -test.v -test.timeout=12m -test.run='^TestK3s'
```

Omitting `OPEN_VLOGS_TEST_POD_AUDIT` skips the audit evidence. The configuration, authorization, restart, label, tenant and network checks still run. Look for three individual passes and a zero exit status. The cluster test logs how many complete requests ran during each rollout. A controller timeout, unavailable request during the continuous check or failed assertion fails the run.

## Recorded evidence

On 26 December 2026, the initial rolling-update settings produced one timed-out request during each transition in a controlled run, across 58 upgrade and 56 rollback probes. With three seconds of minimum readiness and five seconds of shutdown delay for both stateless frontends, the same test completed 107 upgrade and 104 rollback requests without failure. This comparison used the same server and agent images from `d1ade7f`. These samples demonstrate the specific failure and retest. They cannot guarantee uninterrupted service on every network.

The fixture ran on ARM64 Linux in a local VM with four virtual CPUs, 4,608 MiB of RAM, ephemeral ext4 storage, [K3s v1.37.4+k3s1](https://github.com/k3s-io/k3s/releases/tag/v1.37.4%2Bk3s1) and Helm 4.3.3. The ten pods share one kernel and one storage device. Read the [separate guest recovery checks](multihost.md) and [two-replica failover test](ha.md) for different failures. No managed cluster, multi-node volume failover, cloud load balancer or physical power loss was tested here.

A second VM boot used fresh Docker images built from `8d6ce10`. All three suites passed, including 106 upgrade and 104 rollback probes with no failed requests. The collector retained its three expected CRI records through the permission changes. The API audit showed the accepted watch after upgrade and a return to listing on rollback. The same test client gained, lost and regained access as its pod labels changed.
