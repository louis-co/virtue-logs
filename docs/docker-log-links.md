# Docker log links in Kubernetes

Some Docker nodes expose each pod log as a symlink into the Docker data directory, as described in the [vlagent DaemonSet guide](https://docs.victoriametrics.com/victorialogs/vlagent/#deploy-on-kubernetes-without-helm). Enable this option only on those nodes. Regular CRI and Docker JSON files already work without it.

Mount the node's pod log tree and Docker containers directory **read-only** at their original absolute paths. Give the agent access to the log files and directories it needs. Keep its writable checkpoint and queue directory on a separate persistent mount. No Docker socket or additional Kubernetes API permissions are required.

```sh
ovagent -kubernetesCollector \
  -kubernetesCollector.logsPath=/var/log/pods \
  -kubernetesCollector.dockerRoot=/var/lib/docker/containers \
  -tmpDataPath=/data \
  -remoteWrite.url=http://open-vlogs:9428/insert/native
```

The [Helm DaemonSet](deployment.md#docker-pod-log-symlinks) mounts this directory when `agent.daemonset.dockerRoot` is set. The Open VLogs flag `-kubernetesCollector.dockerRoot` defaults to empty. A configured directory must exist and be a clean absolute literal path without a trailing slash, wildcards, parent traversal or symlink components. Use the directory containing the container IDs. The ordinary file collector and the default Kubernetes collector continue to skip symlinks.

## Which links qualify

- Only the final `<restart>.log` in `<namespace>_<pod>_<uid>/<container>/<restart>.log` under the pod root can be a link. Point the collector at the pod tree. The additional links in `/var/log/containers` are unsupported.
- The link must contain exactly `<dockerRoot>/<id>/<id>-json.log`. Both IDs must be the same 64 lowercase hexadecimal digits. Relative targets, chained links, symlinked directories, hard-linked targets, special files and rotation suffixes are skipped. The collector reads the link text and opens the validated components relative to directory descriptors with symlink following disabled.
- [Kubernetes discovery and exclusions](kubernetes-discovery.md) apply before the log is opened. API discovery also requires the container ID for that name and restart count to match the Docker ID. Missing status, a different ID or a pod absent from the current node list prevents collection. A failed API refresh or inaccessible Docker root pauses reads until a successful refresh.
- With path-only collection, including `-kubernetesCollector.offline`, the pod path and Docker ID supply the metadata. Only use this mode on trusted, node-managed trees. It cannot verify the pod-to-container association or use API-dependent exclusion filters.

## Restarts and rotation

After an agent restart, the checkpoint uses the pod log path and the target file's device, inode and content fingerprint. Keep the checkpoint mount across restarts. During live Docker rotation the collector drains an already-open old file while the link remains valid for the same ID, then retires the descriptor after the rotation wait. It does not search Docker directories for rotated siblings. Unread data in a rotated file can be lost if the agent is down during rotation.

A container restart normally creates another numbered pod log and a new Docker ID. In API mode an older restart's link stops qualifying once the status reports the new restart. A replacement pod also needs its own matching UID. In path-only mode valid links for multiple restarts can be read independently. A missing or rejected link stops reads on the old descriptor at the next discovery pass.
