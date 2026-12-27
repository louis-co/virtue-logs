#!/usr/bin/env python3
"""Convert one Operator v0.76.0 JSON export on stdin to a Helm overlay on stdout."""

import json
import re
import sys

API = "operator.victoriametrics.com/v1"
# Only diagnostic literals may reach stderr. Unknown field names, including
# arbitrary extraArgs keys, can themselves contain sensitive data.
KNOWN = set("""
    image imagePullSecrets clusterVersion componentVersion extraArgs extraEnvs extraEnvsFrom
    securityContext networkPolicy useStrictSecurity serviceAccountName serviceSpec serviceScrapeSpec
    storageDataPath storageMetadata removePvcAfterDelete persistentVolumeClaimRetentionPolicy
    retentionMaxDiskSpaceUsageBytes futureRetention retentionPeriod podDisruptionBudget maxUnavailable
    requestsLoadBalancer extraStorageNodes maintenanceInsertNodeIDs maintenanceSelectNodeIDs
    syslogSpec k8sCollector remoteWriteSettings remoteWrite headers basicAuth bearerTokenPath
    bearerTokenSecret oauth2 proxyURL tlsConfig secrets configMaps license paused port logLevel
    volumeName dataSource dataSourceRef selector emptyDir metadata volumes volumeMounts claimTemplates
    nodeSelector tolerations affinity podMetadata containers initContainers hostNetwork hpa vpa
    useDefaultResources useLegacyNaming resources limits requests claims accessModes storageClassName
    clusterDomainName disableAutomountServiceAccountToken disableSelfServiceScrape dnsConfig dnsPolicy
    enableServiceLinks hostAliases host_aliases livenessProbe logFormat logIngestedRows logNewStreams
    managedMetadata minReadySeconds preStopSleepSeconds priorityClassName readinessGates readinessProbe
    revisionHistoryLimitCount rollingUpdate rollingUpdateStrategy rollingUpdateStrategyBehavior
    runtimeClassName schedulerName startupProbe terminationGracePeriodSeconds topologySpreadConstraints
    updateStrategy tmpDataPath volumeAttributesClassName selectorLabels unhealthyPodEvictionPolicy
    sendTimeout volumeMode ephemeral-storage
    storage volumeClaimTemplate replicaCount tls httpAuth.password httpAuth.username
    storage.minFreeDiskSpaceBytes search.maxConcurrentRequests search.maxMemoryPerQuery
""".split())  # noqa: SIM905
MIB = 1 << 20
LABEL = r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?"


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError
    return obj


def invalid_number(_):
    raise ValueError


def note(message):
    print("REVIEW", message, file=sys.stderr)


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value)


class Conversion:
    def __init__(self):
        self.errors = []
        self.values = {
            "security": {"tlsSecret": "logs-serving-tls", "tokenSecret": "logs-access"},
            "networkPolicy": {"enabled": True, "clients": []},
        }

    def check(self, condition, path, reason):
        if not condition:
            self.errors.append(f"{path}: {reason}")
        return bool(condition)

    def fields(self, value, path, allowed):
        if not self.check(isinstance(value, dict), path, "expected object"):
            return {}
        for index, key in enumerate(value, 1):
            if key not in allowed.split():
                field = key if key in KNOWN else f"<redacted key #{index}>"
                self.errors.append(f"{path}.{field}: unmapped, requires manual review")
        return value

    def quantity(self, value, path, units):
        match = matches(r"([1-9][0-9]{0,15})(" + units + r")", value)
        if match:
            n, suffix = match.groups()
            base = 1024 if "i" in suffix else 1000
            size = int(n) * (base ** ("KMGTPE".index(suffix[0]) + 1) if suffix else 1)
            if size < 1 << 63:
                return size
        self.errors.append(f"{path}: invalid or unsupported positive size")
        return 0

    def claim(self, spec, path, target, role, reserve):
        agent = role == "agent"
        if "storage" not in spec:
            note(f"{path}.storage absent, creating fresh {'2Gi' if agent else '20Gi'} PVCs")
        else:
            path += ".storage"
            pvc = spec["storage"]
            if role != "single":
                storage = self.fields(pvc, path, "volumeClaimTemplate")
                path += ".volumeClaimTemplate"
                template = self.fields(storage.get("volumeClaimTemplate"), path, "spec")
                pvc = template.get("spec")
                path += ".spec"
            pvc = self.fields(pvc, path, "accessModes volumeMode resources storageClassName")
            self.check(pvc.get("accessModes", ["ReadWriteOnce"]) == ["ReadWriteOnce"],
                       path + ".accessModes", "requires ReadWriteOnce only")
            self.check(pvc.get("volumeMode", "Filesystem") == "Filesystem",
                       path + ".volumeMode", "requires Filesystem")
            resources = self.fields(pvc.get("resources"), path + ".resources", "requests")
            req = self.fields(resources.get("requests"), path + ".resources.requests", "storage")
            target["size"] = req.get("storage")
            if "storageClassName" in pvc:
                name = pvc["storageClassName"]
                if self.check(name == "" or (matches(LABEL + r"(?:\." + LABEL + ")*", name)
                                              and len(name) <= 253),
                              path + ".storageClassName", "expected DNS name or empty string"):
                    target["storageClassName"] = name or "-"
                    note(f"{path}.storageClassName mapped, verify provisioning of NEW volumes")
        size = self.quantity(target.get("size", "2Gi" if agent else "20Gi"),
                             path + ".resources.requests.storage", "(?:Ki|[MGTPE]i?)")
        self.check(size > reserve, path, "PVC must exceed free-space floor or queue limit")

    def resources(self, value, path, target, default_mib):
        resources = self.fields(value, path, "requests limits")
        out = target["resources"] = {}
        sizes = {}
        for side in ("requests", "limits"):
            p = path + "." + side
            row = self.fields(resources.get(side), p, "cpu memory")
            cpu = row.get("cpu")
            if type(cpu) is int:
                cpu = str(cpu) if 0 < cpu <= 999999999 else ""
            if not self.check(matches(r"[1-9][0-9]{0,8}m?", cpu), p + ".cpu",
                              "expected positive whole cores or millicores"):
                cpu = "1"
            memory = row.get("memory")
            size = self.quantity(memory, p + ".memory", "[MGT]i?")
            sizes[side] = (int(cpu[:-1]) if cpu.endswith("m") else int(cpu) * 1000, size)
            out[side] = {"cpu": cpu, "memory": memory}
        self.check(all(a <= b for a, b in zip(sizes["requests"], sizes["limits"])),
                   path, "requests exceed limits")
        limit = sizes["limits"][1] * 3 // (4 * MIB)
        self.check(limit > 0, path, "memory limit too small")
        if limit < default_mib:
            target["goMemoryLimit"] = f"{limit}MiB"
            note(f"{path} lowers GOMEMLIMIT to 75% of memory limit, rounded down to MiB")

    def role(self, spec, path, target, role):
        single, agent = role == "single", role == "agent"
        persistent = single or role == "storage"
        allowed = "replicaCount resources"
        if persistent:
            allowed += " retentionPeriod storage extraArgs"
        if role == "select":
            allowed += " extraArgs"
        if not persistent:
            allowed += " podDisruptionBudget"
        if agent:
            allowed += " storage remoteWrite"
        spec = self.fields(spec, path, allowed)
        replicas = spec.get("replicaCount", 1 if single or agent else None)
        if not self.check(type(replicas) is int and 1 <= replicas <= (1 if single else 64),
                          path + ".replicaCount", "expected 1 for single or 1..64 per role"):
            replicas = 1
        pod = target.setdefault("receiver", {"replicas": replicas}) if agent else target
        if agent and "replicaCount" not in spec:
            note("VLAgent.spec.replicaCount absent, using one receiver")
        if "podDisruptionBudget" in spec and not persistent:
            p = path + ".podDisruptionBudget"
            budget = self.fields(spec["podDisruptionBudget"], p, "minAvailable")
            minimum = budget.get("minAvailable")
            self.check(type(minimum) is int and 1 <= minimum < replicas,
                       p + ".minAvailable", "expected positive integer below replicaCount")
            pod["podDisruptionBudget"] = {"enabled": True, "minAvailable": minimum}
        if "resources" in spec:
            self.resources(spec["resources"], path + ".resources", target,
                           768 if persistent else 384 if agent else 512)
        if agent:
            self.receiver(spec, path, target)
            return replicas
        floor = "storage.minFreeDiskSpaceBytes"
        concurrent = "search.maxConcurrentRequests"
        keys = ([floor] if persistent else []) + ([concurrent] if single or role == "select" else [])
        args = self.fields(spec.get("extraArgs", {}), path + ".extraArgs", " ".join(keys))
        if concurrent in args and concurrent in keys:
            n = args[concurrent]
            if self.check(matches("[1-9][0-9]{0,5}", n) and int(n) <= 100000,
                          path + ".extraArgs." + concurrent, "expected string 1..100000"):
                self.values["query"] = {"maxConcurrentRequests": int(n)}
        if persistent:
            reserve = 512 * MIB
            if floor in args:
                reserve = self.quantity(args[floor], path + ".extraArgs." + floor, "(?:[KMGT]i?B)?")
                target["minFreeBytes"] = args[floor]
            self.claim(spec, path, target, role, reserve)
            period = spec.get("retentionPeriod", "7d")
            if "retentionPeriod" not in spec:
                note(f"{path}.retentionPeriod absent, using chart retention of 7d")
            match = matches(r"([1-9][0-9]{0,5})([hdwyM]?)", period)
            hours = 0
            if match:
                n, unit = match.groups()
                hours = int(n) * {"h": 1, "d": 24, "w": 168, "y": 8760, "M": 744, "": 744}[unit]
                if unit in ("M", ""):
                    period = f"{hours // 24}d"
                    note(f"{path}.retentionPeriod converted using 31 days/month (VictoriaLogs v1.57.0)")
            self.check(24 <= hours <= 36525 * 24, path + ".retentionPeriod",
                       "expected whole h/d/w/y or months, from 24h to 36525d")
            target["retentionPeriod"] = period
        return replicas

    def receiver(self, spec, path, target):
        p = path + ".remoteWrite"
        routes = spec.get("remoteWrite")
        if not self.check(isinstance(routes, list) and len(routes) == 1, p,
                          "requires exactly one native destination"):
            return
        p += "[0]"
        route = self.fields(routes[0], p, "url headers maxDiskUsage")
        self.check(route.get("url") in self.urls, p + ".url",
                   "expected the paired database service and /insert/native")
        tenant = {}
        headers = route.get("headers", [])
        if self.check(isinstance(headers, list), p + ".headers", "expected array"):
            for i, header in enumerate(headers):
                match = matches(r"(Account|Project)ID: *(0|[1-9][0-9]{0,9})", header)
                if self.check(match and int(match[2]) < 2**32 and match[1].lower() not in tenant,
                              f"{p}.headers[{i}]", "only unique uint32 AccountID and ProjectID allowed"):
                    tenant[match[1].lower()] = int(match[2])
        target["tenant"] = {"account": 0, "project": 0, **tenant}
        queue = route.get("maxDiskUsage", "256MiB")
        if "maxDiskUsage" not in route:
            note("No maxDiskUsage, using 256MiB. Upstream may derive a PVC limit or allow unlimited usage.")
        target["queueBytes"] = queue
        limit = self.quantity(queue, p + ".maxDiskUsage", "(?:[KMGT]i?B)?")
        self.claim(spec, path, target["receiver"], "agent", limit)
        note("Receiver redirected to this release over HTTPS. Verify single tenant (missing IDs = 0), "
             "new agent token, queue capacity and retry on full. Drain the old queue separately.")

    def convert(self, doc):
        if isinstance(doc, dict) and doc.get("kind") == "List":
            self.fields(doc, "List", "kind apiVersion metadata items")
            self.check(doc.get("apiVersion") == "v1", "List.apiVersion", "expected v1")
            meta = self.fields(doc.get("metadata", {}), "List.metadata",
                               "resourceVersion continue remainingItemCount selfLink")
            self.check(not meta.get("continue") and not meta.get("remainingItemCount"),
                       "List.metadata", "incomplete list")
            items = doc.get("items")
        else:
            items = [doc]
        if not self.check(isinstance(items, list) and 1 <= len(items) <= 2, "input",
                          "expected one database and optionally one VLAgent"):
            return
        objects = {}
        for i, item in enumerate(items):
            path = f"items[{i}]"
            obj = self.fields(item, path, "apiVersion kind metadata spec status")
            self.check(obj.get("apiVersion") == API, path + ".apiVersion", "expected " + API)
            kind = obj.get("kind")
            if not self.check(kind in ("VLSingle", "VLCluster", "VLAgent") and kind not in objects,
                              path + ".kind", "unknown or duplicate kind"):
                continue
            meta = obj.get("metadata")
            if not self.check(isinstance(meta, dict), kind + ".metadata", "expected object"):
                continue
            self.check(isinstance(obj.get("status", {}), dict), kind + ".status", "expected object")
            self.check(not meta.get("deletionTimestamp"), kind + ".metadata", "deletion pending")
            self.check(matches(LABEL, meta.get("name")), kind + ".metadata.name", "expected DNS label")
            if len(items) > 1 or "namespace" in meta:
                self.check(matches(LABEL, meta.get("namespace")), kind + ".metadata.namespace",
                           "expected explicit DNS label")
            objects[kind] = (meta, obj.get("spec"))
        if self.errors:
            return
        if not self.check(("VLSingle" in objects) != ("VLCluster" in objects), "input",
                          "requires exactly one VLSingle or VLCluster"):
            return
        single = "VLSingle" in objects
        kind = "VLSingle" if single else "VLCluster"
        meta, spec = objects[kind]
        self.values["mode"] = "single" if single else "cluster"
        storage = self.values["storage"] = {}
        if single:
            self.role(spec, "VLSingle.spec", storage, "single")
        else:
            spec = self.fields(spec, "VLCluster.spec", "vlstorage vlinsert vlselect")
            cluster = self.values["cluster"] = {}
            front = {}
            for role in ("storage", "insert", "select"):
                key = "vl" + role
                dest = storage if role == "storage" else front.setdefault(role, {})
                cluster[role + "Replicas"] = self.role(spec.get(key), "VLCluster.spec." + key, dest, role)
            for key in ("resources", "podDisruptionBudget"):
                self.check(front["insert"].get(key) == front["select"].get(key),
                           "VLCluster.spec.vlinsert/vlselect." + key, "chart requires identical settings")
            cluster.update(front["insert"])
            note("Storage replicas are distinct shards. Review availability and new service ports (9428).")
        if "VLAgent" in objects:
            agent_meta, agent_spec = objects["VLAgent"]
            ns = meta.get("namespace")
            self.check(agent_meta.get("namespace") == ns, "VLAgent.metadata.namespace",
                       "database and receiver must share a namespace")
            service, port = ("vlsingle", 9428) if single else ("vlinsert", 9481)
            self.urls = [f"{scheme}://{service}-{meta.get('name')}{suffix}:{port}/insert/native"
                         for scheme in ("http", "https")
                         for suffix in ("", f".{ns}.svc", f".{ns}.svc.cluster.local")]
            agent = self.values["agent"] = {"enabled": True, "mode": "receiver"}
            self.role(agent_spec, "VLAgent.spec", agent, "agent")


def main():
    if len(sys.argv) != 1:
        sys.exit("Usage: python3 convert.py < resource.json > values.json")
    try:
        raw = sys.stdin.buffer.read(8 * 1024 * 1024 + 1)
        if len(raw) > 8 * 1024 * 1024:
            sys.exit("Input exceeds 8 MiB")
        doc = json.loads(raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_number)
    except (ValueError, RecursionError):
        sys.exit("Invalid JSON, duplicate key or excessive nesting")
    note("Metadata (including annotations and labels) and status are not migrated. "
         "Check external policy, operator defaults and effective configuration.")
    note("Bare chart defaults to plaintext, no auth and same-namespace clients. This overlay requires "
         "TLS and bearer Secrets, with no client peers. Verify CNI, credentials and access before use.")
    note("New release and fresh volumes only. Never attach old data or queues. Review chart images, "
         "resource and query defaults, free-space floor, retention and PDBs before cutover.")
    conversion = Conversion()
    conversion.convert(doc)
    if conversion.errors:
        for error in conversion.errors:
            print("ERROR", error, file=sys.stderr)
        sys.exit(1)
    print(json.dumps(conversion.values, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
