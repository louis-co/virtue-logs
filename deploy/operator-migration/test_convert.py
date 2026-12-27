"""Exercise the shipped stdin/stdout interface without a cluster or client library."""

import json
import subprocess
import sys
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
MARKER = "private-test-marker"


def example(name="single"):
    return json.loads((HERE / "examples" / (name + ".json")).read_text())


class ConversionTests(unittest.TestCase):
    def run_cli(self, obj, *errors):
        data = obj if isinstance(obj, bytes) else json.dumps(obj).encode()
        run = subprocess.run([sys.executable, str(HERE / "convert.py")],
                             input=data, capture_output=True, check=False)
        self.assertNotIn(MARKER.encode(), run.stdout + run.stderr)
        stderr = run.stderr.decode()
        self.assertNotIn("Traceback", stderr)
        if errors:
            self.assertEqual(run.returncode, 1, stderr)
            self.assertEqual(run.stdout, b"")
            for part in errors:
                self.assertIn(part, stderr)
            return None
        self.assertEqual(run.returncode, 0, stderr)
        values = json.loads(run.stdout)
        self.assertEqual(values["security"], {"tlsSecret": "logs-serving-tls", "tokenSecret": "logs-access"})
        self.assertEqual(values["networkPolicy"], {"enabled": True, "clients": []})
        for part in ("plaintext", "fresh volumes", "annotations", "status"):
            self.assertIn(part, stderr)
        return values

    def test_single(self):
        obj = example()
        obj["metadata"]["annotations"] = {"last-applied": MARKER}
        obj["status"] = {"reason": MARKER}
        values = self.run_cli(obj)
        self.assertEqual(values["mode"], "single")
        self.assertEqual(values["storage"], {
            "size": "80Gi", "storageClassName": "fast-ssd", "minFreeBytes": "2GiB",
            "retentionPeriod": "62d", "resources": obj["spec"]["resources"],
        })
        self.assertEqual(values["query"], {"maxConcurrentRequests": 5})

    def test_defaults_and_units(self):
        obj = example()
        obj["spec"] = {}
        self.assertEqual(self.run_cli(obj)["storage"], {"retentionPeriod": "7d"})
        obj["spec"] = example()["spec"]
        obj["spec"]["storage"]["storageClassName"] = ""
        for period, expected in (("1", "31d"), ("24h", "24h"), ("100y", "100y"), ("36525d", "36525d")):
            obj["spec"]["retentionPeriod"] = period
            storage = self.run_cli(obj)["storage"]
            self.assertEqual(storage["retentionPeriod"], expected)
            self.assertEqual(storage["storageClassName"], "-")

    def test_cluster_receiver(self):
        obj = example("cluster-agent")
        values = self.run_cli(obj)
        self.assertEqual(values["mode"], "cluster")
        self.assertEqual(values["storage"]["size"], "100Gi")
        self.assertEqual(values["storage"]["retentionPeriod"], "4w")
        self.assertEqual(values["query"], {"maxConcurrentRequests": 2})
        self.assertEqual(values["cluster"], {
            "insertReplicas": 2, "selectReplicas": 3, "storageReplicas": 3,
            "resources": obj["items"][0]["spec"]["vlinsert"]["resources"],
            "goMemoryLimit": "384MiB", "podDisruptionBudget": {"enabled": True, "minAvailable": 1},
        })
        self.assertEqual(values["agent"], {
            "enabled": True, "mode": "receiver", "queueBytes": "2GiB",
            "tenant": {"account": 7, "project": 4}, "receiver": {"replicas": 2, "size": "8Gi"},
        })
        self.assertNotIn("agent", self.run_cli(obj["items"][0]))

    def test_receiver_first(self):
        obj = example("cluster-agent")
        obj["items"].reverse()
        obj["items"][1] = example()
        agent = obj["items"][0]["spec"]
        agent["remoteWrite"] = [{"url": "http://vlsingle-events:9428/insert/native"}]
        agent["podDisruptionBudget"] = {"minAvailable": 1}
        del agent["storage"]
        out = self.run_cli(obj)["agent"]
        self.assertEqual(out["receiver"]["podDisruptionBudget"]["minAvailable"], 1)
        self.assertEqual(out["tenant"], {"account": 0, "project": 0})
        self.assertEqual(out["queueBytes"], "256MiB")

    def test_envelope(self):
        for raw in (b'{"a":1,"a":2}', b'{"private-test-marker":', b'{"x":NaN}', b'\xff'):
            self.run_cli(raw, "Invalid JSON")
        for obj, part in (([], "object"), ({"kind": "Secret"}, "kind"),
                          (dict(example(), apiVersion="v1"), "apiVersion"),
                          (dict(example(), spec=None), "spec"), (dict(example(), metadata={}), "name")):
            self.run_cli(obj, part)
        obj = example("cluster-agent")
        db, agent = obj["items"]
        for items in ([], [agent], [db, db], [db, example()], [db, agent, agent]):
            self.run_cli(dict(obj, items=items), "ERROR")
        obj["metadata"]["continue"] = MARKER
        self.run_cli(obj, "incomplete list")

    def test_no_secret_echo_and_multiple_unmapped_fields(self):
        obj = example()
        obj["spec"].update({
            "extraArgs": {"httpAuth.password": MARKER, "tls": "true", MARKER: MARKER},
            "imagePullSecrets": [{"name": MARKER}], "extraEnvs": [{"name": MARKER, "value": MARKER}],
            "retentionMaxDiskSpaceUsageBytes": "10GB", "networkPolicy": {},
        })
        self.run_cli(obj, "spec.extraArgs.httpAuth.password", "spec.extraArgs.tls",
                     "redacted key #3", "imagePullSecrets", "extraEnvs",
                     "retentionMaxDiskSpaceUsageBytes", "networkPolicy")

    def test_invalid_settings(self):
        for key, bad in {
            "retentionPeriod": ["0d", "23h", "36526d", "1200M", "7m", 7, None],
            "replicaCount": [True, "1", 2, 0],
            "extraArgs": [{"search.maxConcurrentRequests": n} for n in (2, "0", "100001")],
            "resources": [None, {}, {"limits": {"cpu": 1, "memory": "1Gi"}}],
            "storage": [{"volumeName": MARKER}, {"volumeClaimTemplate": {}}],
        }.items():
            for value in bad:
                obj = example()
                obj["spec"][key] = value
                self.run_cli(obj, "spec." + key)
        obj = example()
        obj["spec"]["resources"]["limits"]["cpu"] = "1m"
        obj["spec"]["storage"].update({"dataSource": {}, "selector": {}, "volumeMode": "Block",
                                       "accessModes": ["ReadWriteMany"], "storageClassName": MARKER + "/"})
        obj["spec"]["storage"]["resources"]["requests"]["storage"] = "2Gi"
        self.run_cli(obj, "requests exceed", "dataSource", "selector", "volumeMode",
                     "accessModes", "storageClassName", "PVC must exceed")

    def test_conflicts_and_unsafe_routing(self):
        obj = example("cluster-agent")
        db, agent = obj["items"]
        insert = db["spec"]["vlinsert"]
        insert["resources"]["requests"]["cpu"] = "300m"
        insert["podDisruptionBudget"]["minAvailable"] = 2
        db["spec"]["vlstorage"]["replicaCount"] = 65
        db["spec"]["vlstorage"]["storage"]["volumeClaimTemplate"]["spec"]["volumeName"] = MARKER
        self.run_cli(obj, "vlstorage.replicaCount", "vlinsert/vlselect.resources", "volumeName",
                     "vlinsert/vlselect.podDisruptionBudget", "minAvailable")
        obj = example("cluster-agent")
        agent = obj["items"][1]
        agent["metadata"]["namespace"] = "other"
        agent["spec"]["k8sCollector"] = {"enabled": True}
        self.run_cli(obj, "namespace", "k8sCollector")
        obj = example("cluster-agent")
        agent = obj["items"][1]["spec"]
        route = agent["remoteWrite"][0]
        for routes in ([], [route, route], [None]):
            agent["remoteWrite"] = routes
            self.run_cli(obj, "remoteWrite")
        for override in ({"url": route["url"] + "?" + MARKER}, {"url": "http://other:9481/insert/native"},
                         {"url": route["url"].replace("/native", "/multitenant/native")},
                         {"basicAuth": {"password": MARKER}}, {"headers": ["Authorization: " + MARKER]},
                         {"headers": ["AccountID:4294967296"]}, {"headers": ["ProjectID:1"] * 2},
                         {"maxDiskUsage": "8GiB"}, {"maxDiskUsage": "0"}):
            agent["remoteWrite"] = [dict(route, **override)]
            self.run_cli(obj, "ERROR")


if __name__ == "__main__":
    unittest.main()
