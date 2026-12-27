"""Optional release check for synthetic fixtures only. Requires PyYAML and jsonschema."""

import hashlib
import json
import sys
from pathlib import Path

import yaml
from jsonschema import Draft4Validator

SHA256 = "9362fcf82df73584aa6d97651090be324475345e8e48495eedf810557f00af84"
KINDS = {"VLSingle", "VLCluster", "VLAgent"}


def restrict(schema):
    # Kubernetes can prune unknown fields. Catch typos even where the schema
    # doesn't explicitly set additionalProperties to false.
    if "properties" in schema and not schema.get("x-kubernetes-preserve-unknown-fields"):
        schema.setdefault("additionalProperties", False)
        for child in schema["properties"].values():
            restrict(child)
    if "items" in schema:
        restrict(schema["items"])


def main():
    if len(sys.argv) != 2:
        sys.exit("Usage: python3 check_examples.py /path/to/operator-v0.76.0-crd.yaml")
    data = Path(sys.argv[1]).read_bytes()
    if hashlib.sha256(data).hexdigest() != SHA256:
        sys.exit("Expected the pinned v0.76.0 CRD bundle")
    schemas = {}
    for doc in yaml.safe_load_all(data):
        spec = doc["spec"]
        kind = spec["names"]["kind"]
        if spec["group"] == "operator.victoriametrics.com" and kind in KINDS:
            version = next(v for v in spec["versions"] if v["name"] == "v1" and v["served"])
            schema = version["schema"]["openAPIV3Schema"]
            restrict(schema)
            schemas[kind] = schema
        if schemas.keys() == KINDS:
            break
    pvc = schemas["VLSingle"]["properties"]["spec"]["properties"]["storage"]
    examples = Path(__file__).parent / "examples"
    single = json.loads((examples / "single.json").read_text())
    cluster, agent = json.loads((examples / "cluster-agent.json").read_text())["items"]
    for obj in (single, cluster, agent):
        kind = obj["kind"]
        validator = Draft4Validator(schemas[kind])
        validator.validate(obj)
        if validator.is_valid(dict(obj, spec=[])):
            sys.exit("Expected non-object spec to fail validation")
        print(kind, "passed v0.76.0 schema")
    # The VLCluster CRD preserves unknown fields under volumeClaimTemplate.
    template = cluster["spec"]["vlstorage"]["storage"]["volumeClaimTemplate"]
    Draft4Validator(pvc).validate(template["spec"])
    print("VLCluster nested PVC also passed VLSingle's PVC schema")


if __name__ == "__main__":
    main()
