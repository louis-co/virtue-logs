"""Offline check of example forwarders against a local operator bundle CRD."""

import argparse
from pathlib import Path

import yaml
from jsonschema import Draft4Validator


def close_objects(schema):
    # Kubernetes can prune unknown fields silently. Reject them in the examples
    # while keeping open maps (headers) and opaque ObjectMeta intact.
    if "properties" in schema:
        schema.setdefault("additionalProperties", False)
        for child in schema["properties"].values():
            close_objects(child)
    if "items" in schema:
        close_objects(schema["items"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("crd", type=Path)
    parser.add_argument("examples", nargs="+", type=Path)
    args = parser.parse_args()
    spec = yaml.safe_load(args.crd.read_text())["spec"]
    version = next(v for v in spec["versions"] if v["name"] == "v1" and v["served"])
    schema = version["schema"]["openAPIV3Schema"]
    schema["properties"]["apiVersion"]["enum"] = [spec["group"] + "/v1"]
    schema["properties"]["kind"]["enum"] = [spec["names"]["kind"]]
    schema.setdefault("required", []).extend(["apiVersion", "kind", "metadata", "spec"])
    close_objects(schema)
    validator = Draft4Validator(schema)
    for path in args.examples:
        error = next(validator.iter_errors(yaml.safe_load(path.read_text())), None)
        if error:
            raise SystemExit(f"{path} {error.json_path} {error.message}")
        print(f"{path} passed {args.crd}")


if __name__ == "__main__":
    main()
