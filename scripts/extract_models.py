"""Refresh models.json from the pinned public CRD chart and connector descriptors.

Usage: python3 scripts/extract_models.py
Requires helm and PyYAML 6. Regenerating language bindings from models.json is offline.
"""
from hashlib import sha256
import json
from pathlib import Path
import subprocess
import tarfile
from tempfile import TemporaryDirectory
from urllib.request import urlopen

import yaml

VERSION = "0.43.0"
ARCHIVE = "01bca4a47ffe8ba4b152a9c3d9083486f275407f3ef324c49f1a80f445df93fb"
# SHA-256 of each published connection and selector schema, in that order.
DIGESTS = {
    "synthetic": [
        "c285f4c11553d13a7813d96a1c9e7a181b45dcd24e98a5f1631bd176f472f49d",
        "f2bc86898d3d2d182032758d99f06eb270cbc5b68b30e469b5b9b82461d2d07b"
    ],
    "s3": [
        "09abe49c627dad659d15bffc4098539033a59cc6230d6bc0dc22f892118eb916",
        "0d2df14a4347ca4122632e4e37402c3853a97093f1a09f4a463474a146e8450e"
    ],
    "gcs": [
        "97cce151e225a4423b80890ce6624ae6584df8d99d3f5dfd7c843be2d9a5f9c9",
        "0d2df14a4347ca4122632e4e37402c3853a97093f1a09f4a463474a146e8450e"
    ],
    "bigquery": [
        "a3f00e768a032bdc4c1e8c296fe4cf51f700be88550b31d4011fc9214e1d1eb7",
        "deda40edb62827f121d1b9784319fd9b6790902310255cf2c48af75e50dc3100"
    ],
    "iceberg": [
        "ebb88cc18074d2516ca3c40f4cbc00a2efac1afa4ecdc8857b7ea0bbd9f6b331",
        "022501059ec277779b0b0eb2afb7195366b656a5c8a21959e75a4580f16cdfce"
    ],
    "paimon": [
        "670f4d9ea13c8c3e63f898d6bc9ddfbe918ca735fe63ca4f32569c3b43f980b7",
        "85d827bf44b4213e697ea49d863d60271510cf022cc1100362f3d2cc6b3b20d1"
    ]
}
CORE = {
    "ArtifactStore", "BallistaCluster", "ProkrustPolicy", "Table", "TableSnapshot",
    "Graph", "GraphSnapshot", "SnapshotBuild", "SnapshotPreparation", "PredictionQuery",
    "TrainingRun", "TrainingStudy", "Model", "PredictionRun", "InferenceEndpoint",
}


def normalize(schema):
    # Kubernetes uses nullable and sometimes also includes null in its string enums.
    if None in schema.get("enum", []):
        schema["nullable"] = True
        schema["enum"].remove(None)
    if "const" in schema:
        schema["enum"] = [schema["const"]]
    for child in schema.get("properties", {}).values():
        if isinstance(child, dict):
            normalize(child)
    for key in ("items", "additionalProperties"):
        if isinstance(schema.get(key), dict):
            normalize(schema[key])
    return schema


def extract(archive, fetch):
    if sha256(archive.read_bytes()).hexdigest() != ARCHIVE:
        raise ValueError("Unexpected CRD chart archive")
    models, connections = {}, {}
    with tarfile.open(archive) as chart:
        def read(name):
            return yaml.safe_load(chart.extractfile("prokrust-crds/" + name))

        for item in chart.getnames():
            if not item.startswith("prokrust-crds/files/crds/") or not item.endswith(".yaml"):
                continue
            crd = read(item.split("/", 1)[1])["spec"]
            kind = crd["names"]["kind"]
            if kind in CORE:
                version, = (v for v in crd["versions"] if v["storage"])
                models[kind + "Spec"] = normalize(version["schema"]["openAPIV3Schema"]["properties"]["spec"])
        if set(models) != {k + "Spec" for k in CORE}:
            raise ValueError("Incomplete control schemas")

        for dep in read("Chart.lock")["dependencies"]:
            name, release = dep["name"], dep["version"]
            provider = name.removeprefix("prokrust-").removesuffix("-crds")
            crd = read(f"charts/{name}/templates/connection.yaml")["spec"]
            version, = (v for v in crd["versions"] if v["storage"])
            kind = crd["names"]["kind"]
            spec, selector = kind + "Spec", kind.removesuffix("Connection") + "Selector"
            connections[kind] = {
                "apiVersion": crd["group"] + "/" + version["name"], "kind": kind,
                "spec": spec, "selector": selector, "schemaVersion": "v1",
                "providerId": "prokrust.ai/" + provider, "release": release,
            }
            for filename, model, digest in zip(("connection", "selector"), (spec, selector), DIGESTS[provider], strict=True):
                raw = fetch(provider, release, filename + "-v1.json")
                if sha256(raw).hexdigest() != digest:
                    raise ValueError(f"Unexpected {provider} {filename} schema")
                models[model] = normalize(json.loads(raw))
    if len(connections) != len(DIGESTS):
        raise ValueError("Incomplete connector schemas")
    return {"crds": VERSION, "connections": connections, "models": models}


def fetch_schema(provider, release, file):
    url = f"https://raw.githubusercontent.com/prokrust-ai/connector-{provider}/v{release}/charts/connector-{provider}/files/registry/{file}"
    with urlopen(url, timeout=30) as response:
        return response.read()


def main():
    with TemporaryDirectory() as directory:
        subprocess.run(["helm", "pull", "oci://ar.prokrust.io/charts/prokrust-crds",
                        "--version", VERSION, "--destination", directory], check=True)
        result = extract(Path(directory) / f"prokrust-crds-{VERSION}.tgz", fetch_schema)
    Path(__file__).with_name("models.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
