"""Refresh models.json from the pinned public CRD chart and connector descriptors.

Usage: python3 scripts/extract_models.py
Requires helm and PyYAML 6. Regenerating language bindings from models.json is offline.
"""

import json
import subprocess
import tarfile
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.request import urlopen

import yaml

VERSION = "0.43.0"
ARCHIVE = "01bca4a47ffe8ba4b152a9c3d9083486f275407f3ef324c49f1a80f445df93fb"
# SHA-256 of each published connection and selector schema, in that order.
DIGESTS = {
    "synthetic": [
        "c285f4c11553d13a7813d96a1c9e7a181b45dcd24e98a5f1631bd176f472f49d",
        "f2bc86898d3d2d182032758d99f06eb270cbc5b68b30e469b5b9b82461d2d07b",
    ],
    "s3": [
        "09abe49c627dad659d15bffc4098539033a59cc6230d6bc0dc22f892118eb916",
        "0d2df14a4347ca4122632e4e37402c3853a97093f1a09f4a463474a146e8450e",
    ],
    "gcs": [
        "97cce151e225a4423b80890ce6624ae6584df8d99d3f5dfd7c843be2d9a5f9c9",
        "0d2df14a4347ca4122632e4e37402c3853a97093f1a09f4a463474a146e8450e",
    ],
    "bigquery": [
        "a3f00e768a032bdc4c1e8c296fe4cf51f700be88550b31d4011fc9214e1d1eb7",
        "deda40edb62827f121d1b9784319fd9b6790902310255cf2c48af75e50dc3100",
    ],
    "iceberg": [
        "ebb88cc18074d2516ca3c40f4cbc00a2efac1afa4ecdc8857b7ea0bbd9f6b331",
        "022501059ec277779b0b0eb2afb7195366b656a5c8a21959e75a4580f16cdfce",
    ],
    "paimon": [
        "670f4d9ea13c8c3e63f898d6bc9ddfbe918ca735fe63ca4f32569c3b43f980b7",
        "85d827bf44b4213e697ea49d863d60271510cf022cc1100362f3d2cc6b3b20d1",
    ],
}
# Verified standalone releases outside Chart.lock. Version, descriptor SHA-256, CRD SHA-256.
STANDALONE = {
    "github": [
        "1.1.1",
        "bd53b942f664a0ffb83b6d10e3aec9a98708a52fff36d7327ec4f820f8c4ed1b",
        "cd654be5528f4310a75283a6f0706c418603df56da60d8528c7c992f0b3a97aa",
    ],
    "adls": [
        "1.0.0",
        "6acd064bfb7681ac68c51f10d74fcd97bd2b52c62f21cbb67a3dceb264418992",
        "d50c7ab4d54f31653769cce95c849ace6e707ff648af8839a76286c258f62e22",
    ],
    "databricks": [
        "1.0.0",
        "210b19cea1dde9a54bb1579556bc1c7bd3202cb5cdf325b4fa2ddc8cbb42ac4f",
        "49e99714c5265398fee48a76e0ca7a3cd4fbbafff449eaaa4b58effa8cc46985",
    ],
    "postgres": [
        "1.0.0",
        "73fa7f81c144fa9a15c5ce434d361cbd44260b624ab36d524e381dd13fe1e893",
        "6b03db91fe8221c97683e032939e89f5bfefa9cf3f1a167464e2abc93e447be1",
    ],
    "redshift": [
        "1.0.0",
        "c49aa40bb63e5a05542a5df46bb628eb1a38e830dee314a1ab9197c3696f666d",
        "fff5ac96cfa05b3329986d11bdddc7d6d943cd134f6d5440661acdcdaae3fd06",
    ],
    "snowflake": [
        "1.0.0",
        "1dd5b0a408a02ba1ad9111a1e6b8b7c9f86d7e5f6a4ccf7fc96f28b9d0d10dbf",
        "478bdcb2601550d5dedae8b29449a6e5faea2d0f30a83c9eb846b1aa01379817",
    ],
}
CORE = {
    "ArtifactStore",
    "BallistaCluster",
    "ProkrustPolicy",
    "Table",
    "TableSnapshot",
    "Graph",
    "GraphSnapshot",
    "SnapshotBuild",
    "SnapshotPreparation",
    "PredictionQuery",
    "TrainingRun",
    "TrainingStudy",
    "Model",
    "PredictionRun",
    "InferenceEndpoint",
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
            if not item.startswith("prokrust-crds/files/crds/") or not item.endswith(
                ".yaml"
            ):
                continue
            crd = read(item.split("/", 1)[1])["spec"]
            kind = crd["names"]["kind"]
            if kind in CORE:
                (version,) = (v for v in crd["versions"] if v["storage"])
                models[kind + "Spec"] = normalize(
                    version["schema"]["openAPIV3Schema"]["properties"]["spec"]
                )
        if set(models) != {k + "Spec" for k in CORE}:
            raise ValueError("Incomplete control schemas")

        for dep in read("Chart.lock")["dependencies"]:
            name, release = dep["name"], dep["version"]
            provider = name.removeprefix("prokrust-").removesuffix("-crds")
            crd = read(f"charts/{name}/templates/connection.yaml")["spec"]
            (version,) = (v for v in crd["versions"] if v["storage"])
            kind = crd["names"]["kind"]
            spec, selector = kind + "Spec", kind.removesuffix("Connection") + "Selector"
            connections[kind] = {
                "apiVersion": crd["group"] + "/" + version["name"],
                "kind": kind,
                "spec": spec,
                "selector": selector,
                "schemaVersion": "v1",
                "providerId": "prokrust.ai/" + provider,
                "release": release,
            }
            for filename, model, digest in zip(
                ("connection", "selector"),
                (spec, selector),
                DIGESTS[provider],
                strict=True,
            ):
                raw = fetch(provider, release, filename + "-v1.json")
                if sha256(raw).hexdigest() != digest:
                    raise ValueError(f"Unexpected {provider} {filename} schema")
                models[model] = normalize(json.loads(raw))
    if len(connections) != len(DIGESTS):
        raise ValueError("Incomplete connector schemas")
    for provider, (release, descriptor_sha, crd_sha) in STANDALONE.items():
        add_standalone(
            models, connections, provider, release, descriptor_sha, crd_sha, fetch
        )
    return {"crds": VERSION, "connections": connections, "models": models}


def add_standalone(
    models, connections, provider, release, descriptor_sha, crd_sha, fetch
):
    def pinned(filename, expected):
        data = fetch(provider, release, filename)
        if sha256(data).hexdigest() != expected:
            raise ValueError(f"Unexpected {provider} {filename} digest")
        return data

    descriptor = json.loads(pinned("descriptor.json", descriptor_sha))
    crd = yaml.safe_load(pinned("connection.yaml", crd_sha))["spec"]
    (version,) = (v for v in crd["versions"] if v["storage"] and v["served"])
    (resource,) = descriptor["connectionKinds"]
    (selector,) = descriptor["selectorSchemas"]
    kind = crd["names"]["kind"]
    api_version = crd["group"] + "/" + version["name"]
    if (
        descriptor["providerId"] != "prokrust.ai/" + provider
        or descriptor["release"] != release
        or resource["apiVersion"] != api_version
        or resource["kind"] != kind
        or resource["plural"] != crd["names"]["plural"]
        or resource["scope"] != crd["scope"]
        or crd["scope"] != "Namespaced"
        or kind in connections
        or not kind.endswith("Connection")
        or selector["schemaVersion"] != "v1"
        or not selector["defaultForNew"]
    ):
        raise ValueError(f"Inconsistent {provider} descriptor and CRD")
    spec_name = kind + "Spec"
    selector_name = kind.removesuffix("Connection") + "Selector"
    for model, pin, filename in (
        (spec_name, resource["schema"], "connection-v1.json"),
        (selector_name, selector, "selector-v1.json"),
    ):
        if (
            pin["file"] != filename
            or model in models
            or not pin["sha256"].startswith("sha256:")
        ):
            raise ValueError(f"Invalid {provider} schema pin for {model}")
        models[model] = normalize(json.loads(pinned(filename, pin["sha256"][7:])))
    crd_spec = version["schema"]["openAPIV3Schema"]["properties"]["spec"]
    if set(crd_spec["properties"]) != set(models[spec_name]["properties"]) or set(
        crd_spec["required"]
    ) != set(models[spec_name]["required"]):
        raise ValueError(f"Inconsistent {provider} connection fields")
    connections[kind] = {
        "apiVersion": api_version,
        "kind": kind,
        "spec": spec_name,
        "selector": selector_name,
        "schemaVersion": selector["schemaVersion"],
        "providerId": descriptor["providerId"],
        "release": release,
    }


def fetch_schema(provider, release, file):
    repo = f"prokrust-ai/connector-{provider}"
    if file == "connection.yaml":
        url = f"https://raw.githubusercontent.com/{repo}/v{release}/charts/prokrust-{provider}-crds/templates/connection.yaml"
    elif provider in STANDALONE:
        url = f"https://github.com/{repo}/releases/download/v{release}/{file}"
    else:
        url = f"https://raw.githubusercontent.com/{repo}/v{release}/charts/connector-{provider}/files/registry/{file}"
    with urlopen(url, timeout=30) as response:
        return response.read()


def main():
    with TemporaryDirectory() as directory:
        subprocess.run(
            [
                "helm",
                "pull",
                "oci://ar.prokrust.io/charts/prokrust-crds",
                "--version",
                VERSION,
                "--destination",
                directory,
            ],
            check=True,
        )
        result = extract(Path(directory) / f"prokrust-crds-{VERSION}.tgz", fetch_schema)
    Path(__file__).with_name("models.json").write_text(
        json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
