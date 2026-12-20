#!/usr/bin/env python3
"""Generate Rust spec types from the pinned, offline CRD and connector schemas."""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
INPUT = ROOT / "scripts/models.json"
OUTPUT = ROOT / "src/generated/models.rs"
SCALARS = {"string": "String", "boolean": "bool", "number": "f64"}
INTEGERS = {"uint16": "u16", "uint32": "u32", "uint64": "u64", "int32": "i32", "int64": "i64"}
# Keep common public concepts short and stable, even when the same schema
# occurs first under a different resource. Other nested types use their path.
NAMES = {
    "IcebergConnectionSpec.storage": "LakehouseStorage",
    "IcebergConnectionSpec.storage.backend": "LakehouseBackend",
    "IcebergConnectionSpec.catalog": "LakehouseCatalog",
    "IcebergConnectionSpec.catalog.auth": "LakehouseAuth",
    "GCSSelector.kind": "ObjectSelectorKind",
    "S3Selector.kind": "ObjectSelectorKind",
    "GitHubConnectionSpec.files": "GitHubFile",
    "DatabricksSelector.kind": "SqlSelectorKind",
    "PostgresSelector.kind": "SqlSelectorKind",
    "RedshiftSelector.kind": "SqlSelectorKind",
    "SnowflakeSelector.kind": "SqlSelectorKind",
    "SyntheticSelector.dataset": "SyntheticDataset",
    "graphSnapshotSource.expected": "ExpectedGraphSource",
    "graphSnapshotSource.expected.output": "ExpectedGraphOutput",
    "modelSource.expected": "ExpectedModelSource",
    "modelSource.expected.output": "ExpectedModelOutput",
    "graphSnapshotSource": "GraphSnapshotSource",
    "TableSpec.ingestion.columns": "IngestionColumn",
    "TableSpec.ingestion.columns.source": "IngestionSource",
    "SnapshotPreparationSpec.tables.snapshotTemplate": "SnapshotTemplate",
    "placementTemplates": "PlacementTemplate",
    "affinity": "Affinity",
    "nodeAffinity": "NodeAffinity",
    "podAffinity": "PodAffinity",
    "nodeAffinity.preferredDuringSchedulingIgnoredDuringExecution": "PreferredSchedulingTerm",
    "podAffinity.preferredDuringSchedulingIgnoredDuringExecution": "WeightedPodAffinityTerm",
    "podAffinity.requiredDuringSchedulingIgnoredDuringExecution": "PodAffinityTerm",
    "nodeAffinity.requiredDuringSchedulingIgnoredDuringExecution": "NodeSelector",
    "preference": "NodeSelectorTerm",
    "preference.matchExpressions": "NodeSelectorRequirement",
    "podAffinityTerm": "PodAffinityTerm",
    "labelSelector": "LabelSelector",
    "tolerations": "Toleration",
    "modelSource": "ModelSource",
    "graphSnapshotSource.kind": "GraphSnapshotKind",
    "modelSource.kind": "ModelSourceKind",
    "evaluationMode": "EvaluationMode",
    "temporalStrategy": "TemporalStrategy",
    "model.family": "ModelFamily",
    "validationMetric": "ValidationMetric",
    "TrainingRunSpec.model": "TrainingModel",
    "split.type": "SplitType",
    "split": "TrainingSplit",
    "anchors": "TrainingAnchors",
    "forecast": "TrainingForecast",
    "population": "PredictionPopulation",
    "PredictionRunSpec.output": "PredictionOutput",
    "PredictionRunSpec.output.format": "PredictionFormat",
    "GraphSpec.relations": "GraphRelation",
    "GraphSpec.relations.source": "RelationEnd",
    "GraphSpec.relations.destination": "RelationEnd",
    "GraphSpec.relations.missingDestination": "MissingDestination",
    "GraphSpec.tables": "GraphTable",
    "TableSpec.columns": "TableColumn",
    "TableSpec.featureTimePolicy": "FeatureTimePolicy",
    "physicalType": "PhysicalType",
    "semanticType": "SemanticType",
    "TableSpec.ingestion": "TableIngestion",
    "SnapshotPreparationSpec.tables": "PreparationTable",
    "SnapshotPreparationSpec.execution": "PreparationExecution",
    "coverage": "SnapshotCoverage",
    "TrainingStudySpec.template": "StudyTemplate",
    "TrainingStudySpec.grid": "StudyGrid",
    "TrainingStudySpec.objective": "StudyObjective",
}
ORDER = {
    "SyntheticConnectionSpec": ["seed", "partitions", "rowsPerPartition"],
    "TrainingSplit": ["type", "train", "validation", "test"],
    "TrainingRunSpec": ["queryRef", "graphSnapshotSource", "model", "split", "seed", "resources"],
    "PredictionRunSpec": ["modelSource", "graphSnapshotSource", "output", "resources"],
    "TableColumn": ["name", "physicalType", "semanticType", "feature"],
    "TableSpec": ["source", "columns", "primaryKey", "featureTimePolicy"],
    "GraphSpec": ["tables", "relations"],
    "GraphRelation": ["name", "source", "destination", "missingDestination"],
    "RelationEnd": ["table", "column"],
}


def pascal(value):
    if value == "oauthM2M":
        return "OAuthM2M"
    return "".join(part[:1].upper() + part[1:] for part in re.split("[^a-zA-Z0-9]+", value) if part)


def snake(value):
    value = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", value)
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", value).lower()
    return "r#" + name if name in {"type", "match", "ref", "default", "in", "use", "enum", "loop"} else name


def quote(value):
    return json.dumps(value, ensure_ascii=False)


def doc(schema):
    text = " ".join(schema.get("description", "").split())
    if not text:
        return ""
    text = text.replace("<", "&lt;").replace(">", "&gt;").replace("[", "&#91;").replace("]", "&#93;")
    return "#[doc = " + quote(text) + "]\n"


def symbol(path, fields):
    if len(path) == 1:
        return path[0]
    if set(fields) == {"limits", "requests"}:
        return "ResourceRequirements"
    if set(fields) == {"name"}:
        return "NameRef"
    for index in range(len(path)):
        if name := NAMES.get(".".join(path[index:])):
            return name
    suffix = "".join(map(pascal, path[1:]))
    if path[0] == "ProkrustPolicySpec":
        return suffix.removeprefix("Authorization").removeprefix("Execution") or "Policy" + suffix
    return path[0].removesuffix("Spec") + suffix


class Rust:
    def __init__(self):
        self.types = {}
        self.shapes = {}

    def reference(self, node, path):
        # The CRD leaves selector.config open. Its actual type depends on
        # connectionRef.kind and is decoded by TableSource.
        if path == ("TableSpec", "source"):
            return "TableSource"
        kind = node["type"]
        if kind == "array":
            return f"Vec<{self.reference(node['items'], path)}>"
        if kind == "object" and isinstance(node.get("additionalProperties"), dict):
            assert not node.get("properties")
            return f"BTreeMap<String, {self.reference(node['additionalProperties'], path)}>"
        if kind == "integer":
            if "format" in node:
                return INTEGERS[node["format"]]
            assert 0 <= node["minimum"] <= node["maximum"] < 2**32
            return "u32"
        if "enum" not in node and kind in SCALARS:
            return SCALARS[kind]
        fields = node.get("properties", {})
        name = symbol(path, fields)
        if "enum" in node:
            assert kind == "string" and all(isinstance(item, str) for item in node["enum"])
            shape = tuple(node["enum"])
            assert len({pascal(v) for v in shape}) == len(shape)
            body = "#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]\n"
            body += f"pub enum {name} {{\n"
            for item in shape:
                body += f"#[serde(rename = {quote(item)})]\n{pascal(item)},\n"
            body += "}\n"
        else:
            assert kind == "object" and fields, path
            required = node.get("required", [])
            assert set(required) <= fields.keys()
            types = {key: self.reference(fields[key], (*path, key)) for key in sorted(fields)}
            shape = tuple((k, t, k in required) for k, t in types.items())
            # Share identical nested shapes, while keeping root specs distinct.
            if len(path) > 1 and shape in self.shapes:
                return self.shapes[shape]
            default = "" if required else ", Default"
            body = f"#[derive(Debug, Clone, PartialEq, Serialize, Deserialize{default})]\n"
            body += f"#[serde(deny_unknown_fields)]\npub struct {name} {{\n"
            for field, typ in types.items():
                attrs = [f"rename = {quote(field)}"] if snake(field) != field else []
                if field not in required:
                    attrs.append('skip_serializing_if = "Option::is_none"')
                    # A missing connector field and an explicit null are distinct in
                    # the signed JSON Schemas, especially in auth and selector rules.
                    if path[0].endswith(("ConnectionSpec", "Selector")) and not fields[field].get("nullable"):
                        attrs.extend(["default", 'deserialize_with = "non_null"'])
                    typ = f"Option<{typ}>"
                body += doc(fields[field])
                if attrs:
                    body += "#[serde(" + ", ".join(attrs) + ")]\n"
                body += f"pub {snake(field)}: {typ},\n"
            body += "}\n"
            if required:
                order = ORDER.get(name, required)
                assert sorted(order) == sorted(required), name
                args, values = [], []
                for field in order:
                    typ, ident = types[field], snake(field)
                    args.append(f"{ident}: " + ("impl Into<String>" if typ == "String" else typ))
                    values.append(f"{ident}: {ident}.into()" if typ == "String" else ident)
                values.extend(f"{snake(field)}: None" for field in types if field not in required)
                body += f"impl {name} {{\n"
                body += "/// Provide the required fields and leave optional fields unset.\n"
                if len(args) > 7:
                    body += "#[allow(clippy::too_many_arguments)]\n"
                body += f"pub fn new({', '.join(args)}) -> Self {{ Self {{ {', '.join(values)} }} }}\n}}\n"
        if name in self.types and self.types[name][0] != shape:
            raise ValueError(f"{name} collides at {path}")
        if len(path) > 1 and shape in self.shapes:
            return self.shapes[shape]
        if len(path) > 1:
            self.shapes[shape] = name
        # Shared types have multiple contexts. Keep the context-specific
        # descriptions on their containing fields.
        self.types[name] = shape, (doc(node) if len(path) == 1 else "") + body
        return name

    def render(self, source):
        models = source["models"]
        assert len(source["connections"]) == 12 and len(models) == 39
        for name in sorted(models):
            assert self.reference(models[name], (name,)) == name
        digest = sha256(INPUT.read_bytes()).hexdigest()
        lines = ["// @generated by scripts/generate_models.py. Do not edit.",
                 f"// prokrust-crds {source['crds']}, models.json SHA-256 {digest}"]
        for name, (_, body) in sorted(self.types.items()):
            lines.append(body)
            if name in models:
                extra = ", source.selector" if name == "TableSpec" else ""
                lines.append(f"model!({name}{extra});")
                if name.endswith("Spec"):
                    lines.append(f"readable!({name});")
        providers = ["providers! {"]
        for kind, info in sorted(source["connections"].items()):
            assert kind == info["kind"] and info["spec"] in models and info["selector"] in models
            providers.append(f'    {kind.removesuffix("Connection")} => ({info["spec"]}, {info["selector"]}, '
                         f'{quote(info["apiVersion"])}, {quote(kind)}, {quote(info["schemaVersion"])}),')
        lines.append("\n".join([*providers, "}"]))
        return "\n\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    output = Rust().render(json.loads(INPUT.read_text(encoding="utf-8")))
    formatted = subprocess.run(["rustfmt", "--edition", "2024", "--emit", "stdout"],
                               text=True, input=output, check=True, capture_output=True).stdout
    if args.check:
        if OUTPUT.read_text(encoding="utf-8") != formatted:
            raise SystemExit("Rust models are stale. Run python3 scripts/generate_models.py")
    else:
        OUTPUT.write_text(formatted, encoding="utf-8")


if __name__ == "__main__":
    main()
