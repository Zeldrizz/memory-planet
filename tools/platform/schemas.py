"""Extract the served CRD schemas from the exact rendered operator charts."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from urllib.request import urlopen

import yaml


class ManifestLoader(yaml.CSafeLoader):
    pass


# Kubernetes CRDs can contain an unquoted '=' enum value. YAML 1.1 assigns it a
# special tag, although it is an ordinary scalar in this OpenAPI definition.
ManifestLoader.add_constructor(
    "tag:yaml.org,2002:value", lambda loader, node: loader.construct_scalar(node)
)


def documents(text: str) -> list[dict]:
    result = [value for value in yaml.load_all(text, Loader=ManifestLoader) if value]
    if not all(isinstance(value, dict) and "kind" in value for value in result):
        raise ValueError("rendered manifest contains an invalid document")
    return result


def json_schema(
    source: dict, *, envelope: bool = True, component_refs: bool = False
) -> dict:
    """Adapt structural OpenAPI to JSON Schema; preserve intentional free maps.

    CEL expressions and admission webhooks still require a Kubernetes API server.
    Strict JSON validation cannot replace those semantic checks.
    """
    result = copy.deepcopy(source)

    def visit(value: dict):
        # Traverse schema positions, never examples/default values or property
        # names such as JSONSchemaProps' own "$ref" and "nullable" fields.
        for key in ("properties", "patternProperties", "definitions", "$defs"):
            if key in value:
                value[key] = {k: visit(v) for k, v in value[key].items()}
        for key in (
            "items",
            "additionalItems",
            "additionalProperties",
            "not",
            "contains",
            "if",
            "then",
            "else",
            "propertyNames",
        ):
            if isinstance(value.get(key), dict):
                value[key] = visit(value[key])
        for key in ("anyOf", "oneOf", "allOf"):
            if key in value:
                value[key] = [visit(v) for v in value[key]]
        if component_refs and "$ref" in value:
            if not value["$ref"].startswith("#/components/schemas/"):
                raise ValueError("unexpected external OpenAPI reference")
            value["$ref"] = value["$ref"].replace(
                "#/components/schemas/", "#/definitions/", 1
            )
        if (
            value.get("type") == "object"
            and "properties" in value
            and "additionalProperties" not in value
            and not value.get("x-kubernetes-preserve-unknown-fields")
        ):
            value["additionalProperties"] = False
        if value.get("x-kubernetes-int-or-string") and not any(
            key in value for key in ("type", "anyOf", "oneOf")
        ):
            value["anyOf"] = [{"type": "integer"}, {"type": "string"}]
        if value.get("nullable") is True:
            value.pop("nullable")
            return {"anyOf": [value, {"type": "null"}]}
        return value

    result = visit(result)
    if envelope:
        properties = result.setdefault("properties", {})
        properties.setdefault("apiVersion", {"type": "string"})
        properties.setdefault("kind", {"type": "string"})
        properties.setdefault("metadata", {"type": "object"})
    return result


def kubernetes_crd(version: str, cache: Path, directory: Path) -> None:
    """The standard standalone catalogue omits the recursive CRD definition.

    Retain its recursive references using Kubernetes' own versioned OpenAPI,
    rather than skipping CRDs or hand-writing a weaker substitute schema.
    """
    path = cache / f"kubernetes-{version}-apiextensions.json"
    if not path.exists():
        url = (
            f"https://raw.githubusercontent.com/kubernetes/kubernetes/v{version}"
            "/api/openapi-spec/v3/apis__apiextensions.k8s.io__v1_openapi.json"
        )
        with urlopen(url, timeout=30) as response:
            raw = response.read((4 << 20) + 1)
        if len(raw) > 4 << 20:
            raise ValueError("unexpectedly large Kubernetes CRD OpenAPI document")
        # Parse before caching, so a failed download cannot poison later runs.
        json.loads(raw)["components"]["schemas"]
        path.write_bytes(raw)
    document = json.loads(path.read_text())
    definitions = document["components"]["schemas"]
    root = "io.k8s.apiextensions-apiserver.pkg.apis.apiextensions.v1.CustomResourceDefinition"
    if root not in definitions:
        raise ValueError("official Kubernetes OpenAPI lacks the CRD definition")

    schema = {
        "$ref": f"#/definitions/{root}",
        "definitions": {
            name: json_schema(value, envelope=False, component_refs=True)
            for name, value in definitions.items()
        },
    }
    target = directory / "apiextensions.k8s.io" / "customresourcedefinition_v1.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(schema))


def extract(manifests: list[dict], directory: Path) -> int:
    count = 0
    for manifest in manifests:
        if manifest["kind"] != "CustomResourceDefinition":
            continue
        spec = manifest["spec"]
        for version in spec["versions"]:
            if not version.get("served"):
                continue
            raw = version.get("schema", {}).get("openAPIV3Schema")
            if not raw:
                raise ValueError(
                    f"CRD lacks a served schema: {manifest['metadata']['name']}"
                )
            schema = json_schema(raw)
            path = (
                directory
                / spec["group"]
                / (f"{spec['names']['kind'].lower()}_{version['name']}.json")
            )
            path.parent.mkdir(parents=True, exist_ok=True)
            if path.exists() and json.loads(path.read_text()) != schema:
                raise ValueError(f"conflicting served CRD schemas: {path.name}")
            path.write_text(json.dumps(schema))
            count += 1
    return count
