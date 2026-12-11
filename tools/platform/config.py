"""Read the Helm inputs declared by Terraform without accessing a cluster."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import hcl2
import yaml

OPTIONS = hcl2.SerializationOptions(
    strip_string_quotes=True, with_comments=False, explicit_blocks=False
)


def hcl(text: str) -> dict:
    return hcl2.loads(text, serialization_options=OPTIONS)


def declarations(directory: Path, kind: str) -> dict:
    result = {}
    for path in sorted(directory.glob("*.tf")):
        for block in hcl(path.read_text()).get(kind, []):
            for name, value in block.items():
                if name in result:
                    raise ValueError(f"duplicate {kind} {name} in {directory}")
                result[name] = value
    return result


def variables(directory: Path, environment: str) -> dict:
    definitions = declarations(directory, "variable")
    supplied = hcl((directory / "envs" / f"{environment}.tfvars").read_text())
    unknown = supplied.keys() - definitions.keys()
    if unknown:
        raise ValueError(
            f"undeclared variables in {environment}.tfvars: {sorted(unknown)}"
        )
    values = {k: v["default"] for k, v in definitions.items() if "default" in v}
    return values | supplied


@dataclass(frozen=True)
class Release:
    key: str
    name: str
    repository: str
    chart: str
    version: str
    namespace: str
    values: tuple[str, ...]
    cluster: str = "primary"


class Inputs:
    """Resolve only the literal inputs used by the official Helm releases.

    This is deliberately not a Terraform evaluator. An unsupported expression
    stops the check instead of silently substituting an approximation.
    """

    def __init__(self, module: Path, environment: str):
        self.module = module.resolve()
        self.values = variables(module, environment)
        self.resources = {}
        for path in sorted(module.glob("*.tf")):
            for block in hcl(path.read_text()).get("resource", []):
                for kind, entries in block.items():
                    for name, attributes in entries.items():
                        key = f"{kind}.{name}"
                        if key in self.resources:
                            raise ValueError(f"duplicate resource {key}")
                        self.resources[key] = attributes

    def reference(self, name: str, depth: int) -> Any:
        if name == "path.module":
            return str(self.module)
        if name.startswith("var."):
            return self.values[name[4:]]
        match = re.fullmatch(r"(helm_release\.[a-z0-9_]+)\.([a-z0-9_]+)", name)
        if match:
            return self.resolve(self.resources[match[1]][match[2]], depth + 1)
        raise ValueError(f"unsupported offline Helm reference: {name}")

    def resolve(self, value: Any, depth: int = 0) -> Any:
        if depth > 24:
            raise ValueError("cyclic or excessively nested Helm input")
        if isinstance(value, dict):
            return {k: self.resolve(v, depth + 1) for k, v in value.items()}
        if isinstance(value, list):
            return [self.resolve(v, depth + 1) for v in value]
        if not isinstance(value, str):
            return value
        if value.startswith("${") and value.endswith("}"):
            expression = value[2:-1]
            if expression.startswith("file(") and expression.endswith(")"):
                filename = self.resolve(json.loads(expression[5:-1]), depth + 1)
                path = Path(filename).resolve()
                if not path.is_relative_to(self.module):
                    raise ValueError("official Helm values must belong to their module")
                return path.read_text()
            if expression.startswith("yamlencode(") and expression.endswith(")"):
                parsed = hcl("value = " + expression[11:-1])["value"]
                return yaml.safe_dump(self.resolve(parsed, depth + 1), sort_keys=False)
            # Embedded interpolation is handled below; only a whole reference
            # can retain a number, boolean, list or object as its original type.
            if re.fullmatch(r"[a-z0-9_.]+", expression):
                return self.reference(expression, depth + 1)
        return re.sub(
            r"\$\{([^{}]+)\}",
            lambda match: str(self.reference(match[1], depth + 1)),
            value,
        )

    def releases(self) -> list[Release]:
        result = []
        for key, raw in self.resources.items():
            if not key.startswith("helm_release.") or "repository" not in raw:
                continue
            count = raw.get("count")
            if count is not None:
                toggle = re.fullmatch(
                    r"\$\{var\.([a-z0-9_]+)\s*\?\s*1\s*:\s*0\}", count
                )
                if toggle is None or type(self.values.get(toggle[1])) is not bool:
                    raise ValueError(
                        f"unsupported count for official Helm release: {key}"
                    )
                if not self.values[toggle[1]]:
                    continue
            attributes = {
                k: self.resolve(raw[k])
                for k in ("name", "repository", "chart", "version", "namespace")
            }
            if not all(isinstance(v, str) and v for v in attributes.values()):
                raise ValueError(
                    f"official Helm release has a nonliteral identity: {key}"
                )
            if not re.fullmatch(
                r"\d+\.\d+\.\d+(?:-[a-zA-Z0-9.-]+)?", attributes["version"]
            ):
                raise ValueError(f"official Helm version must be fixed: {key}")
            if not attributes["repository"].startswith("https://"):
                raise ValueError(f"official chart repository must use HTTPS: {key}")
            provider = raw.get("provider", "helm").removeprefix("${").removesuffix("}")
            if provider not in {"helm", "helm.regional"}:
                raise ValueError(f"unknown Helm cluster binding: {provider}")
            result.append(
                Release(
                    key=key,
                    cluster="regional" if provider == "helm.regional" else "primary",
                    **attributes,
                    values=tuple(self.resolve(raw.get("values", []))),
                )
            )
        if not result:
            raise ValueError("no official Helm releases found")
        return result
