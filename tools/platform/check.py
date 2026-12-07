#!/usr/bin/env python3
"""Render and validate the platform without a cluster or cloud credentials."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import shutil
import subprocess
import tempfile
from pathlib import Path

import yaml

from config import Inputs, variables
from schemas import documents, extract, kubernetes_crd
from terraform import backends
from terraform import check as check_terraform

ROOT = Path(__file__).resolve().parents[2]
KUBERNETES_VERSION = "1.36.2"


def command(*arguments: str, environment: dict | None = None) -> str:
    print("$ " + shlex.join(arguments), flush=True)
    result = subprocess.run(
        arguments,
        cwd=ROOT,
        env=environment,
        capture_output=True,
        text=True,
        timeout=600,
    )
    if result.returncode:
        raise RuntimeError(
            f"command failed ({result.returncode}): {arguments[0]}\n"
            + (result.stdout + result.stderr)[-16000:]
        )
    return result.stdout


def chart_archive(release, cache: Path) -> Path:
    path = cache / f"{release.chart}-{release.version}.tgz"
    if not path.exists():
        with tempfile.TemporaryDirectory(prefix="download-", dir=cache) as temporary:
            command(
                "helm",
                "pull",
                release.chart,
                "--repo",
                release.repository,
                "--version",
                release.version,
                "--destination",
                temporary,
            )
            os.replace(Path(temporary) / path.name, path)
    metadata = yaml.safe_load(command("helm", "show", "chart", str(path)))
    if metadata["name"] != release.chart or str(metadata["version"]) != release.version:
        raise ValueError(f"unexpected cached chart: {path.name}")
    return path


def render(
    name: str,
    chart: Path,
    namespace: str,
    values: list[Path],
    destination: Path,
    *,
    upgrade: bool = False,
    overrides: tuple[str, ...] = (),
) -> list[dict]:
    arguments = [
        "helm",
        "template",
        name,
        str(chart),
        "--namespace",
        namespace,
        "--kube-version",
        KUBERNETES_VERSION,
        "--include-crds",
    ]
    for path in values:
        arguments.extend(["-f", str(path)])
    for value in overrides:
        arguments.extend(["--set-string", value])
    if upgrade:
        arguments.append("--is-upgrade")
    raw = command(*arguments)
    parsed = documents(raw)
    if not parsed:
        raise ValueError(f"release rendered no Kubernetes resources: {name}")
    destination.write_text(raw)
    return parsed


def official_charts(environment: str, work: Path, cache: Path):
    rendered = []
    inputs = Inputs(ROOT / "infra/platform", environment)
    for release in inputs.releases():
        archive = chart_archive(release, cache)
        value_files = []
        for index, value in enumerate(release.values):
            if not isinstance(value, str):
                raise ValueError(f"non-YAML values input: {release.key}")
            filename = work / f"{release.name}-{environment}-values-{index}.yaml"
            filename.write_text(value)
            value_files.append(filename)
        path = work / f"{release.name}-{environment}.yaml"
        parsed = render(release.name, archive, release.namespace, value_files, path)
        if release.chart == "kube-prometheus-stack":
            crds = {
                d["spec"]["names"]["kind"]
                for d in parsed
                if d["kind"] == "CustomResourceDefinition"
            }
            kinds = {d["kind"] for d in parsed}
            if (
                not {"Prometheus", "ServiceMonitor", "PodMonitor", "PrometheusRule"}
                <= crds
                or not {"Deployment", "Prometheus"} <= kinds
            ):
                raise ValueError(
                    "monitoring must install its operator, CRDs and a Prometheus instance"
                )
        rendered.append((path, parsed))
    return rendered


def local_charts(environment: str, work: Path):
    rendered = []
    charts = ROOT / "deploy/charts"
    plans = [
        ("memoryplanet", ROOT / "deploy/memoryplanet", "memoryplanet-app"),
        ("memoryplanet-foundation", charts / "foundation", "kube-system"),
        (
            "memoryplanet-security-profiles",
            charts / "security-profiles",
            "istio-system",
        ),
        ("memoryplanet-data", charts / "data", "memoryplanet-data"),
    ]
    for name, chart, namespace in plans:
        values = chart / f"values-{environment}.yaml"
        command("helm", "lint", "--strict", str(chart), "-f", str(values))
        path = work / f"{name}-{environment}.yaml"
        parsed = render(name, chart, namespace, [values], path)
        rendered.append((path, parsed))
        if name == "memoryplanet":
            dependencies = yaml.safe_load((chart / "Chart.yaml").read_text())[
                "dependencies"
            ]
            aliases = {entry["alias"] for entry in dependencies}
            deployments = {
                d["metadata"]["name"] for d in parsed if d["kind"] == "Deployment"
            }
            if aliases != deployments:
                raise ValueError("application roles and rendered Deployments differ")
            for kind in ("HorizontalPodAutoscaler", "PodDisruptionBudget"):
                if environment == "prod" and not any(d["kind"] == kind for d in parsed):
                    raise ValueError(f"production application is missing {kind}")

    chart = charts / "cache"
    values = chart / f"values-{environment}.yaml"
    command("helm", "lint", "--strict", str(chart), "-f", str(values))
    stages = yaml.safe_load((chart / "values.yaml").read_text()) | yaml.safe_load(
        values.read_text()
    )
    cases = [("redis-config", ("role=common",), False)]
    for index, zone in enumerate(stages["zones"], start=1):
        for upgrade in (False, True):
            cases.append(
                (f"redis-zone-{index}", ("role=zone", f"zone={zone}"), upgrade)
            )
    if stages["mode"] == "cluster":
        cases.extend(
            ("redis-bootstrap", ("role=bootstrap",), upgrade)
            for upgrade in (False, True)
        )
    for name, overrides, upgrade in cases:
        path = work / f"{name}-{environment}-{'upgrade' if upgrade else 'install'}.yaml"
        parsed = render(
            name,
            chart,
            "memoryplanet-data",
            [values],
            path,
            upgrade=upgrade,
            overrides=overrides,
        )
        rendered.append((path, parsed))
    return rendered


def run(state: Path, chart_cache: Path, skip_terraform: bool) -> Path:
    state.mkdir(parents=True, exist_ok=True)
    chart_cache.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="run-", dir=state)).resolve()
    schemas = work / "crd-schemas"
    schemas.mkdir()
    kubernetes_cache = state / "kubernetes-schemas"
    kubernetes_cache.mkdir(exist_ok=True)
    kubernetes_crd(KUBERNETES_VERSION, kubernetes_cache, schemas)
    report = {
        "kubernetes_schema": KUBERNETES_VERSION,
        "manifests": [],
        "terraform": "skipped",
        "backends": backends(ROOT),
    }
    command(
        "helm",
        "dependency",
        "build",
        str(ROOT / "deploy/memoryplanet"),
        "--skip-refresh",
    )
    rendered = []
    for environment in ("dev", "prod"):
        cloud = variables(ROOT / "infra/terraform", environment)
        if not KUBERNETES_VERSION.startswith(str(cloud["kubernetes_minor"]) + "."):
            raise ValueError("Kubernetes schemas must match the MKS minor version")
        rendered.extend(official_charts(environment, work, chart_cache))
        rendered.extend(local_charts(environment, work))
    for _, parsed in rendered:
        extract(parsed, schemas)
    for path, parsed in rendered:
        output = command(
            "kubeconform",
            "-strict",
            "-summary",
            "-kubernetes-version",
            KUBERNETES_VERSION,
            "-cache",
            str(kubernetes_cache),
            "-schema-location",
            "default",
            "-schema-location",
            str(
                schemas
                / "{{.Group}}"
                / "{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
            ),
            str(path),
        )
        print(output.strip(), flush=True)
        if "Skipped: 0" not in output:
            raise ValueError(f"validator skipped resources in {path.name}")
        report["manifests"].append(
            {"file": path.name, "resources": len(parsed), "result": "passed"}
        )
    if not skip_terraform:
        report["terraform"] = check_terraform(ROOT, work, command)
    report_path = work / "result.json"
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    (state / "last-run.json").write_text(
        json.dumps({"report": str(report_path)}) + "\n"
    )
    print(
        f"Validated {len(rendered)} rendered releases. No Kubernetes resource schema was skipped.",
        flush=True,
    )
    print(f"Report: {report_path}", flush=True)
    return report_path


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state-dir", type=Path, default=ROOT / ".local/platform-check"
    )
    parser.add_argument(
        "--charts-cache",
        type=Path,
        help="Reusable directory of pinned official chart archives",
    )
    parser.add_argument(
        "--skip-terraform",
        action="store_true",
        help="Check manifests only; the report records this omission",
    )
    args = parser.parse_args()
    for binary in ("helm", "kubeconform", "terraform"):
        if shutil.which(binary) is None and (
            binary != "terraform" or not args.skip_terraform
        ):
            parser.error(f"{binary} is required")
    try:
        run(
            args.state_dir.resolve(),
            (args.charts_cache or args.state_dir / "charts").resolve(),
            args.skip_terraform,
        )
        return 0
    except (
        OSError,
        ValueError,
        KeyError,
        RuntimeError,
        subprocess.TimeoutExpired,
    ) as error:
        print(f"Platform check failed: {error}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
