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

from capacity import check as check_capacity
from config import Inputs, variables
from connections import check as check_connections
from schemas import documents, extract, kubernetes_crd
from sizing import check as check_sizing
from storage_capacity import check as check_storage_capacity
from storage_capacity import check_transport as check_storage_transport
from storage_capacity import prod_network
from monitoring import check as check_monitoring
from network_capacity import check as check_network_capacity
from journal import validate as validate_journal
from gitops import render_application
from operations import check_routes, check_scrape, select
from prometheus_rules import check_rules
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
    parameters = []
    for path in values:
        parameters.extend(["-f", str(path)])
    for value in overrides:
        parameters.extend(["--set-string", value])
    strict = ["--strict"] if chart.is_dir() else []
    command(
        "helm", "lint", *strict, str(chart), "--namespace", namespace,
        "--kube-version", KUBERNETES_VERSION, *parameters,
    )
    arguments.extend(parameters)
    if upgrade:
        arguments.append("--is-upgrade")
    raw = command(*arguments)
    parsed = documents(raw)
    if not parsed:
        raise ValueError(f"release rendered no Kubernetes resources: {name}")
    destination.write_text(raw)
    cluster_scoped = {
        "Namespace",
        "ClusterRole",
        "ClusterRoleBinding",
        "CustomResourceDefinition",
        "StorageClass",
        "MutatingWebhookConfiguration",
        "ValidatingWebhookConfiguration",
        "PriorityClass",
        "CSIDriver",
        "GatewayClass",
    }
    for item in parsed:
        if item["kind"] not in cluster_scoped:
            item["metadata"].setdefault("namespace", namespace)
    return parsed


def official_charts(environment: str, work: Path, cache: Path):
    rendered = []
    inputs = Inputs(ROOT / "infra/platform", environment)
    for release in inputs.releases():
        archive = chart_archive(release, cache)
        prefix = "regional-" if release.cluster == "regional" else ""
        value_files = []
        for index, value in enumerate(release.values):
            if not isinstance(value, str):
                raise ValueError(f"non-YAML values input: {release.key}")
            filename = work / f"{prefix}{release.name}-{environment}-values-{index}.yaml"
            filename.write_text(value)
            value_files.append(filename)
        path = work / f"{prefix}{release.name}-{environment}.yaml"
        parsed = render(release.name, archive, release.namespace, value_files, path)
        if release.chart == "kube-prometheus-stack":
            crds = {
                d["spec"]["names"]["kind"]
                for d in parsed
                if d["kind"] == "CustomResourceDefinition"
            }
            operator_exists = any(
                d["kind"] == "Deployment"
                and d["metadata"].get("labels", {}).get("app.kubernetes.io/name")
                == "kube-prometheus-stack-prometheus-operator"
                for d in parsed
            )
            if (
                not {"Prometheus", "ServiceMonitor", "PodMonitor", "PrometheusRule"}
                <= crds
                or not operator_exists
                or not any(d["kind"] == "Prometheus" for d in parsed)
            ):
                raise ValueError(
                    "monitoring must install its operator, CRDs and a Prometheus instance"
                )
        rendered.append((path, parsed))
    return rendered


def validate_rollout(parsed: list[dict], profiles: dict, environment: str) -> None:
    def specs(kind: str) -> dict:
        return {
            item["metadata"]["name"]: item["spec"]
            for item in parsed
            if item["kind"] == kind
            and item["metadata"]["namespace"] == "memoryplanet-app"
        }

    policies = specs("PeerAuthentication")
    default = policies["application-mesh"]
    diagnostics = policies["application-diagnostics"]
    selector = {"app.kubernetes.io/instance": "memoryplanet"}
    if (
        default != {"mtls": {"mode": "STRICT"}}
        or diagnostics["selector"]["matchLabels"] != selector
        or diagnostics["mtls"]["mode"] != "STRICT"
        or diagnostics["portLevelMtls"] != {9090: {"mode": "DISABLE"}}
    ):
        raise ValueError("only workload diagnostics may bypass mesh authentication")

    deployments = specs("Deployment")
    hpas = specs("HorizontalPodAutoscaler")
    budgets = specs("PodDisruptionBudget")
    expected = set(deployments) if environment == "prod" else set()
    if hpas.keys() != expected or budgets.keys() != expected:
        raise ValueError(f"unexpected HPA or PDB coverage in {environment}")
    for role, spec in deployments.items():
        template = spec["template"]
        annotations = template["metadata"]["annotations"]
        proxy = json.loads(annotations["proxy.istio.io/config"])
        pod = template["spec"]
        container = pod["containers"][0]
        if container["resources"] != profiles[role]["resources"]:
            raise ValueError(f"rendered requests or limits differ from {environment} values: {role}")
        if (
            not selector.items() <= template["metadata"]["labels"].items()
            or annotations["sidecar.istio.io/nativeSidecar"] != "true"
            or not proxy["holdApplicationUntilProxyStarts"]
            or proxy["terminationDrainDuration"] != "35s"
            or pod["terminationGracePeriodSeconds"] < 65
            or spec["strategy"]["rollingUpdate"] != {"maxUnavailable": 0, "maxSurge": 1}
        ):
            raise ValueError(f"unsafe rollout or sidecar ordering for {role}")
        if profiles[role]["service"]["enabled"]:
            if container["lifecycle"]["preStop"]["sleep"]["seconds"] != 5:
                raise ValueError(f"missing endpoint drain window for {role}")
        for probe, endpoint in (
            ("startup", "live"),
            ("readiness", "ready"),
            ("liveness", "live"),
        ):
            if container[probe + "Probe"]["httpGet"] != {
                "path": "/health/" + endpoint,
                "port": "diagnostics",
            }:
                raise ValueError(f"incorrect {probe} probe for {role}")
        if environment == "dev":
            if spec["replicas"] != 1:
                raise ValueError(f"unexpected dev replicas for {role}")
            continue

        hpa = hpas[role]
        scaling = profiles[role]["autoscaling"]
        (metric,) = hpa["metrics"]
        if (
            "replicas" in spec
            or hpa["scaleTargetRef"]["name"] != role
            or hpa["minReplicas"] != scaling["minReplicas"]
            or hpa["maxReplicas"] != scaling["maxReplicas"]
            or metric["type"] != "ContainerResource"
            or metric["containerResource"]
            != {
                "name": "cpu",
                "container": "application",
                "target": {
                    "type": "Utilization",
                    "averageUtilization": scaling["cpuTarget"],
                },
            }
            or budgets[role]["maxUnavailable"] != 1
            or budgets[role]["selector"] != spec["selector"]
            or not any(
                constraint["topologyKey"] == "topology.kubernetes.io/zone"
                and constraint["whenUnsatisfiable"] == "DoNotSchedule"
                and constraint["maxSkew"] == 1
                and constraint["labelSelector"] == spec["selector"]
                for constraint in pod["topologySpreadConstraints"]
            )
        ):
            raise ValueError(f"incorrect scaling or disruption protection for {role}")


def validate_application(
    parsed: list[dict], chart: Path, values: Path, environment: str
) -> None:
    dependencies = yaml.safe_load((chart / "Chart.yaml").read_text())["dependencies"]
    aliases = {
        entry["alias"] for entry in dependencies if entry["name"] == "memoryplanet-service"
    }
    deployments = {d["metadata"]["name"] for d in parsed if d["kind"] == "Deployment"}
    if aliases != deployments:
        raise ValueError("application roles and rendered Deployments differ")
    profiles = yaml.safe_load(values.read_text())
    validate_rollout(parsed, profiles, environment)
    monitors = {
        item["metadata"]["name"]: item
        for item in parsed
        if item["kind"] == "ServiceMonitor"
    }
    if monitors.keys() != deployments:
        raise ValueError(
            "each application role needs exactly one private ServiceMonitor"
        )
    checkpoint = [
        item
        for item in parsed
        if item["kind"] == "CronJob"
        and item["metadata"]["name"] == "privacy-journal-checkpoint"
    ]
    for item in checkpoint:
        pod = item["spec"]["jobTemplate"]["spec"]["template"]["spec"]
        (keys,) = [v for v in pod["volumes"] if v["name"] == "keys"]
        if keys["secret"]["secretName"] != "privacy-journal-control":
            raise ValueError(
                "checkpoint publication must not reuse live append credentials"
            )
    for name in deployments:
        monitor = monitors[name]["spec"]
        expected = {
            "app.kubernetes.io/name": name,
            "app.kubernetes.io/instance": "memoryplanet",
        }
        if monitor["selector"]["matchLabels"] != expected:
            raise ValueError(f"scrape selector does not match the role: {name}")
        if (
            monitor["endpoints"]
            != [
                {
                    "port": "http-metrics",
                    "path": "/metrics",
                    "interval": "15s",
                    "scrapeTimeout": "5s",
                    "relabelings": [
                        {
                            "sourceLabels": [
                                "__meta_kubernetes_pod_label_app_kubernetes_io_name"
                            ],
                            "targetLabel": "service",
                        }
                    ],
                }
            ]
            or monitor.get("sampleLimit") != 25000
        ):
            raise ValueError(
                f"unexpected public, duplicate or unbounded scrape: {name}"
            )
    for item in parsed:
        if item["kind"] != "Deployment":
            continue
        name = item["metadata"]["name"]
        pod = item["spec"]["template"]["spec"]
        keys = [volume for volume in pod["volumes"] if volume["name"] == "keys"]
        expected = profiles[name].get("keyFiles", [])
        if not expected:
            if keys or any(
                mount["name"] == "keys"
                for mount in pod["containers"][0]["volumeMounts"]
            ):
                raise ValueError(f"keyless role unexpectedly mounts a Secret: {name}")
            continue
        if len(keys) != 1 or keys[0]["secret"]["items"] != [
            {"key": key, "path": key} for key in expected
        ]:
            raise ValueError(
                f"workload key projection differs from its declared files: {name}"
            )
        if name != "identity" and "signing-key.pem" in expected:
            raise ValueError(
                "the delegation signing key must be confined to the Identity API"
            )
    sql_roles = {
        "identity": "identity",
        "identity-worker": "identity",
        "memories": "memories",
        "memories-worker": "memories",
        "media": "media",
        "media-control": "media",
        "media-transfer": "media",
        "media-codec": "media",
        "discovery": "discovery",
        "discovery-projector": "discovery",
        "archives": "archives",
        "archives-worker": "archives",
    }
    for item in parsed:
        if item["kind"] != "Deployment":
            continue
        role = item["metadata"]["name"]
        pod = item["spec"]["template"]["spec"]
        mounted = {v["name"]: v for v in pod["volumes"]}
        if any(
            "migration" in v.get("secret", {}).get("secretName", "")
            for v in mounted.values()
        ):
            raise ValueError(f"runtime mounts a migration capability: {role}")
        if role not in sql_roles:
            if "shards" in mounted:
                raise ValueError(f"non-SQL role mounts database credentials: {role}")
            continue
        expected_secret = sql_roles[role] + "-shards"
        if (
            mounted.get("shards", {}).get("secret", {}).get("secretName")
            != expected_secret
        ):
            raise ValueError(
                f"runtime shard credentials are missing or belong to another service: {role}"
            )
        environment_values = {
            e["name"]: e.get("value") for e in pod["containers"][0]["env"]
        }
        if (
            environment_values.get("MP_SHARD_CATALOG_FILE")
            != "/run/shards/catalog.json"
        ):
            raise ValueError(f"runtime does not point at the mounted catalogue: {role}")
    policies = {
        item["metadata"]["name"]: item["spec"]
        for item in parsed
        if item["kind"] == "NetworkPolicy"
    }
    external = policies["application-egress"]["egress"][-1]
    if sorted(port["port"] for port in external["ports"]) != [25, 443, 587]:
        raise ValueError(
            "external egress must match HTTPS and the actual STARTTLS client"
        )
    peer_rule = policies["privacy-journal-replication"]
    if peer_rule["podSelector"] != {
        "matchLabels": {"app.kubernetes.io/name": "privacy-journal"}
    } or peer_rule["egress"] != [
        {
            "to": [
                {
                    "namespaceSelector": {
                        "matchLabels": {
                            "kubernetes.io/metadata.name": "memoryplanet-journal"
                        }
                    },
                    "podSelector": {
                        "matchLabels": {
                            "app.kubernetes.io/name": "privacy-journal-replica"
                        }
                    },
                }
            ],
            "ports": [{"protocol": "TCP", "port": 8443}],
        }
    ]:
        raise ValueError(
            "journal peer egress must be scoped to its private namespace and coordinator"
        )
    gateways = [item for item in parsed if item["kind"] == "Gateway"]
    routes = [
        item for item in parsed
        if item["kind"] == "VirtualService" and item["spec"]["gateways"] != ["mesh"]
    ]
    if len(gateways) != 1 or len(routes) != 1:
        raise ValueError("application must expose one explicit public HTTPS route")
    hostname = profiles["gateway"]["hostname"]
    if profiles["web-bff"]["env"]["MP_PUBLIC_ORIGIN"] != "https://" + hostname:
        raise ValueError("public gateway and BFF origin differ")
    if routes[0]["spec"]["http"][0]["retries"]["attempts"] != 0:
        raise ValueError("public route must not blindly retry application writes")
    tls_servers = [
        server
        for server in gateways[0]["spec"]["servers"]
        if server["port"]["number"] == 443
    ]
    if (
        len(tls_servers) != 1
        or tls_servers[0]["tls"]
        != {
            "mode": "SIMPLE",
            "credentialName": profiles["gateway"]["credentialSecret"],
            "minProtocolVersion": "TLSV1_3",
        }
        or tls_servers[0]["hosts"] != [hostname]
    ):
        raise ValueError(
            "public HTTPS does not match the declared certificate and hostname"
        )
    for kind in ("HorizontalPodAutoscaler", "PodDisruptionBudget"):
        if environment == "prod" and not any(d["kind"] == kind for d in parsed):
            raise ValueError(f"production application is missing {kind}")


def bootstrap_charts(environment: str, work: Path):
    rendered = []
    charts = ROOT / "deploy/charts"
    bootstrap = charts / "bootstrap"
    bootstrap_values = bootstrap / f"values-{environment}.yaml"
    profiles = yaml.safe_load(
        (ROOT / "deploy/memoryplanet" / f"values-{environment}.yaml").read_text()
    )
    bootstrap_profiles = yaml.safe_load(
        (bootstrap / "values.yaml").read_text()
    ) | yaml.safe_load(bootstrap_values.read_text())
    data_profiles = yaml.safe_load(
        (charts / "data" / f"values-{environment}.yaml").read_text()
    )
    if (
        bootstrap_profiles["publicOrigin"]
        != profiles["web-bff"]["env"]["MP_PUBLIC_ORIGIN"]
    ):
        raise ValueError("CORS preparation and public BFF origin differ")
    if bootstrap_profiles["recoveryEpoch"] != data_profiles["nats"]["recoveryEpoch"]:
        raise ValueError("database bootstrap and broker recovery epochs differ")
    for owner, settings in bootstrap_profiles["owners"].items():
        image = profiles[owner]["image"]
        if settings["image"].rsplit(":", 1)[0] != image["repository"]:
            raise ValueError("migration and runtime repositories differ: " + owner)
    upgrade_values = work / f"bootstrap-upgrade-{environment}-values.yaml"
    upgrade_values.write_text("initializePlacement: false\n")
    for phase, upgrade in (
        ("databases", False),
        ("databases", True),
        ("witness", False),
        ("geodata", False),
        ("cors", False),
    ):
        stage = "database" if phase == "databases" else phase
        name = f"memoryplanet-{stage}-bootstrap"
        path = work / f"{name}-{environment}-{'upgrade' if upgrade else 'install'}.yaml"
        parsed = render(
            name,
            bootstrap,
            "memoryplanet-app",
            [bootstrap_values, *([upgrade_values] if upgrade else [])],
            path,
            upgrade=upgrade,
            overrides=(f"phase={phase}",),
        )
        jobs = [d for d in parsed if d["kind"] == "Job"]
        if len(jobs) != (5 if phase == "databases" else 1):
            raise ValueError("bootstrap did not render every required owner")
        for job in jobs:
            pod = job["spec"]["template"]["spec"]
            if (
                pod["automountServiceAccountToken"]
                or pod.get("restartPolicy") != "OnFailure"
            ):
                raise ValueError(
                    "bootstrap must retry without Kubernetes API credentials"
                )
            if phase == "cors":
                (container,) = pod["containers"]
                if (
                    container["args"] != ["configure-cors"]
                    or pod.get("volumes")
                    or pod.get("initContainers")
                ):
                    raise ValueError(
                        "CORS preparation unexpectedly mounts runtime capabilities"
                    )
                if container.get("envFrom") != [
                    {
                        "secretRef": {
                            "name": bootstrap_profiles["cors"][
                                "existingCredentialSecret"
                            ]
                        }
                    }
                ]:
                    raise ValueError(
                        "CORS preparation does not use its dedicated bucket-policy credentials"
                    )
            if phase == "witness":
                (volume,) = pod["volumes"]
                if (
                    volume.get("secret", {}).get("secretName")
                    != "privacy-journal-control"
                ):
                    raise ValueError(
                        "witness initialization requires separate authority-control credentials"
                    )
            if phase == "geodata":
                (fetch,) = pod["initContainers"]
                (importer,) = pod["containers"]
                expected_sha = bootstrap_profiles["geodata"]["sha256"]
                if (
                    fetch["args"]
                    != [
                        "fetch-catalog",
                        bootstrap_profiles["geodata"]["url"],
                        expected_sha,
                        "/tmp/cities500.zip",
                    ]
                    or importer["args"]
                    != ["import-catalog-shards", "/tmp/cities500.zip", expected_sha]
                    or {m["name"] for m in fetch["volumeMounts"]} != {"work"}
                ):
                    raise ValueError(
                        "catalogue fetch/import ordering or privilege separation differs"
                    )
                for role in ("discovery", "discovery-projector"):
                    if profiles[role]["env"].get("MP_GEONAMES_SHA256") != expected_sha:
                        raise ValueError(
                            "Discovery expects a different catalogue version"
                        )
            if phase == "databases":
                owner = job["metadata"]["labels"]["memoryplanet.io/owner"]
                containers = [*pod.get("initContainers", []), *pod["containers"]]
                commands = [c["args"][0] for c in containers]
                if upgrade:
                    expected_commands = (
                        ["migrate-shards", "initialize-replication"]
                        if owner == "media"
                        else ["migrate-shards"]
                    )
                elif owner == "identity":
                    expected_commands = ["bootstrap-genesis"]
                elif owner == "media":
                    expected_commands = [
                        "initialize-shards",
                        "initialize-archive-capacity",
                        "initialize-quota-policy",
                        "initialize-quota-coordinator",
                        "initialize-runtime",
                        "initialize-replication",
                    ]
                else:
                    expected_commands = ["initialize-shards"]
                if commands != expected_commands or any(
                    c.get("envFrom") for c in containers
                ):
                    raise ValueError(
                        "bootstrap commands or privilege separation differ: " + owner
                    )
        rendered.append((path, parsed))
    return rendered


def cache_charts(environment: str, work: Path):
    rendered = []
    charts = ROOT / "deploy/charts"
    chart = charts / "cache"
    values = chart / f"values-{environment}.yaml"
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


def local_charts(environment: str, work: Path):
    rendered = []
    charts = ROOT / "deploy/charts"
    plans = [
        ("memoryplanet", ROOT / "deploy/memoryplanet", "memoryplanet-app"),
        ("memoryplanet-gitops", ROOT / "deploy/argocd", "argocd"),
        ("memoryplanet-foundation", charts / "foundation", "kube-system"),
        (
            "memoryplanet-security-profiles",
            charts / "security-profiles",
            "istio-system",
        ),
        ("memoryplanet-data", charts / "data", "memoryplanet-data"),
        ("memoryplanet-journey-prober", charts / "journey-prober", "monitoring"),
    ]
    if environment == "dev":
        plans.append(("privacy-journal-replica", charts / "journal-replica", "memoryplanet-journal"))
    chart = charts / "ingress-endpoints"
    name = "memoryplanet-ingress-endpoints"
    profile = chart / f"values-{environment}.yaml"
    if environment == "prod":
        platform = ROOT / "infra/platform"
        addresses = work / "prod-ingress-addresses.yaml"
        cloud = variables(platform, environment)
        addresses.write_text(yaml.safe_dump({"addresses": cloud["additional_ingress_ips"]}))
        values = [platform / "gateway-values-prod.yaml", profile, addresses]
        path = work / f"{name}-{environment}.yaml"
        rendered.append((path, render(name, chart, "istio-ingress", values, path)))
    else:
        command("helm", "lint", "--strict", str(chart), "-f", str(profile))
        if documents(command("helm", "template", name, str(chart), "-f", str(profile))):
            raise ValueError("additional ingress addresses must be absent in dev")
    for name, chart, namespace in plans:
        values = chart / f"values-{environment}.yaml"
        path = work / f"{name}-{environment}.yaml"
        parsed = render(name, chart, namespace, [values], path)
        rendered.append((path, parsed))
        if name == "memoryplanet-gitops":
            app = select(parsed, "Application", "memoryplanet")
            if "automated" in app["syncPolicy"] or app["source"]["helm"]["valueFiles"] != [
                f"values-{environment}.yaml"
            ]:
                raise ValueError("standalone GitOps profiles must select the environment without auto-sync")
        if name == "memoryplanet":
            validate_application(parsed, chart, values, environment)
        if name == "privacy-journal-replica":
            validate_journal(parsed, "ru-6")

    for name, chart, namespace, overrides in (
        ("regional-foundation", charts / "foundation", "kube-system", ()),
        (
            "regional-journal",
            charts / "journal-replica",
            "memoryplanet-journal",
            ("region=ru-1", "zone=ru-1a", "loadBalancerIP=192.0.2.22"),
        ),
    ):
        profile = (
            f"values-regional-{environment}.yaml"
            if name == "regional-foundation"
            else f"values-{environment}.yaml"
        )
        path = work / f"{name}-{environment}.yaml"
        parsed = render(
            "memoryplanet-foundation"
            if name == "regional-foundation"
            else "privacy-journal-replica",
            chart,
            namespace,
            [chart / profile],
            path,
            overrides=overrides,
        )
        if name == "regional-journal":
            validate_journal(parsed, "ru-1")
        rendered.append((path, parsed))
    rendered.extend(bootstrap_charts(environment, work))
    rendered.extend(cache_charts(environment, work))
    return rendered


def planned_local_charts(releases: list[dict], work: Path):
    rendered = []
    gitops_profiles = set()
    for release in releases:
        if release["chart"] == ROOT / "deploy/memoryplanet":
            raise ValueError("Terraform must not install the application chart")
        prefix = (
            "terraform-"
            + release["scenario"]
            + "-"
            + release.get("resource", release["name"])
        )
        values = []
        for index, raw in enumerate(release["values"]):
            path = work / f"{prefix}-values-{index}.yaml"
            path.write_text(raw)
            path.chmod(0o600)
            values.append(path)
        path = work / f"{prefix}.yaml"
        parsed = render(
            release["name"], release["chart"], release["namespace"], values, path
        )
        rendered.append((path, parsed))
        if release["resource"] == "gitops":
            inputs = yaml.safe_load(release["values"][0])
            environment = inputs["environment"]
            gitops_profiles.add(environment)
            application = render_application(ROOT, work, prefix, parsed, inputs, render)
            profile = ROOT / "deploy/memoryplanet" / f"values-{environment}.yaml"
            validate_rollout(application[1], yaml.safe_load(profile.read_text()), environment)
            rendered.append(application)
    if gitops_profiles != {"dev", "prod"}:
        raise ValueError("expected GitOps plans for both dev and prod")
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
        "database_connections": {},
        "replica_sizing": check_sizing(ROOT),
        "monitoring_sizing": check_monitoring(ROOT),
        "capacity": {},
        "s3_capacity": {},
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
    monitoring = [
        (path, documents(path.read_text()))
        for path in sorted((ROOT / "monitoring").glob("*/*.yaml"))
    ]
    for environment in ("dev", "prod"):
        cloud = variables(ROOT / "infra/terraform", environment)
        report["s3_capacity"][environment] = check_storage_capacity(ROOT, cloud)
        if not KUBERNETES_VERSION.startswith(str(cloud["kubernetes_minor"]) + "."):
            raise ValueError("Kubernetes schemas must match the MKS minor version")
        official = official_charts(environment, work, chart_cache)
        rendered.extend(official)
        local = local_charts(environment, work)
        applications = next(
            parsed
            for path, parsed in local
            if path.name == f"memoryplanet-{environment}.yaml"
        )
        stores = next(
            parsed
            for path, parsed in local
            if path.name == f"memoryplanet-data-{environment}.yaml"
        )
        report["database_connections"][environment] = check_connections(
            applications, stores
        )
        installed = [
            item
            for path, parsed in official + local
            if "-upgrade.yaml" not in path.name
            and not path.name.startswith("regional-")
            for item in parsed
        ]
        check_routes(ROOT, applications)
        check_scrape(
            installed, applications, [item for _, items in monitoring for item in items]
        )
        command("istioctl", "validate", "-f", str(work / f"memoryplanet-{environment}.yaml"))
        capacity = check_capacity(installed, cloud)
        if environment == "prod":
            report["network_capacity"] = check_network_capacity(
                ROOT / "docs/2-architecture.md",
                installed,
                cloud["node_groups"]["application"]["nodes_per_zone"],
            )
            storage, source = prod_network(ROOT / "infra/terraform", cloud["storage_network"])
            report["storage_network_source"] = source
            architecture = ROOT / "docs/2-architecture.md"
            report["network_capacity"].update(
                check_storage_transport(architecture, stores, storage)
            )
            report["s3_nat_comparison"] = check_storage_transport(architecture, stores, None)
            print(f"Расчёт сети S3 для prod по infra/terraform/{source}. Общий NAT проверен отдельно.")
        capacity_path = work / f"capacity-{environment}.json"
        capacity_path.write_text(json.dumps(capacity, indent=2) + "\n")
        report["capacity"][environment] = {
            "file": capacity_path.name,
            "scenarios": list(capacity["scenarios"]),
        }
        regional = [
            item
            for path, parsed in official + local
            if path.name.startswith("regional-")
            for item in parsed
        ]
        regional_nodes = cloud["regional_node_group"]
        regional_cloud = {
            "environment": environment,
            "zones": ["ru-1a"],
            "node_groups": {
                "data": {
                    "nodes_per_zone": regional_nodes["nodes_count"],
                    "cpus": regional_nodes["cpus"],
                    "memory_mb": regional_nodes["memory_mb"],
                    "boot_disk_gb": regional_nodes["boot_disk_gb"],
                    "workload": "data",
                }
            },
        }
        regional_capacity = check_capacity(regional, regional_cloud, application=False)
        regional_capacity_path = work / f"capacity-regional-{environment}.json"
        regional_capacity_path.write_text(
            json.dumps(regional_capacity, indent=2) + "\n"
        )
        report["capacity"]["regional-" + environment] = {
            "file": regional_capacity_path.name,
            "scenarios": list(regional_capacity["scenarios"]),
        }
        rendered.extend(local)
    if not skip_terraform:
        report["terraform"], planned = check_terraform(ROOT, work, command)
        rendered.extend(planned_local_charts(planned, work))
    rendered.extend(monitoring)
    report["rule_specs"] = check_rules(rendered, work, command)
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
    shortfalls = [
        path for path, estimate in report["network_capacity"].items()
        if estimate["status"] == "insufficient"
    ]
    if shortfalls:
        raise ValueError("Недостаточная пропускная способность для prod: " + ", ".join(shortfalls))

    report_path = work / "result.json"
    report_path.write_text(json.dumps(report, indent=2) + "\n")
    (state / "last-run.json").write_text(
        json.dumps({"report": str(report_path)}) + "\n"
    )
    print(
        f"Наборов манифестов: {len(rendered)}. Объектов: {sum(len(items) for _, items in rendered)}. "
        f"Наборов правил Prometheus: {report['rule_specs']}. Пропущенных схем нет.",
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
    for binary in ("istioctl", "promtool", "helm", "kubeconform", "terraform"):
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
