"""Follow the Application rendered by the platform into its Git-hosted Helm chart."""

from pathlib import Path

import yaml

from operations import select


def application_source(objects: list[dict], inputs: dict) -> dict:
    spec = select(objects, "Application", "memoryplanet")
    project = select(objects, "AppProject", "memoryplanet")
    source = spec["source"]
    policy = spec["syncPolicy"]["automated"]
    if (
        spec["project"] != "memoryplanet"
        or project["sourceRepos"] != [inputs["repository"]]
        or source["repoURL"] != inputs["repository"]
        or source["targetRevision"] != inputs["revision"]
        or source["path"] != "deploy/memoryplanet"
        or spec["destination"]
        != {
            "server": "https://kubernetes.default.svc",
            "namespace": "memoryplanet-app",
        }
        or not policy["selfHeal"]
        or policy.get("allowEmpty")
    ):
        raise ValueError("unexpected GitOps source, project or destination")
    helm = source["helm"]
    if (
        helm["releaseName"] != "memoryplanet"
        or helm["valueFiles"] != [f"values-{inputs['environment']}.yaml"]
        or helm["valuesObject"] != inputs["runtime"]
        or helm.keys() != {"releaseName", "valueFiles", "valuesObject"}
    ):
        raise ValueError("Argo CD must render the selected profile and platform inputs")
    return spec


def check_delivery(objects, spec, manifests):
    app = select(objects, "Application", "memoryplanet-monitoring")
    project = select(objects, "AppProject", "memoryplanet-monitoring")
    source = app["source"]
    destination = {
        "server": "https://kubernetes.default.svc",
        "namespace": "monitoring",
    }
    if (
        app["project"] != "memoryplanet-monitoring"
        or source["path"] != "monitoring"
        or source["directory"]
        != {"recurse": True, "include": "{scrape/*.yaml,rules/*.yaml}"}
        or source["repoURL"] != spec["source"]["repoURL"]
        or source["targetRevision"] != spec["source"]["targetRevision"]
        or app["destination"] != destination
        or project["destinations"] != [destination]
        or project["sourceRepos"] != [source["repoURL"]]
        or project["clusterResourceWhitelist"]
        or project["namespaceResourceWhitelist"]
        != [
            {"group": "monitoring.coreos.com", "kind": "PodMonitor"},
            {"group": "monitoring.coreos.com", "kind": "PrometheusRule"},
        ]
    ):
        raise ValueError(
            "Источник или права проекта мониторинга расходятся с настройками доставки"
        )
    for policy in (app["syncPolicy"], spec["syncPolicy"]):
        if policy.get("automated") != {
            "prune": True,
            "selfHeal": True,
            "allowEmpty": False,
        }:
            raise ValueError("Нарушена политика синхронизации Argo CD")

    targets = {
        item["spec"]["scaleTargetRef"]["name"]
        for item in manifests
        if item["kind"] == "HorizontalPodAutoscaler"
    }
    ignored = spec.get("ignoreDifferences", [])
    if (
        {rule["name"] for rule in ignored} != targets
        or any(
            rule["group"] != "apps"
            or rule["kind"] != "Deployment"
            or rule["namespace"] != "memoryplanet-app"
            or rule["jsonPointers"] != ["/spec/replicas"]
            for rule in ignored
        )
        or bool(targets)
        != ("RespectIgnoreDifferences=true" in spec["syncPolicy"]["syncOptions"])
    ):
        raise ValueError("Исключения Argo CD не совпадают с целями HPA")


def check_access(objects: list[dict], manifests: list[dict], journey: bool) -> None:
    project = select(objects, "AppProject", "memoryplanet")
    namespaces = {item["namespace"] for item in project["destinations"]}
    expected = {"memoryplanet-app", "istio-ingress"}
    if journey:
        expected.add("monitoring")
    if namespaces != expected or project.get("clusterResourceWhitelist"):
        raise ValueError("GitOps project exceeds its deployment scope")
    allowed = {(r["group"], r["kind"]) for r in project["namespaceResourceWhitelist"]}
    roles = {
        item["metadata"]["namespace"]: item["rules"]
        for item in objects
        if item["kind"] == "Role"
    }
    bindings = {
        item["metadata"]["namespace"]
        for item in objects
        if item["kind"] == "RoleBinding"
        and item["roleRef"]["name"] == "memoryplanet-sync"
        and item["subjects"]
        == [
            {
                "kind": "ServiceAccount",
                "name": "argocd-application-controller",
                "namespace": "argocd",
            }
        ]
    }
    if bindings != namespaces | {"monitoring"} or roles.keys() != bindings:
        raise ValueError("missing or unexpected namespace binding for Argo CD")
    if not any(
        "monitoring.coreos.com" in rule["apiGroups"]
        and {"podmonitors", "prometheusrules"} <= set(rule["resources"])
        and {"create", "update", "patch", "delete"} <= set(rule["verbs"])
        for rule in roles["monitoring"]
    ):
        raise ValueError("Контроллер не может обновить мониторинг")
    # Проекты приложения и мониторинга используют один контроллер.
    required_kinds = set()
    required_resources = {
        ("monitoring", "monitoring.coreos.com", "podmonitors"),
        ("monitoring", "monitoring.coreos.com", "prometheusrules"),
    }
    for item in manifests:
        group = item["apiVersion"].rpartition("/")[0]
        kind = item["kind"]
        namespace = item["metadata"]["namespace"]
        if (group, kind) not in allowed or namespace not in namespaces:
            raise ValueError(f"AppProject rejects {namespace}/{kind}")
        if (namespace == "istio-ingress") != (kind in {"Gateway", "Telemetry"}):
            raise ValueError("В istio-ingress разрешены только Gateway и Telemetry")
        resource = {
            "NetworkPolicy": "networkpolicies",
            "ServiceEntry": "serviceentries",
            "Telemetry": "telemetries",
        }.get(kind, kind.lower() + "s")
        required_kinds.add((group, kind))
        required_resources.add((namespace, group, resource))
        verbs = {"create", "patch", "update"}
        if kind != "PersistentVolumeClaim":
            verbs.add("delete")
        if not any(
            group in rule["apiGroups"]
            and resource in rule["resources"]
            and verbs <= set(rule["verbs"])
            for rule in roles[namespace]
        ):
            raise ValueError(f"controller cannot sync {namespace}/{kind}")

    if allowed - required_kinds:
        raise ValueError(f"Лишние виды ресурсов в AppProject: {sorted(allowed - required_kinds)}")
    granted = {
        (namespace, group, resource)
        for namespace, rules in roles.items()
        for rule in rules
        for group in rule["apiGroups"]
        for resource in rule["resources"]
    }
    if granted - required_resources:
        raise ValueError(f"Лишние права контроллера: {sorted(granted - required_resources)}")


def wave(item: dict) -> int:
    annotations = item["metadata"].get("annotations", {})
    return int(annotations.get("argocd.argoproj.io/sync-wave", 0))


def check_waves(manifests: list[dict], runtime: dict, tag: str) -> None:
    jobs = [item for item in manifests if item["kind"] == "Job"]
    expected = {
        "identity",
        "memories",
        "discovery",
        "media",
        "archives",
        "cors",
        "geodata",
        "witness",
    }
    accounts = {
        item["metadata"]["name"]
        for item in manifests
        if item["kind"] == "ServiceAccount" and wave(item) == -3
    }
    for job in jobs:
        name = job["metadata"]["name"]
        stage = name.removeprefix("memoryplanet-").rsplit("-", 1)[0]
        expected.remove(stage)
        if (
            wave(job) != (-1 if stage == "geodata" else -2)
            or "ttlSecondsAfterFinished" in job["spec"]
        ):
            raise ValueError(f"wrong release order or automatic deletion of {name}")
        pod = job["spec"]["template"]["spec"]
        if pod["serviceAccountName"] not in accounts:
            raise ValueError(f"service account must precede {name}")
        role = {
            "witness": "privacy-journal",
            "geodata": "discovery",
            "cors": "media",
        }.get(stage, stage)
        containers = pod.get("initContainers", []) + pod["containers"]
        image = runtime[role]["image"]["repository"] + ":" + tag
        if any(c["image"] != image for c in containers):
            raise ValueError(f"incorrect migration image for {name}")
        if stage == role:
            action = "migrate-shards"
            if runtime["bootstrap"]["initializePlacement"]:
                action = (
                    "bootstrap-genesis" if stage == "identity" else "initialize-shards"
                )
            if containers[0]["args"] != [action]:
                raise ValueError(f"unexpected database operation for {name}")
    if expected:
        raise ValueError(f"missing release steps: {expected}")
    checks = [
        item for item in manifests if item["metadata"]["namespace"] == "monitoring"
    ]
    probes = [item for item in checks if item["kind"] == "Deployment"]
    journey = runtime["journey"]
    if len(probes) != int(journey["enabled"]) or any(
        wave(item) != 1 for item in checks
    ):
        raise ValueError("journey probe must follow the application")
    if probes:
        pod = probes[0]["spec"]["template"]["spec"]
        if pod["containers"][0]["image"] != journey["image"]["repository"] + ":" + tag:
            raise ValueError("journey probe must match the release tag")


def render_application(
    root: Path, work: Path, prefix: str, objects: list[dict], inputs: dict, render
) -> tuple[Path, list[dict]]:
    spec = application_source(objects, inputs)
    source = spec["source"]
    helm = source["helm"]
    chart = root / source["path"]
    profile = chart / helm["valueFiles"][0]
    values = yaml.safe_load(profile.read_text())
    overrides = work / f"{prefix}-runtime.yaml"
    overrides.write_text(yaml.safe_dump(helm["valuesObject"]))
    path = work / f"{prefix}-application.yaml"
    manifests = render(
        helm["releaseName"],
        chart,
        spec["destination"]["namespace"],
        [profile, overrides],
        path,
    )
    check_delivery(objects, spec, manifests)
    check_access(objects, manifests, inputs["runtime"]["journey"]["enabled"])
    check_waves(manifests, inputs["runtime"], values["releaseTag"])
    deployments = {
        item["metadata"]["name"]: item["spec"]["template"]
        for item in manifests
        if item["kind"] == "Deployment"
        and item["metadata"]["namespace"] == "memoryplanet-app"
    }
    expected = {
        role
        for role, settings in values.items()
        if isinstance(settings, dict)
        and "image" in settings
        and "replicaCount" in settings
    }
    if deployments.keys() != expected or any(
        wave(item)
        for item in manifests
        if item["kind"] == "Deployment" and item["metadata"]["name"] in expected
    ):
        raise ValueError("GitOps deployment roles differ from the selected profile")
    for role, template in deployments.items():
        runtime = inputs["runtime"][role]
        pod = template["spec"]
        container = pod["containers"][0]
        env = {e["name"]: e["value"] for e in container["env"]}
        if (
            container["image"]
            != runtime["image"]["repository"] + ":" + values["releaseTag"]
            or not runtime["env"].items() <= env.items()
            or template["metadata"]["annotations"]["memoryplanet.io/revision"]
            != runtime["deploymentRevision"]
            or pod.get("imagePullSecrets", []) != runtime["imagePullSecrets"]
        ):
            raise ValueError(f"GitOps image or runtime inputs differ for {role}")
    return path, manifests
