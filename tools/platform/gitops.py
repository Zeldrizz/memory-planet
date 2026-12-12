"""Follow the Application rendered by the platform into its Git-hosted Helm chart."""

from pathlib import Path

import yaml


def application_source(objects: list[dict], inputs: dict) -> dict:
    (app,) = [item for item in objects if item["kind"] == "Application"]
    (project,) = [item for item in objects if item["kind"] == "AppProject"]
    spec = app["spec"]
    source = spec["source"]
    policy = spec["syncPolicy"]["automated"]
    if (
        app["metadata"]["name"] != "memoryplanet"
        or spec["project"] != project["metadata"]["name"]
        or project["spec"]["sourceRepos"] != [inputs["repository"]]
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


def check_access(objects: list[dict], manifests: list[dict]) -> None:
    (project,) = [item["spec"] for item in objects if item["kind"] == "AppProject"]
    namespaces = {item["namespace"] for item in project["destinations"]}
    if namespaces != {"memoryplanet-app", "istio-ingress"} or project.get(
        "clusterResourceWhitelist"
    ):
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
    if bindings != namespaces or roles.keys() != namespaces:
        raise ValueError("missing or unexpected namespace binding for Argo CD")
    for item in manifests:
        group = item["apiVersion"].rpartition("/")[0]
        kind = item["kind"]
        namespace = item["metadata"]["namespace"]
        if (group, kind) not in allowed or namespace not in namespaces:
            raise ValueError(f"AppProject rejects {namespace}/{kind}")
        if (namespace == "istio-ingress") != (kind == "Gateway"):
            raise ValueError("only the Istio Gateway belongs in istio-ingress")
        # All application kinds use regular Kubernetes resource plurals except Policy.
        resource = kind.lower() + "s" if kind != "NetworkPolicy" else "networkpolicies"
        if not any(
            group in rule["apiGroups"]
            and resource in rule["resources"]
            and {"create", "patch", "update", "delete"} <= set(rule["verbs"])
            for rule in roles[namespace]
        ):
            raise ValueError(f"controller cannot sync {namespace}/{kind}")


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
    check_access(objects, manifests)
    deployments = {
        item["metadata"]["name"]: item["spec"]["template"]
        for item in manifests
        if item["kind"] == "Deployment"
    }
    expected = {
        role
        for role, settings in values.items()
        if isinstance(settings, dict) and "image" in settings
    }
    if deployments.keys() != expected:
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
