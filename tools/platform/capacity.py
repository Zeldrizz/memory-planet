"""Construct an explicit CPU/RAM/ephemeral-storage placement from the rendered platform.

This proves one feasible requests placement, not measured throughput, storage
IOPS, cloud quotas, failover timing, or the behavior of a live kube-scheduler.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass, field
from math import ceil

from resources import Resources, planning_allocatable, pod_requests, quantity, requested

POOL = "memoryplanet.io/workload"
ZONE = "topology.kubernetes.io/zone"
HOST = "kubernetes.io/hostname"


@dataclass(frozen=True)
class Workload:
    key: str
    kind: str
    resource: Resources
    count: int
    pool: str = "any"
    zone: str | None = None
    minimum: int = 1
    surge: int = 0
    stateful: bool = False
    anti_zone: bool = False
    spread_hosts: bool = False
    balance_hosts: bool = False
    host_group: str | None = None
    category: str = "platform"


@dataclass
class Node:
    name: str
    zone: str
    pool: str
    capacity: Resources
    used: Resources = Resources()
    pods: Counter = field(default_factory=Counter)
    host_groups: set[str] = field(default_factory=set)

    def add(self, key: str, resource: Resources, host_group: str | None = None):
        if not resource.fits(self.capacity - self.used):
            raise ValueError(f"requests exceed node capacity: {self.name}, {key}")
        if sum(self.pods.values()) >= 64:
            raise ValueError(f"planning limit of 64 workload pods reached: {self.name}")
        self.used += resource
        self.pods[key] += 1
        if host_group:
            self.host_groups.add(host_group)

    def json(self) -> dict:
        return {
            "name": self.name,
            "zone": self.zone,
            "pool": self.pool,
            "capacity": self.capacity.json(),
            "used": self.used.json(),
            "remaining": (self.capacity - self.used).json(),
            "pods": dict(sorted(self.pods.items())),
        }


def eligible(node: Node, workload: Workload) -> bool:
    return workload.pool in ("any", node.pool) and workload.zone in (None, node.zone)


def selectors(spec: dict) -> tuple[str, str | None]:
    selector = spec.get("nodeSelector", {})
    allowed = {POOL, ZONE, "kubernetes.io/os"}
    if (
        selector.keys() - allowed
        or selector.get("kubernetes.io/os", "linux") != "linux"
    ):
        raise ValueError(f"unaccounted node selector: {selector}")
    if spec.get("affinity", {}).get("nodeAffinity"):
        raise ValueError("nodeAffinity requires an explicit placement model")
    pool = selector.get(POOL, "any")
    if pool not in ("any", "application", "data", "edge", "cache", "memories-db", "memories-pooler"):
        raise ValueError(f"unknown node pool: {pool}")
    return pool, selector.get(ZONE)


def hard_anti_topologies(spec: dict) -> set[str]:
    rules = (
        spec.get("affinity", {})
        .get("podAntiAffinity", {})
        .get("requiredDuringSchedulingIgnoredDuringExecution", [])
    )
    topologies = {rule["topologyKey"] for rule in rules}
    if topologies - {ZONE, HOST}:
        raise ValueError("unsupported hard pod anti-affinity")
    if spec.get("affinity", {}).get("podAffinity"):
        raise ValueError("pod affinity requires an explicit placement model")
    return topologies


def grouped_host_anti_affinity(affinity: dict, labels: dict, pool: str) -> str | None:
    group = labels.get("memoryplanet.io/sql-network-role")
    if group is None:
        return None
    selector = {"matchLabels": {"memoryplanet.io/sql-network-role": group}}
    rules = affinity.get("requiredDuringSchedulingIgnoredDuringExecution", [])
    if group != pool or not any(
        rule["topologyKey"] == HOST and rule["labelSelector"] == selector
        for rule in rules
    ):
        raise ValueError(f"{group} must use a dedicated pool and host anti-affinity")
    return group


def anti_zone(spec: dict) -> bool:
    return ZONE in hard_anti_topologies(spec)


def anti_host(spec: dict) -> bool:
    return HOST in hard_anti_topologies(spec)


def replicas(spec: dict, count: int) -> int:
    if spec.get("strategy", {}).get("type") == "Recreate":
        return 0
    value = spec.get("strategy", {}).get("rollingUpdate", {}).get("maxSurge", "25%")
    return (
        ceil(count * float(value[:-1]) / 100)
        if isinstance(value, str) and value.endswith("%")
        else int(value)
    )


def reloader_requests(objects: list[dict]) -> Resources:
    """The operator generates this sidecar; its CLI is the rendered source."""
    found = []
    for obj in objects:
        if obj["kind"] != "Deployment":
            continue
        for container in obj["spec"]["template"]["spec"].get("containers", []):
            args = dict(
                arg[2:].split("=", 1)
                for arg in container.get("args", [])
                if arg.startswith("--") and "=" in arg
            )
            if "prometheus-config-reloader" in args:
                found.append(
                    requested(
                        {
                            "requests": {
                                "cpu": args["config-reloader-cpu-request"],
                                "memory": args["config-reloader-memory-request"],
                            }
                        }
                    )
                )
    if len(found) != 1 or found[0].cpu_m <= 0 or found[0].memory_mib <= 0:
        raise ValueError(
            "one operator with explicit nonzero reloader requests is required"
        )
    return found[0]


def inventory(objects: list[dict]) -> list[Workload]:
    """Input is one installed revision per release, never install + upgrade."""
    keys = [
        (
            d["apiVersion"],
            d["kind"],
            d["metadata"].get("namespace", ""),
            d["metadata"]["name"],
        )
        for d in objects
    ]
    if len(keys) != len(set(keys)):
        raise ValueError(
            "duplicate resources would double-count the installed platform"
        )
    hpas = {
        (d["metadata"].get("namespace", ""), d["spec"]["scaleTargetRef"]["name"]): d[
            "spec"
        ]
        for d in objects
        if d["kind"] == "HorizontalPodAutoscaler"
    }
    reloader = (
        reloader_requests(objects)
        if any(d["kind"] == "Prometheus" for d in objects)
        else Resources()
    )
    workloads = []
    for obj in objects:
        kind, spec = obj["kind"], obj.get("spec", {})
        namespace = obj["metadata"].get("namespace", "")
        name = obj["metadata"]["name"]
        key = f"{namespace}/{name}"
        if kind == "CronJob":
            if spec.get("concurrencyPolicy") != "Forbid":
                raise ValueError("CronJob needs Forbid for bounded concurrency")
            spec = spec["jobTemplate"]["spec"]
            if (
                spec.get("parallelism", 1) != 1
                or spec.get("podReplacementPolicy") != "Failed"
            ):
                raise ValueError("CronJob must replace one Pod only after termination")
        if kind in ("Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob"):
            template = spec["template"]
            pod = template["spec"]
            pool, zone = selectors(pod)
            hpa = hpas.get((namespace, name), {})
            count = hpa.get(
                "maxReplicas", spec.get("replicas", spec.get("parallelism", 1))
            )
            if kind in ("Job", "CronJob") and spec.get("completions", 1) != 1:
                raise ValueError(
                    "multi-completion Job needs explicit concurrency accounting"
                )
            spread_hosts = anti_host(pod)
            balance_hosts = False
            for spread in pod.get("topologySpreadConstraints", []):
                if spread["whenUnsatisfiable"] != "DoNotSchedule":
                    continue
                if spread["maxSkew"] != 1 or spread.get("minDomains", 1) != 1:
                    raise ValueError(f"unsupported spread constraint: {key}")
                if spread["topologyKey"] == HOST:
                    balance_hosts = True
                elif spread["topologyKey"] != ZONE:
                    raise ValueError(f"unsupported spread topology: {key}")
                elif spread.get("nodeTaintsPolicy", "Ignore") != "Honor":
                    raise ValueError(
                        f"failed-zone spread must honor node taints: {key}"
                    )
            category = "application" if namespace == "memoryplanet-app" else "platform"
            if name in ("istiod", "istio-ingressgateway"):
                category = "mesh"
            if namespace == "monitoring":
                category = "monitoring"
            workloads.append(
                Workload(
                    key,
                    kind,
                    pod_requests(pod, template.get("metadata", {}).get("annotations")),
                    count,
                    pool=pool,
                    zone=zone,
                    minimum=0
                    if kind == "CronJob"
                    else hpa.get("minReplicas", spec.get("replicas", 1)),
                    surge=replicas(spec, count) if kind == "Deployment" else 0,
                    stateful=kind == "StatefulSet"
                    or any(
                        "persistentVolumeClaim" in volume
                        for volume in pod.get("volumes", [])
                    ),
                    anti_zone=anti_zone(pod),
                    spread_hosts=spread_hosts,
                    balance_hosts=balance_hosts,
                    category=category,
                )
            )
        elif kind == "Cluster" and obj["apiVersion"] == "postgresql.cnpg.io/v1":
            affinity = spec.get("affinity", {})
            pool, zone = selectors({"nodeSelector": affinity.get("nodeSelector", {})})
            if affinity.get("enablePodAntiAffinity") and (
                affinity.get("topologyKey") != ZONE
                or affinity.get("podAntiAffinityType") != "required"
            ):
                raise ValueError(f"database requires hard zone anti-affinity: {key}")
            workloads.append(
                Workload(
                    key,
                    kind,
                    requested(spec["resources"]),
                    spec["instances"],
                    pool=pool,
                    zone=zone,
                    stateful=True,
                    anti_zone=affinity.get("enablePodAntiAffinity", False),
                    host_group=grouped_host_anti_affinity(
                        affinity.get("additionalPodAntiAffinity", {}),
                        spec.get("inheritedMetadata", {}).get("labels", {}),
                        pool,
                    ),
                    category="database",
                )
            )
        elif kind == "Pooler" and obj["apiVersion"] == "postgresql.cnpg.io/v1":
            pod = spec["template"]["spec"]
            pool, zone = selectors(pod)
            strategy = spec.get("deploymentStrategy", {})
            if anti_zone(pod) and (
                strategy.get("rollingUpdate", {}).get("maxSurge") != 0
                or strategy.get("rollingUpdate", {}).get("maxUnavailable") != 1
            ):
                raise ValueError(
                    f"pooler rolling update must make room in its zone: {key}"
                )
            workloads.append(
                Workload(
                    key,
                    kind,
                    pod_requests(pod),
                    spec["instances"],
                    pool=pool,
                    zone=zone,
                    anti_zone=anti_zone(pod),
                    host_group=grouped_host_anti_affinity(
                        pod.get("affinity", {}).get("podAntiAffinity", {}),
                        spec["template"].get("metadata", {}).get("labels", {}),
                        pool,
                    ),
                    category="pooler",
                )
            )
        elif kind == "Prometheus":
            if spec.get("containers") or spec.get("initContainers"):
                raise ValueError(
                    "custom Prometheus containers require explicit accounting"
                )
            pool, zone = selectors(spec)
            workloads.append(
                Workload(
                    key,
                    kind,
                    requested(spec["resources"]) + reloader,
                    spec.get("replicas", 1) * spec.get("shards", 1),
                    pool=pool,
                    zone=zone,
                    stateful=True,
                    anti_zone=anti_zone(spec),
                    spread_hosts=anti_host(spec),
                    category="monitoring",
                )
            )
        elif kind in (
            "Pod",
            "ReplicaSet",
            "ReplicationController",
            "DaemonSetList",
        ):
            raise ValueError(f"unaccounted pod-producing resource: {kind}/{name}")
        elif kind == "PersistentVolumeClaim":
            if (
                spec.get("accessModes") != ["ReadWriteOnce"]
                or not spec.get("storageClassName")
                or quantity(
                    spec.get("resources", {}).get("requests", {}).get("storage", 0)
                )
                <= 0
            ):
                raise ValueError(
                    f"standalone persistent volume needs explicit storage: {key}"
                )
            # This creates storage, not a Pod. Its owning Deployment is counted
            # above and remains in its bound volume's failure domain.
        elif kind == "ScheduledBackup":
            # CNPG runs barman inside an existing instance; no extra worker Pod.
            if obj["apiVersion"] != "postgresql.cnpg.io/v1":
                raise ValueError("unknown backup implementation")
        elif (
            obj.get("apiVersion") == "argoproj.io/v1alpha1"
            and name in {"memoryplanet", "memoryplanet-monitoring"}
            and obj["metadata"].get("namespace") == "argocd"
            and kind in {"AppProject", "Application"}
        ):
            # Роли этого приложения уже учтены по манифестам deploy/memoryplanet.
            continue
        elif (obj.get("apiVersion"), kind) in {
            ("networking.istio.io/v1", "ServiceEntry"),
            ("networking.istio.io/v1alpha3", "EnvoyFilter"),
            ("telemetry.istio.io/v1", "Telemetry"),
            ("networking.istio.io/v1", "Gateway"),
            ("networking.istio.io/v1", "VirtualService"),
            ("networking.istio.io/v1", "DestinationRule"),
            ("security.istio.io/v1", "PeerAuthentication"),
        }:
            # These configure existing Istio proxies; they create no pods.
            # A Kubernetes Gateway API controller can create workloads, so a
            # same-named kind from another API group must remain unaccounted.
            continue
        elif kind not in {
            "ServiceAccount",
            "Role",
            "RoleBinding",
            "Service",
            "NetworkPolicy",
            "ConfigMap",
            "Namespace",
            "StorageClass",
            "ClusterRole",
            "ClusterRoleBinding",
            "MutatingWebhookConfiguration",
            "ValidatingWebhookConfiguration",
            "CustomResourceDefinition",
            "Secret",
            "ServiceMonitor",
            "PodMonitor",
            "PrometheusRule",
            "HorizontalPodAutoscaler",
            "PodDisruptionBudget",
        }:
            raise ValueError(f"unaccounted resource kind: {kind}/{name}")
    return workloads


def nodes_from_cloud(cloud: dict, lost_zone: str | None = None) -> list[Node]:
    result = []
    for zone in sorted(cloud["zones"]):
        if zone == lost_zone:
            continue
        for pool, group in sorted(cloud["node_groups"].items()):
            if group["workload"] != pool:
                raise ValueError("node pool label and configured workload differ")
            capacity = planning_allocatable(
                group["cpus"], group["memory_mb"], group["boot_disk_gb"]
            )
            for index in range(group["nodes_per_zone"]):
                result.append(Node(f"{zone}/{pool}/{index:02d}", zone, pool, capacity))
    return result


def place(instances: list[tuple[Workload, str]], nodes: list[Node]) -> None:
    """Best fit decreasing with fixed zone, node pools, host spread and pod cap."""

    def size(item):
        resource = item[0].resource
        return (
            -max(
                resource.cpu_m / 30000,
                resource.memory_mib / 118784,
                resource.ephemeral_mib / 56320,
            ),
            item[0].key,
            item[1],
        )

    for workload, zone in sorted(instances, key=size):
        local_nodes = [node for node in nodes if node.zone == zone and eligible(node, workload)]
        minimum = min((node.pods[workload.key] for node in local_nodes), default=0)
        candidates = [
            node
            for node in local_nodes
            if (not workload.balance_hosts or node.pods[workload.key] == minimum)
            and workload.resource.fits(node.capacity - node.used)
            and sum(node.pods.values()) < 64
            and (not workload.spread_hosts or not node.pods[workload.key])
            and (workload.host_group is None or workload.host_group not in node.host_groups)
        ]
        if not candidates:
            raise ValueError(
                f"cannot place {workload.key} in {zone}: {workload.resource.json()}"
            )

        def fit(node):
            remaining = node.capacity - node.used - workload.resource
            return (
                remaining.cpu_m / node.capacity.cpu_m
                + remaining.memory_mib / node.capacity.memory_mib,
                node.name,
            )

        min(candidates, key=fit).add(workload.key, workload.resource, workload.host_group)


def placement(
    workloads: list[Workload],
    cloud: dict,
    *,
    lost_zone: str | None = None,
    rollout: str | None = None,
    all_surges: bool = False,
) -> dict:
    zones = sorted(cloud["zones"])
    active = [zone for zone in zones if zone != lost_zone]
    nodes = nodes_from_cloud(cloud, lost_zone)
    instances = []
    accounted = []
    totals = defaultdict(Resources)
    rotation = 0
    for workload in sorted(workloads, key=lambda value: value.key):
        if workload.kind == "DaemonSet":
            count = 0
            for node in nodes:
                if eligible(node, workload):
                    node.add(workload.key, workload.resource)
                    count += 1
        else:
            count = workload.count + (
                workload.surge if all_surges or rollout == workload.key else 0
            )
            if workload.zone:
                assigned = [workload.zone] * count
            else:
                # Zonal volumes and the fixed gateway pool retain only the
                # replicas already assigned to the surviving zones.
                keep_placement = workload.stateful or workload.anti_zone or workload.pool == "edge"
                domains = zones if keep_placement else active
                if workload.anti_zone and count > len(domains):
                    raise ValueError(
                        f"hard zone anti-affinity cannot place {workload.key}"
                    )
                assigned = [
                    domains[(rotation + index) % len(domains)] for index in range(count)
                ]
                rotation = (rotation + count) % len(zones)
            assigned = [zone for zone in assigned if zone != lost_zone]
            instances.extend((workload, zone) for zone in assigned)
            count = len(assigned)
        totals[workload.category] += workload.resource * count
        accounted.append(
            {
                "key": workload.key,
                "kind": workload.kind,
                "category": workload.category,
                "count": count,
                "per_pod": workload.resource.json(),
                "surge": workload.surge,
                "hpa_max_or_replicas": workload.count,
                "minimum": workload.minimum,
                "pool": workload.pool,
                "stateful": workload.stateful,
                "anti_zone": workload.anti_zone,
            }
        )
    # Reserve floors include actual component requests, so each request is counted once.
    prod = cloud["environment"] == "prod"
    for category, floor in (
        ("mesh", Resources(2000, 2048) if prod else Resources(500, 512)),
        ("monitoring", Resources(2000, 8192) if prod else Resources(500, 1024)),
    ):
        extra = floor.maximum(totals[category]) - totals[category]
        if extra != Resources():
            reserve = Workload(f"reserve/{category}", "Reserve", extra, 1, pool="data")
            # Reserve is a capacity allowance, not a fictional running Pod.
            instances.append((reserve, active[rotation % len(active)]))
            totals[category] += extra
    place(instances, nodes)
    overall = Resources()
    for value in totals.values():
        overall += value
    allocated = Resources()
    for node in nodes:
        allocated += node.used
    if allocated != overall:
        raise ValueError("per-node allocation and workload requests do not reconcile")
    return {
        "lost_zone": lost_zone,
        "requests": overall.json(),
        "categories": {key: value.json() for key, value in sorted(totals.items())},
        "workloads": accounted,
        "nodes": [node.json() for node in nodes],
    }


def check(objects: list[dict], cloud: dict, *, application: bool = True) -> dict:
    workloads = inventory(objects)
    scenarios = {
        "normal": placement(workloads, cloud, all_surges=cloud["environment"] == "prod")
    }
    if cloud["environment"] == "prod" and application:
        bff = next(w for w in workloads if w.key == "memoryplanet-app/web-bff")
        canary = Workload(
            "memoryplanet-app/web-bff-canary",
            "CanaryReserve",
            bff.resource,
            1,
            pool=bff.pool,
            category="application",
        )
        workloads.append(canary)
        scenarios["normal"] = placement(workloads, cloud, all_surges=True)
        for zone in sorted(cloud["zones"]):
            scenarios[f"loss-{zone}"] = placement(
                workloads, cloud, lost_zone=zone, all_surges=True
            )
    else:
        # Prove room for each Deployment's surge independently. An umbrella
        # release may submit all updates together; this demonstrates that they
        # can progress sequentially, not that every surge starts concurrently.
        for workload in workloads:
            if workload.surge:
                scenarios[f"rollout-{workload.key}"] = placement(
                    workloads, cloud, rollout=workload.key
                )
    return {
        "scope": "CPU/RAM/ephemeral-storage requests placement; cloud quotas, live scheduler and throughput are separate checks",
        "standalone_persistent_claims": [
            {
                "namespace": obj["metadata"].get("namespace", ""),
                "name": obj["metadata"]["name"],
                "storage_class": obj["spec"]["storageClassName"],
                "bytes": int(quantity(obj["spec"]["resources"]["requests"]["storage"])),
            }
            for obj in objects
            if obj["kind"] == "PersistentVolumeClaim"
        ],
        "node_agent_reserve": "Planning Allocatable includes provider reservation and additional node-agent headroom",
        "workload_pod_limit_per_node": 64,
        "scenarios": scenarios,
    }
