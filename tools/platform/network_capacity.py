"""Find hard bandwidth shortfalls in the published prod traffic model."""

from __future__ import annotations

import re
from decimal import Decimal
from math import ceil
from pathlib import Path

from sizing import document_number, link_totals

# Selectel's ordinary Cloud Load Balancer and ru-6 private port limits.
# https://docs.selectel.ru/cloud-servers/load-balancers/about-load-balancers/
# https://docs.selectel.ru/cloud-servers/cloud-networks/about/about-networks/
LOAD_BALANCER_GBIT_S = Decimal(3)
PRIVATE_PORT_GBIT_S = Decimal(3)
UPGRADED_PORT_GBIT_S = Decimal(10)
MB_TO_GBIT = Decimal("0.008")


def exchanges(text: str) -> dict[str, tuple[Decimal, Decimal]]:
    section = text.partition("### TRAFFIC\n")[2].partition("\n### Суммы по связям\n")[0]
    result = {}
    for line in section.splitlines():
        cells = [cell.strip() for cell in line.split("|")[1:-1]]
        if len(cells) != 5 or not re.fullmatch(r"[0-9]+[a-z]", cells[0]):
            continue
        key = cells[0]
        if key in result:
            raise ValueError(f"duplicate TRAFFIC operation: {key}")
        result[key] = (document_number(cells[1], key), document_number(cells[-1], key))
    return result


def application_network(
    link: dict[str, Decimal],
    operations: dict[str, tuple[Decimal, Decimal]],
    manifests: list[dict],
    nodes_per_zone: int,
) -> dict:
    """Estimate simultaneous transmit load on one host after loss of a zone."""

    def requests(keys: tuple[str, ...], kilobytes: int) -> Decimal:
        return sum(
            peak * min(Decimal(kilobytes) / total_kb, 1)
            for total_kb, peak in (operations[key] for key in keys)
        )

    peak = {key: value[1] for key, value in operations.items()}
    copy_source = peak["15d"]
    traffic = {
        "web-bff": link["1"] + link["2"] + link["4"] + link["5"]
        + link["3"] - sum(peak[key] for key in ("3a", "3b", "3c", "3i")) + requests(("3a", "3b", "3c", "3i"), 4),
        "identity": sum(link[key] for key in ("2", "6", "7", "11", "19", "25", "31")),
        "memories": sum(link[key] for key in ("3", "6", "9", "10", "12", "17", "21", "23", "32"))
        - peak["12n"] - peak["12o"] + requests(("12n", "12o"), 16) + requests(("8a",), 4),
        "discovery": sum(link[key] for key in ("5", "8", "14", "20", "30", "32"))
        - peak["14a"] + requests(("14a",), 4) + requests(("27a",), 1) + peak["27b"],
        "media": sum(link[key] for key in ("4", "7", "9", "10", "13", "15", "18", "22", "26")) - copy_source,
        "media-control": copy_source * Decimal("1.35"),
        "media-transfer": requests(("15d",), 2),
        "media-codec": copy_source * Decimal("0.35"),
    }
    deployments = {
        item["metadata"]["name"]: item["spec"] for item in manifests
        if item["kind"] == "Deployment" and item["metadata"]["namespace"] == "memoryplanet-app"
    }
    hpas = {
        item["spec"]["scaleTargetRef"]["name"]: item["spec"] for item in manifests
        if item["kind"] == "HorizontalPodAutoscaler" and item["metadata"]["namespace"] == "memoryplanet-app"
    }
    if nodes_per_zone < 2:
        raise ValueError("the application pool must survive maintenance after losing a zone")
    rates = {}
    required_spreads = {"kubernetes.io/hostname", "topology.kubernetes.io/zone"}
    for role, mb_per_second in traffic.items():
        deployment = deployments[role]
        pod = deployment["template"]["spec"]
        spreads = {
            spread["topologyKey"] for spread in pod.get("topologySpreadConstraints", [])
            if spread["whenUnsatisfiable"] == "DoNotSchedule" and spread["maxSkew"] == 1
            and spread.get("nodeTaintsPolicy") == "Honor" and spread.get("nodeAffinityPolicy") == "Honor"
        }
        if (
            pod["nodeSelector"].get("memoryplanet.io/workload") != "application"
            or not required_spreads <= spreads
        ):
            raise ValueError(f"{role} must be spread within the application pool")
        minimum = hpas[role]["minReplicas"]
        surge = deployment["strategy"]["rollingUpdate"]["maxSurge"]
        maximum = hpas[role]["maxReplicas"] + surge
        # First lose a zone, then one additional host. Cap the replica count on
        # a host using the smaller surviving zone. BFF's reserved canary has
        # an idle pod but carries none of the steady production traffic here.
        replicas = range(max(1, 2 * minimum // 3 - 1), maximum + 1)
        per_host_share = max(
            Decimal(ceil(count / (2 * (nodes_per_zone - 1)))) / count
            for count in replicas
        )
        rates[role] = mb_per_second * MB_TO_GBIT * Decimal("1.25") * per_host_share
    estimate = budget(sum(rates.values()), 1, UPGRADED_PORT_GBIT_S)
    estimate["role_gbit_per_second"] = {
        role: str(value.quantize(Decimal("0.01"))) for role, value in rates.items()
    }
    return estimate


def budget(demand: Decimal, paths: int, limit: Decimal) -> dict:
    if paths < 1:
        raise ValueError("network budget requires at least one path")
    upper = paths * limit
    return {
        "demand_gbit_per_second": str(demand.quantize(Decimal("0.01"))),
        "paths": paths,
        "max_gbit_per_second": str(upper),
        "status": "insufficient" if demand > upper else "within_this_bound",
    }


def check(architecture: Path, manifests: list[dict], nodes_per_zone: int) -> dict:
    link = link_totals(architecture, column=5, name="TRAFFIC")
    operations = exchanges(architecture.read_text())
    gateways = [
        item
        for item in manifests
        if item["kind"] == "Deployment"
        and item["metadata"]["namespace"] == "istio-ingress"
        and item["spec"]["template"]["metadata"]["labels"].get("istio") == "ingressgateway"
    ]
    balancers = [
        item
        for item in manifests
        if item["kind"] == "Service"
        and item["metadata"]["namespace"] == "istio-ingress"
        and item["spec"].get("type") == "LoadBalancer"
        and item["spec"].get("selector", {}).get("istio") == "ingressgateway"
        and any(port["port"] == 443 for port in item["spec"]["ports"])
    ]
    # Redis deployment uses one equally sized StatefulSet per zone. The
    # layout has one primary per shard and does not send reads to replicas.
    redis = [
        item["spec"]["replicas"]
        for item in manifests
        if item["kind"] == "StatefulSet"
        and item["metadata"].get("labels", {}).get("app.kubernetes.io/name") == "redis"
    ]
    if len(redis) != 3 or len(set(redis)) != 1:
        raise ValueError("expected three matching Redis StatefulSets in prod")
    pg = [
        item
        for item in manifests
        if item["kind"] == "Cluster"
        and item["apiVersion"] == "postgresql.cnpg.io/v1"
        and item["metadata"].get("labels", {}).get("memoryplanet.io/owner") == "memories"
    ]
    if len(gateways) != 1:
        raise ValueError("the public ingress must use a single gateway pool")
    gateway = gateways[0]["spec"]
    gateway_replicas = gateway["replicas"]
    if gateway_replicas % 3:
        raise ValueError("the gateway replicas must divide evenly among three zones")
    pod = gateway["template"]["spec"]
    host_anti_affinity = pod.get("affinity", {}).get("podAntiAffinity", {}).get(
        "requiredDuringSchedulingIgnoredDuringExecution", []
    )
    if not any(
        constraint["topologyKey"] == "kubernetes.io/hostname"
        and constraint["labelSelector"] == {"matchLabels": {"istio": "ingressgateway"}}
        for constraint in host_anti_affinity
    ):
        raise ValueError("each gateway must have a separate network port")
    addresses = {item["spec"].get("loadBalancerIP") for item in balancers}
    if None in addresses or len(addresses) != len(balancers):
        raise ValueError("public load balancers need distinct allocated addresses")
    if any(
        item["metadata"].get("annotations", {}).get("loadbalancer.openstack.org/flavor-id")
        != "38ea8aa2-84db-4a41-981b-d7f4e10d50ef"
        or item["spec"].get("externalTrafficPolicy") != "Local"
        for item in balancers
    ):
        raise ValueError("the capacity model needs redundant ru-6 load balancers and local endpoints")
    # The estimate includes both request and response traffic plus a reserve for uneven distribution.
    # Require the zone-loss budget even during maintenance of one endpoint/pod.
    public_gbit = link["1"] * MB_TO_GBIT * Decimal("1.25")
    # Conservatively count all GETRANGE bytes as replies, and all SET
    # bytes twice for replication to the two followers in the steady state.
    redis_gbit = (operations["27a"][1] + 2 * operations["27b"][1]) * MB_TO_GBIT * Decimal("1.25")
    # Include the entire link for each tier; a PgBouncer can be the only
    # surviving pooler for its shard during maintenance after a zone loss.
    postgres_gbit = link["12"] * MB_TO_GBIT * Decimal("1.25")
    poolers = [
        item for item in manifests
        if item["kind"] == "Pooler"
        and item["metadata"].get("labels", {}).get("memoryplanet.io/owner") == "memories"
    ]
    if {pooler["spec"]["cluster"]["name"] for pooler in poolers} != {
        item["metadata"]["name"] for item in pg
    } or len(poolers) != len(pg):
        raise ValueError("each Memories shard must have one dedicated PgBouncer group")
    for item in pg:
        if item["spec"]["affinity"]["nodeSelector"].get("memoryplanet.io/workload") != "memories-db":
            raise ValueError("Memories PostgreSQL requires its own port budget")
    for pooler in poolers:
        if pooler["spec"]["template"]["spec"]["nodeSelector"].get("memoryplanet.io/workload") != "memories-pooler":
            raise ValueError("Memories PgBouncer requires its own port budget")
    return {
        "public_balancers_after_endpoint_loss": budget(
            public_gbit, len(balancers) - 1, LOAD_BALANCER_GBIT_S
        ),
        "gateway_nodes_after_zone_and_pod_loss": budget(
            public_gbit, gateway_replicas * 2 // 3 - 1, PRIVATE_PORT_GBIT_S
        ),
        "redis_primaries_transmit": budget(redis_gbit, redis[0], UPGRADED_PORT_GBIT_S),
        "application_transmit_per_host": application_network(link, operations, manifests, nodes_per_zone),
        "memories_primaries_transmit": budget(postgres_gbit, len(pg), UPGRADED_PORT_GBIT_S),
        "memories_poolers_transmit": budget(postgres_gbit, len(poolers), UPGRADED_PORT_GBIT_S),
    }
