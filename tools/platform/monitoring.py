"""Plan an unsharded HA Prometheus pair from explicit cardinality envelopes.

This is an author estimate, not a benchmark. Collector families are lazy, so
Cartesian label envelopes deliberately exceed normal traffic. Deployment must
compare these estimates with real head series, WAL and query memory.
"""

from __future__ import annotations

import json
import re
from decimal import Decimal, ROUND_CEILING
from pathlib import Path

import yaml

from config import variables
from resources import quantity, requested
from sizing import decimal

GIB = 1024**3
HTTP_ROLES = frozenset(
    {
        "web-bff",
        "identity",
        "memories",
        "media",
        "discovery",
        "archives",
        "privacy-journal",
    }
)


def positive(value, name: str) -> Decimal:
    result = decimal(value, name)
    if result <= 0:
        raise ValueError(f"positive monitoring input required: {name}")
    return result


def estimate(
    model: dict, profiles: dict, owners: dict, node_count: int, gateway: dict
) -> dict:
    numbers = {
        name: positive(value, name)
        for name, value in model.items()
        if name not in {"routeMethodPairs", "preparedOwners"}
    }
    if (
        numbers["memoryChurnFactor"] < 1
        or numbers["blockReserveFactor"] < 1
        or numbers["cpuReserveFactor"] < 1
    ):
        raise ValueError("monitoring reserves cannot shrink the calculated budget")
    pairs = model["routeMethodPairs"]
    if pairs.keys() != HTTP_ROLES:
        raise ValueError("route envelopes must cover all seven HTTP roles")
    prepared = set(model["preparedOwners"])
    if prepared != {"memories"}:
        raise ValueError("prepared metrics must match the actual social 2PC owner")
    rows = []
    for name, profile in profiles.items():
        if not isinstance(profile, dict) or "image" not in profile or "replicaCount" not in profile:
            continue
        owner = name.split("-", 1)[0]
        shards = int(owners.get(owner, {}).get("shards", 0))
        sql_series = 0
        if shards:
            sql_series = (
                shards * numbers["shardBaseSeries"] + numbers["routerGlobalSeries"]
            )
            if owner in prepared:
                sql_series += shards * numbers["preparedSeriesPerShard"]
        http = (
            positive(pairs[name], name)
            * (numbers["statusValuesPerRoute"] + numbers["httpHistogramSeries"])
            if name in pairs
            else 0
        )
        per_process = int(sql_series + http + numbers["otherSeriesPerProcess"])
        # В REQUESTS есть запас на обновление каждой роли и ещё один под Web BFF.
        replicas = profile["autoscaling"]["maxReplicas"] + 1 + (name == "web-bff")
        rows.append(
            {
                "role": name,
                "replicas_with_surge": replicas,
                "shards": shards,
                "series_per_process": per_process,
                "series": replicas * per_process,
            }
        )
    if {row["role"] for row in rows if row["role"] in pairs} != HTTP_ROLES:
        raise ValueError("missing HTTP application roles")
    database_instances = sum(int(owner["shards"]) for owner in owners.values()) * 3
    if gateway["autoscaling"]["enabled"]:
        raise ValueError("gateway sizing requires a fixed replica count in prod")
    surge = gateway["strategy"]["rollingUpdate"]["maxSurge"]
    if type(surge) is not int or surge < 0:
        raise ValueError("gateway maxSurge must be a non-negative pod count")
    gateway_pods = gateway["replicaCount"] + surge
    sidecars = sum(row["replicas_with_surge"] for row in rows)
    proxy_series = int(
        gateway_pods * numbers["seriesPerGateway"] + sidecars * numbers["seriesPerSidecar"]
    )
    infrastructure = int(
        node_count * numbers["seriesPerNode"]
        + database_instances * numbers["seriesPerPostgresInstance"]
        + numbers["otherPlatformSeries"]
        + proxy_series
    )
    series = sum(row["series"] for row in rows) + infrastructure
    samples = Decimal(series) / numbers["scrapeIntervalSeconds"]
    blocks = (
        samples
        * numbers["retentionDays"]
        * 86400
        * numbers["blockBytesPerSample"]
        * numbers["blockReserveFactor"]
    )
    wal = samples * numbers["walWindowHours"] * 3600 * numbers["walBytesPerSample"]
    ram = (
        Decimal(series) * numbers["headBytesPerSeries"] * numbers["memoryChurnFactor"]
        + numbers["queryReserveGiB"] * GIB
    )
    cpu = samples * numbers["cpuReserveFactor"] / numbers["samplesPerCPUSecond"]
    return {
        "roles": rows,
        "proxy_series": proxy_series,
        "infrastructure_series": infrastructure,
        "series_per_ha_replica": series,
        "samples_per_second": str(samples),
        "required_memory_bytes": int(ram.to_integral_value(rounding=ROUND_CEILING)),
        "required_cpu": str(cpu),
        "block_bytes_with_reserve": int(
            blocks.to_integral_value(rounding=ROUND_CEILING)
        ),
        "wal_bytes": int(wal.to_integral_value(rounding=ROUND_CEILING)),
        "required_disk_bytes": int(
            (blocks + wal + numbers["headDiskGiB"] * GIB).to_integral_value(
                rounding=ROUND_CEILING
            )
        ),
    }


def collector_shape(root: Path) -> dict:
    metrics = (root / "pkg/platform/shards/metrics.go").read_text()
    transaction = metrics.partition("func (m *routerMetrics) observe(")[2].partition(
        "func "
    )[0]
    prepared = metrics.partition("func (m *routerMetrics) observePrepared(")[
        2
    ].partition("func ")[0]

    def outcomes(text: str) -> set[str]:
        return set(re.findall(r'outcome\s*(?::=|=)\s*"([a-z_]+)"', text))

    bucket_lists = re.findall(r"Buckets:\s*\[\]float64\{([^}]+)\}", metrics)
    if len(bucket_lists) != 2 or not outcomes(transaction) or not outcomes(prepared):
        raise ValueError("unsupported shard collector shape")
    histogram = [len(bucket.split(",")) + 3 for bucket in bucket_lists]
    phases_source = (root / "pkg/platform/shards/prepared.go").read_text()
    phases = set(re.findall(r'withParticipant\(ctx, p, "([a-z]+)"', phases_source))
    phases |= set(re.findall(r'PreparedDecision\s*=\s*"([A-Z]+)"', phases_source))
    if not phases:
        raise ValueError("prepared phase vocabulary is missing")
    http_histograms = []
    for path in (
        "pkg/platform/telemetry/metrics.go",
        "services/web-bff/internal/transport/metrics.go",
    ):
        bucket = re.search(
            r"Buckets:\s*\[\]float64\{([^}]+)\}", (root / path).read_text()
        )
        if bucket is None:
            raise ValueError("HTTP duration histogram is missing")
        http_histograms.append(len(bucket[1].split(",")) + 3)
    return {
        "shardBaseSeries": len(outcomes(transaction)) + histogram[1] + 5,
        "preparedSeriesPerShard": (len(outcomes(prepared)) + histogram[0])
        * len(phases),
        "httpHistogramSeries": max(http_histograms),
    }


def check(root: Path) -> dict:
    model = yaml.safe_load((root / "infra/platform/monitoring-sizing.yaml").read_text())
    profiles = yaml.safe_load(
        (root / "deploy/memoryplanet/values-prod.yaml").read_text()
    )
    data = yaml.safe_load((root / "deploy/charts/data/values-prod.yaml").read_text())
    cloud = variables(root / "infra/terraform", "prod")
    nodes = sum(
        group["nodes_per_zone"] for group in cloud["node_groups"].values()
    ) * len(cloud["zones"])
    for role, ceiling in model["routeMethodPairs"].items():
        patterns = {
            pattern
            for path in (root / "services" / role / "internal/transport").glob("*.go")
            if not path.name.endswith("_test.go")
            for pattern in re.findall(
                r'"((?:GET|HEAD|POST|PUT|PATCH|DELETE|OPTIONS) /[^"\n]*)"',
                path.read_text(),
            )
        }
        if role == "web-bff":
            routes = json.loads(
                (root / "services/web-bff/internal/transport/routes.json").read_text()
            )
            patterns |= {route["method"] + " " + route["path"] for route in routes}
        known_pairs = len(patterns) + sum(p.startswith("GET ") for p in patterns) + 8
        # The ceiling includes concatenated routes and future growth. This
        # lexical guard catches growth; it is not claimed to parse arbitrary Go.
        if positive(ceiling, role) < known_pairs:
            raise ValueError(f"HTTP route growth exceeds the planning envelope: {role}")
    for name, actual in collector_shape(root).items():
        if positive(model[name], name) < actual:
            raise ValueError(f"collector growth exceeds the planning shape: {name}")
    gateway = yaml.safe_load((root / "infra/platform/gateway-values-prod.yaml").read_text())
    result = estimate(model, profiles, data["postgresql"]["owners"], nodes, gateway)
    values = yaml.safe_load(
        (root / "infra/platform/monitoring-values-prod.yaml").read_text()
    )
    return validate_prometheus(model, result, values["prometheus"]["prometheusSpec"])


def validate_prometheus(model: dict, result: dict, spec: dict) -> dict:
    if (
        spec.get("replicas") != 2
        or spec.get("shards", 1) != 1
        or spec.get("podAntiAffinity") != "hard"
        or spec.get("podAntiAffinityTopologyKey") != "topology.kubernetes.io/zone"
    ):
        raise ValueError(
            "one HA pair must occupy distinct failure zones; HA is not sharding"
        )
    if (
        spec["retention"] != f"{model['retentionDays']}d"
        or spec.get("scrapeInterval") != f"{model['scrapeIntervalSeconds']}s"
    ):
        raise ValueError("retention or sampling differs from the storage calculation")
    resources = requested(spec["resources"])
    if resources.memory_mib * 1024**2 < result["required_memory_bytes"] or Decimal(
        resources.cpu_m
    ) / 1000 < Decimal(result["required_cpu"]):
        raise ValueError("Prometheus memory or CPU is below its preliminary envelope")
    volume = spec["storageSpec"]["volumeClaimTemplate"]["spec"]["resources"][
        "requests"
    ]["storage"]
    disk = int(quantity(volume))
    retention_size = re.fullmatch(r"([0-9]+)(GB|TB)", spec.get("retentionSize", ""))
    if retention_size is None:
        raise ValueError("an explicit binary-unit Prometheus retentionSize is required")
    size = int(retention_size[1]) * 1024 ** (3 if retention_size[2] == "GB" else 4)
    if (
        disk < result["required_disk_bytes"]
        or size < result["required_disk_bytes"]
        or size > disk * Decimal("0.8")
    ):
        raise ValueError(
            "Prometheus PVC/retentionSize does not cover blocks, WAL, head and free space"
        )
    result.update(
        configured_replicas=2,
        configured_shards=1,
        configured_cpu_m=resources.cpu_m,
        configured_memory_bytes=resources.memory_mib * 1024**2,
        configured_disk_bytes=disk,
        configured_retention_size_bytes=size,
    )
    return result
