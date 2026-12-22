"""Reconcile declared planning assumptions, LOAD and actual Helm replicas.

This evaluates a preliminary engineering model. It is not a benchmark or a
claim that real databases, codecs or network paths sustain the selected rate.
"""

from __future__ import annotations

import re
from decimal import ROUND_CEILING, Decimal, InvalidOperation
from pathlib import Path

import yaml

from memories_sizing import request_costs
from resources import quantity


def decimal(value, name: str) -> Decimal:
    if isinstance(value, bool):
        raise ValueError(f"invalid decimal planning input: {name}")
    try:
        result = Decimal(value)
    except (InvalidOperation, TypeError, ValueError) as error:
        raise ValueError(f"invalid decimal planning input: {name}") from error
    if not result.is_finite() or result < 0:
        raise ValueError(f"planning input must be finite and nonnegative: {name}")
    return result


def document_number(value: str, label: str) -> Decimal:
    normalized = value.translate(
        str.maketrans({",": ".", " ": "", "\u00a0": "", "\u202f": ""})
    )
    return decimal(normalized, label)


def link_totals(document: Path, *, column: int, name: str) -> dict[str, Decimal]:
    text = document.read_text()
    marker = "### Суммы по связям\n"
    if marker not in text:
        raise ValueError(f"{name} totals section is missing")
    section = text.partition(marker)[2].partition("\n### ")[0]
    result = {}
    for line in section.splitlines():
        cells = [part.strip() for part in line.split("|")[1:-1]]
        if len(cells) != 6 or not cells[0].isdigit():
            continue
        key = cells[0]
        if key in result:
            raise ValueError(f"duplicate {name} link: {key}")
        result[key] = document_number(cells[column], f"{name} link {key}")
    if result.keys() != {str(number) for number in range(1, 33)}:
        raise ValueError(f"{name} must contain all 32 numbered link totals")
    return result


def load_peaks(document: Path) -> dict[str, Decimal]:
    return link_totals(document, column=3, name="LOAD")


def operation_values(
    section: str, links: set[str], *, traffic: bool = False
) -> dict[str, Decimal]:
    """Read only the requested operations from one of the two architecture tables."""
    result = {}
    for line in section.splitlines():
        cells = [part.strip() for part in line.split("|")[1:-1]]
        if not cells:
            continue
        op = cells[0]
        match = re.fullmatch(r"(\d+)[a-z]+", op)
        if not match or match[1] not in links:
            continue
        if op in result or len(cells) != (5 if traffic else 4):
            raise ValueError(f"duplicate or malformed operation: {op}")
        if traffic:
            result[op] = document_number(cells[1], op)
        else:
            # The peak column ends with the bold result of the calculation.
            values = re.findall(r"\*\*(.*?)\*\*", cells[2])
            if not values:
                raise ValueError(f"missing LOAD peak: {op}")
            result[op] = document_number(values[-1], op)
    return result


def api_costs(
    role: str, model: dict, peak: dict, size: dict, physical: dict
) -> dict[str, Decimal]:
    """Стоимость одного входного вызова, включая работу с зависимостями."""
    if role == "memories":
        return request_costs(model, peak | physical, size)

    cpu = {k: decimal(v, k) for k, v in model["cpuUs"].items()}
    if not all(cpu.values()):
        raise ValueError(f"positive CPU budgets required: {role}")
    if role == "web-bff":
        return {op: cpu["request"] + kb * cpu["perKB"] for op, kb in size.items()}
    if role == "identity":
        # 11b считает обращения к шардам, 6a — входящие пакеты статусов.
        if peak["6a"] <= 0 or physical["11b"] < peak["6a"]:
            raise ValueError("inconsistent Identity fan-out")
        cpu["6a"] += cpu.pop("perShard") * physical["11b"] / peak["6a"]
        return cpu
    if role == "discovery":
        if not 0 <= physical["14a"] <= peak["8a"] or peak["8a"] == 0:
            raise ValueError("inconsistent Discovery cache misses")
        misses = physical["14a"] / peak["8a"]
        return {"8a": cpu["hit"] * (1 - misses) + cpu["miss"] * misses}
    if role == "media":
        return cpu
    raise ValueError(f"unknown API role: {role}")


def api_capacity(
    document: Path, role: str, assumption: dict, peaks: dict, target: int
) -> tuple[Decimal, dict]:
    section = document.read_text().partition("### Суммы по связям\n")[0]
    load, _, traffic = section.partition("### TRAFFIC\n")
    load = load.rpartition("\n## ")[2]
    links = set(assumption["links"])
    peak = operation_values(load, links)
    size = operation_values(traffic, links, traffic=True)
    physical = operation_values(load, {"8", "11", "12", "14"})
    try:
        costs = api_costs(role, assumption["requestMix"], peak, size, physical)
    except KeyError as error:
        raise ValueError(f"missing {role} input: {error}") from error
    # Административные операции вне сценариев не получают условной цены.
    # При появлении нагрузки их придётся явно включить в расчёт.
    active = {op for op, rate in peak.items() if rate > 0}
    if (
        peak.keys() != size.keys()
        or not active <= costs.keys() <= peak.keys()
        or not all(size.values())
    ):
        raise ValueError(f"{role} operations must match LOAD and TRAFFIC")
    for link, weight in assumption["links"].items():
        total = sum(
            rate for op, rate in peak.items() if re.fullmatch(link + r"[a-z]+", op)
        )
        if decimal(weight, link) != 1 or abs(total - peaks[link]) > Decimal("0.01"):
            raise ValueError(f"{role} operation rates differ from link {link}")

    cpu = quantity(assumption["assumedRequests"]["cpu"])
    budget = cpu * target / 100 * 1_000_000  # CPU microseconds per second
    demand = sum(peak[op] * cost for op, cost in costs.items())
    if demand <= 0:
        raise ValueError(f"positive CPU demand required: {role}")
    average = demand / sum(peak.values())
    # Для Memories в REPLICAS нужен расчёт вплоть до запроса в секунду.
    # У остальных API округляем оценку вниз до сотен.
    step = 1 if role == "memories" else 100
    return (budget // average // step) * step, {
        "raw_capacity": str(budget / average),
        "mean_cpu_us": str(average),
        "peak_cpu_cores": str(demand / 1_000_000),
        "operations": {
            op: {
                "peak": str(peak[op]),
                "size_kb": str(size[op]),
                "cpu_us": str(cost),
                "per_replica": str(budget // cost),
            }
            for op, cost in costs.items()
        },
    }


def queue_occupancy(document: Path, queue: dict, profile: dict) -> tuple[Decimal, dict]:
    """Доля занятых исполнителей при обработке всей очереди одним подом."""
    section = document.read_text().partition("### TRAFFIC\n")[0].rpartition("\n## ")[2]
    rates = operation_values(section, {"3", "21", "23"})
    connections = int(profile["env"]["MP_DATABASE_MAX_CONNS_PER_SHARD"])
    parallel = min(3, connections)
    durations = queue["meanMs"]
    if (
        set(durations) != {"3f", "21a", "23a"}
        or parallel < 1
        or queue["parallelism"] != parallel
    ):
        raise ValueError("queue model differs from Memories worker concurrency or job types")
    busy = {}
    for op, duration in durations.items():
        seconds = decimal(duration, op) / 1000
        if not seconds or op not in rates:
            raise ValueError(f"missing job cost or LOAD input: {op}")
        busy[op] = rates[op] * seconds
    total = sum(busy.values())
    return total / parallel, {
        "parallelism": parallel,
        "busy_slots": str(total),
        "busy_slots_by_operation": {op: str(value) for op, value in busy.items()},
    }


def rounded_replicas(value: Decimal, zones: int) -> int:
    return max(
        zones, int((value / zones).to_integral_value(rounding=ROUND_CEILING)) * zones
    )


def check(root: Path) -> list[dict]:
    chart = root / "deploy/memoryplanet"
    model = yaml.safe_load((chart / "sizing.yaml").read_text())
    profiles = yaml.safe_load((chart / "values-prod.yaml").read_text())
    document = root / "docs/2-architecture.md"
    peaks = load_peaks(document)
    roles = {
        name
        for name, value in profiles.items()
        if isinstance(value, dict) and "image" in value and "replicaCount" in value
    }
    if roles != model["roles"].keys():
        raise ValueError("planning assumptions must cover every application role")
    zones = model["totalZones"]
    remaining = model["survivingZones"]
    if zones != 3 or remaining != 2:
        raise ValueError("this model covers three zones with one zone lost")
    reserve = decimal(model["protocolReserve"], "protocolReserve")
    window = decimal(model["burstWindowFraction"], "burstWindowFraction")
    if reserve < 1 or not 0 < window < 1:
        raise ValueError("invalid planning reserves or burst window")
    result = []
    for name, assumption in model["roles"].items():
        profile = profiles[name]
        scaling = profile["autoscaling"]
        rate = sum(
            (
                peaks[key] * decimal(weight, "link weight")
                for key, weight in assumption.get("links", {}).items()
            ),
            decimal(assumption.get("extraDemand", "0"), "extraDemand"),
        )
        details = {}
        if "requestMix" in assumption:
            capacity, details = api_capacity(
                document, name, assumption, peaks, scaling["cpuTarget"]
            )
        else:
            capacity = decimal(assumption["perReplica"], "perReplica")
        if rate <= 0 or capacity <= 0 or not assumption["basis"]:
            raise ValueError(
                f"positive demand and an explained planning capacity are required: {name}"
            )
        demand = rate / capacity
        if "jobQueue" in assumption:
            jobs, details["queue"] = queue_occupancy(document, assumption["jobQueue"], profile)
            demand = max(demand, jobs)
        required = rounded_replicas(demand * reserve * zones / remaining, zones)
        minimum = scaling["minReplicas"]
        maximum = scaling["maxReplicas"]
        if (
            not scaling["enabled"]
            or minimum != required
            or profile["replicaCount"] != minimum
        ):
            raise ValueError(
                f"configured minimum does not match the zone-loss calculation: {name}, need {required}"
            )
        burst = rate / window
        surviving_capacity = maximum // zones * remaining * capacity
        if (
            maximum != rounded_replicas(Decimal(minimum) / window, zones)
            or maximum // zones * remaining < demand * reserve / window
            or scaling["cpuTarget"] != 70
        ):
            raise ValueError(
                f"HPA range/CPU target differs from the planning model: {name}"
            )
        requests = profile["resources"]["requests"]
        assumed = assumption["assumedRequests"]
        if quantity(requests["cpu"]) != quantity(assumed["cpu"]) or quantity(
            requests["memory"]
        ) < quantity(assumed["memory"]):
            raise ValueError(
                f"requests differ from the planning capacity conditions: {name}"
            )
        result.append(
            {
                "role": name,
                "peak": str(rate),
                "unit": assumption["unit"],
                "per_replica": str(capacity),
                "calculated_minimum": required,
                "minimum": minimum,
                "maximum": maximum,
                "burst_peak": str(burst),
                "burst_with_reserve": str(burst * reserve),
                "maximum_capacity": str(maximum * capacity),
                "maximum_after_zone_loss": str(surviving_capacity),
                **details,
                "basis": assumption["basis"],
                "cpu_request": str(quantity(requests["cpu"])),
                "memory_request_bytes": int(quantity(requests["memory"])),
                "limits": profile["resources"]["limits"],
            }
        )
    return result
