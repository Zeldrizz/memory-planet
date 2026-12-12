"""Reconcile declared planning assumptions, LOAD and actual Helm replicas.

This evaluates a preliminary engineering model. It is not a benchmark or a
claim that real databases, codecs or network paths sustain the selected rate.
"""

from __future__ import annotations

from decimal import ROUND_CEILING, Decimal, InvalidOperation
from pathlib import Path

import yaml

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


def rounded_replicas(value: Decimal, zones: int) -> int:
    return max(
        zones, int((value / zones).to_integral_value(rounding=ROUND_CEILING)) * zones
    )


def check(root: Path) -> list[dict]:
    chart = root / "deploy/memoryplanet"
    model = yaml.safe_load((chart / "sizing.yaml").read_text())
    profiles = yaml.safe_load((chart / "values-prod.yaml").read_text())
    peaks = load_peaks(root / "docs/2-architecture.md")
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
    if (
        decimal(model["protocolReserve"], "protocolReserve") < 1
        or decimal(model["maximumReserve"], "maximumReserve") < 1
    ):
        raise ValueError("planning reserves cannot reduce the required capacity")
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
        capacity = decimal(assumption["perReplica"], "perReplica")
        if rate <= 0 or capacity <= 0 or not assumption["basis"]:
            raise ValueError(
                f"positive demand and an explained planning capacity are required: {name}"
            )
        required = rounded_replicas(
            rate
            * decimal(model["protocolReserve"], "protocolReserve")
            * zones
            / remaining
            / capacity,
            zones,
        )
        minimum = scaling["minReplicas"]
        maximum = scaling["maxReplicas"]
        selected = assumption.get("selectedMinimum", required)
        if (
            not scaling["enabled"]
            or minimum != selected
            or minimum < required
            or profile["replicaCount"] != minimum
        ):
            raise ValueError(
                f"configured minimum does not match the zone-loss calculation: {name}, need {required}, selected {selected}"
            )
        expected_maximum = rounded_replicas(
            Decimal(minimum) * decimal(model["maximumReserve"], "maximumReserve"), zones
        )
        if maximum != expected_maximum or scaling["cpuTarget"] != 70:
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
                "basis": assumption["basis"],
                "cpu_request": str(quantity(requests["cpu"])),
                "memory_request_bytes": int(quantity(requests["memory"])),
                "limits": profile["resources"]["limits"],
            }
        )
    return result
