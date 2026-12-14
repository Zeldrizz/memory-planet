"""CPU/memory accounting using Kubernetes requests, including native sidecars."""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import ROUND_CEILING, Decimal


@dataclass(frozen=True)
class Resources:
    cpu_m: int = 0
    memory_mib: int = 0
    ephemeral_mib: int = 0

    def __add__(self, other: Resources) -> Resources:
        return Resources(
            self.cpu_m + other.cpu_m,
            self.memory_mib + other.memory_mib,
            self.ephemeral_mib + other.ephemeral_mib,
        )

    def __sub__(self, other: Resources) -> Resources:
        return Resources(
            self.cpu_m - other.cpu_m,
            self.memory_mib - other.memory_mib,
            self.ephemeral_mib - other.ephemeral_mib,
        )

    def __mul__(self, count: int) -> Resources:
        return Resources(
            self.cpu_m * count, self.memory_mib * count, self.ephemeral_mib * count
        )

    def fits(self, available: Resources) -> bool:
        return (
            self.cpu_m <= available.cpu_m
            and self.memory_mib <= available.memory_mib
            and self.ephemeral_mib <= available.ephemeral_mib
        )

    def maximum(self, other: Resources) -> Resources:
        return Resources(
            max(self.cpu_m, other.cpu_m),
            max(self.memory_mib, other.memory_mib),
            max(self.ephemeral_mib, other.ephemeral_mib),
        )

    def json(self) -> dict:
        return {
            "cpu_m": self.cpu_m,
            "memory_mib": self.memory_mib,
            "ephemeral_mib": self.ephemeral_mib,
        }


def quantity(value: str | int | float) -> Decimal:
    match = re.fullmatch(
        r"([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)([a-zA-Z]*)", str(value)
    )
    if match is None:
        raise ValueError(f"unsupported Kubernetes quantity: {value}")
    suffix = match[2]
    powers = {
        "": 0,
        "n": -9,
        "u": -6,
        "m": -3,
        "k": 3,
        "K": 3,
        "M": 6,
        "G": 9,
        "T": 12,
        "P": 15,
        "E": 18,
    }
    if suffix in powers:
        multiplier = Decimal(10) ** powers[suffix]
    elif suffix in ("Ki", "Mi", "Gi", "Ti", "Pi", "Ei"):
        multiplier = Decimal(1024) ** ("KMGTPE".index(suffix[0]) + 1)
    else:
        raise ValueError(f"unsupported Kubernetes suffix: {suffix}")
    result = Decimal(match[1]) * multiplier
    if result < 0:
        raise ValueError("negative resource quantity")
    return result


def requested(resources: dict, *, required: bool = True) -> Resources:
    values = resources.get("requests", {})
    if required and not {"cpu", "memory"} <= values.keys():
        raise ValueError(
            "every counted container needs explicit CPU and memory requests"
        )

    for key, limit in resources.get("limits", {}).items():
        if key in values and quantity(values[key]) > quantity(limit):
            raise ValueError(f"request exceeds limit: {key}")

    def rounded(key: str, multiplier: Decimal) -> int:
        return int(
            (quantity(values.get(key, 0)) * multiplier).to_integral_value(
                rounding=ROUND_CEILING
            )
        )

    return Resources(
        rounded("cpu", Decimal(1000)),
        rounded("memory", Decimal(1) / 1024**2),
        rounded("ephemeral-storage", Decimal(1) / 1024**2),
    )


def pod_requests(spec: dict, annotations: dict | None = None) -> Resources:
    """Use max(startup phases, steady containers + restartable init sidecars)."""
    if spec.get("resources"):
        raise ValueError("Pod-level resource budgets require explicit accounting")
    steady = Resources()
    for container in spec.get("containers", []):
        steady += requested(container.get("resources", {}))
    sidecars = Resources()
    startup = Resources()
    for container in spec.get("initContainers", []):
        resource = requested(container.get("resources", {}))
        if container.get("restartPolicy") == "Always":
            sidecars += resource
            startup = startup.maximum(sidecars)
        else:
            startup = startup.maximum(sidecars + resource)
    result = (steady + sidecars).maximum(startup)
    annotations = annotations or {}
    names = {
        c["name"] for c in spec.get("containers", []) + spec.get("initContainers", [])
    }
    if (
        str(annotations.get("sidecar.istio.io/inject", "false")).lower() == "true"
        and "istio-proxy" not in names
    ):
        result += requested(
            {
                "requests": {
                    "cpu": annotations["sidecar.istio.io/proxyCPU"],
                    "memory": annotations["sidecar.istio.io/proxyMemory"],
                }
            }
        )
    return result + requested({"requests": spec.get("overhead", {})}, required=False)


def planning_allocatable(
    cpus: int, memory_mib: int, boot_disk_gb: int = 100
) -> Resources:
    """Conservative budget, not an observed node Allocatable value.

    Selectel's published kube/system reservation plus 100 MiB eviction is an
    upper estimate for its documented 100 MB. The node-agent reserve raises
    total reservation to at least 6.25% CPU and 9.375% RAM, with at least
    256 MiB beyond the provider reservation. Available CPU and RAM are
    rounded down to 500m and 1 GiB respectively. The OS, images, logs and
    eviction reserve use 40% of the decimal-GB boot disk.
    The remaining 60% is a planning allowance for ephemeral-storage requests.
    """
    cpu_reserved = (
        min(cpus, 1) * Decimal("0.06")
        + min(max(cpus - 1, 0), 1) * Decimal("0.01")
        + min(max(cpus - 2, 0), 2) * Decimal("0.005")
        + max(cpus - 4, 0) * Decimal("0.0025")
    ) * 1000
    if memory_mib < 1024:
        memory_reserved = Decimal(255)
    else:
        remaining = Decimal(memory_mib)
        memory_reserved = Decimal(0)
        for band, fraction in (
            (4096, ".25"),
            (4096, ".20"),
            (8192, ".10"),
            (114688, ".06"),
        ):
            part = min(remaining, band)
            memory_reserved += part * Decimal(fraction)
            remaining -= part
        memory_reserved += remaining * Decimal(".02")
    cpu = min(
        Decimal(cpus * 1000) - cpu_reserved, Decimal(cpus * 1000) * Decimal(".9375")
    )
    memory = min(
        Decimal(memory_mib) - memory_reserved - 100 - 256,
        Decimal(memory_mib) * Decimal(".90625"),
    )
    ephemeral_gib = boot_disk_gb * 1000**3 * 60 // (100 * 1024**3)
    return Resources(
        max(0, int(cpu // 500) * 500),
        max(0, int(memory // 1024) * 1024),
        max(0, ephemeral_gib * 1024),
    )
