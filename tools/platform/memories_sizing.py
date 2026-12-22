"""CPU demand of the Memories request mix. All rates come from LOAD."""

from decimal import Decimal
from math import ceil


def request_costs(model: dict, peak: dict, size: dict) -> dict[str, Decimal]:
    """Combine client-side SQL work, bounded merges and API payload costs."""
    shares = {n: Decimal(p) for n, p in model["shardShares"].items()}
    parallel = model["parallelBatches"]
    if (
        sum(shares.values()) != 1
        or any(n < 1 or p < 0 for n, p in shares.items())
        or min(parallel, model["listRowsPerBatch"], model["projectionRows"]) < 1
    ):
        raise ValueError("invalid Memories shard distribution or batch bounds")
    shards = sum(n * p for n, p in shares.items())
    waves = sum(ceil(n / parallel) * p for n, p in shares.items())
    single = shares.get(1, Decimal(0))
    pages = peak["3b"] + peak["3i"]
    # Check the physical calls too. LOAD rounds each rate to two decimal places.
    physical = {
        "8a": peak["3a"] * single,
        "12m": peak["3a"] * single,
        "12n": pages * shards,
        "12o": peak["3a"] * shards,
        "12q": (peak["3a"] + pages) * (1 - single),
    }
    for op, rate in physical.items():
        if abs(peak[op] - rate) > Decimal("0.02"):
            raise ValueError(f"Memories fan-out differs from LOAD: {op}")

    cpu = {key: Decimal(value) for key, value in model["cpuUs"].items()}
    if any(not value.is_finite() or value <= 0 for value in cpu.values()):
        raise ValueError("Memories CPU budgets must be finite and positive")
    batch = cpu["sqlBatch"]
    owners = (1 - single) * batch
    page = (
        owners
        + shards * (batch + model["listRowsPerBatch"] * cpu["row"])
        + waves * cpu["listWave"]
    )
    work = {
        "3a": owners + shards * batch + single * (batch + cpu["discovery"]),
        "3b": page,
        "3i": page,
        "3c": batch,
        "3d": batch + cpu["mutation"],
        "3e": batch + cpu["mutation"],
        "3f": batch + cpu["mutation"],
        "3g": batch + cpu["mutation"],
        "3h": batch,
        "10a": batch,
        "10b": batch,
        "32a": batch + model["projectionRows"] * cpu["row"],
    }
    return {
        op: cpu["request"] + size[op] * cpu["perKB"] + cost
        for op, cost in work.items()
    }
