#!/usr/bin/env python3
"""Export a checked placement as one reproducible CSV row per node and mode."""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path


RESOURCE_KEYS = ("cpu_m", "memory_mib", "ephemeral_mib")


def export(capacity: dict, destination: Path) -> int:
    rows = []
    for mode, scenario in capacity["scenarios"].items():
        totals = dict.fromkeys(RESOURCE_KEYS, 0)
        for node in scenario["nodes"]:
            for key in RESOURCE_KEYS:
                used, available = node["used"][key], node["capacity"][key]
                if not 0 <= used <= available:
                    raise ValueError(
                        f"node exceeds its planning budget: {node['name']}"
                    )
                totals[key] += used
            rows.append(
                {
                    "mode": mode,
                    "node": node["name"],
                    "zone": node["zone"],
                    "pool": node["pool"],
                    "cpu_used_m": node["used"]["cpu_m"],
                    "cpu_budget_m": node["capacity"]["cpu_m"],
                    "ram_used_MiB": node["used"]["memory_mib"],
                    "ram_budget_MiB": node["capacity"]["memory_mib"],
                    "scratch_used_MiB": node["used"]["ephemeral_mib"],
                    "scratch_budget_MiB": node["capacity"]["ephemeral_mib"],
                    "pod_count": sum(
                        count
                        for key, count in node["pods"].items()
                        if not key.startswith("reserve/")
                    ),
                    "capacity_reservations": "; ".join(
                        f"{key}={count}"
                        for key, count in sorted(node["pods"].items())
                        if key.startswith("reserve/")
                    ),
                    "placement": "; ".join(
                        f"{name}={count}"
                        for name, count in sorted(node["pods"].items())
                        if not name.startswith("reserve/")
                    ),
                }
            )
        if totals != scenario["requests"]:
            raise ValueError(f"per-node and aggregate resource budgets differ: {mode}")
    if not rows:
        raise ValueError("placement contains no nodes")
    destination.parent.mkdir(parents=True, exist_ok=True)
    with destination.open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return len(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capacity", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    count = export(json.loads(args.capacity.read_text()), args.output)
    print(f"Exported {count} checked node placements to {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
