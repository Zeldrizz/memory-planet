"""Сверка опубликованных чисел с моделью нагрузки, профилем prod и размещением."""

import csv
import re
import unittest
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from monitoring import check as monitoring_budget
from sizing import check as replica_budget

ROOT = Path(__file__).resolve().parents[2]


def numbers(cell: str) -> list[Decimal]:
    normalized = cell.replace(" ", "").replace(",", ".")
    return [Decimal(x) for x in re.findall(r"\d+(?:\.\d+)?", normalized)]


class PlatformReportTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rows = defaultdict(list)
        for line in (ROOT / "docs/3-platform.md").read_text().splitlines():
            if line.startswith("| ") and line.endswith("|"):
                name, *cells = [cell.strip() for cell in line[1:-1].split("|")]
                cls.rows[name].append(cells)

    def test_peak_and_burst_tables_include_every_role(self):
        columns = (
            "burst_peak", "burst_with_reserve", "maximum",
            "maximum_capacity", "maximum_after_zone_loss",
        )
        for role in replica_budget(ROOT):
            name = role["role"]
            with self.subTest(role=name):
                peak, burst = self.rows[f"`{name}`"]
                self.assertEqual(numbers(peak[0])[0], Decimal(role["peak"]))
                self.assertEqual(numbers(peak[2])[0], Decimal(role["per_replica"]))
                self.assertEqual(numbers(peak[3]), [role["minimum"], role["maximum"]])
                self.assertEqual(
                    [numbers(cell)[0] for cell in burst],
                    [Decimal(role[key]) for key in columns],
                )

    def test_prometheus_uses_all_nodes_and_maximum_replicas(self):
        model = monitoring_budget(ROOT)
        for label, key in (
            ("Активные ряды", "series_per_ha_replica"),
            ("Входящие измерения", "samples_per_second"),
            ("CPU", "required_cpu"),
        ):
            with self.subTest(label=label):
                self.assertEqual(numbers(self.rows[label][0][-1])[0], round(Decimal(model[key]), 2))

    def test_published_placement_matches_nodes_and_requests(self):
        path = ROOT / "docs/calculations/node-placement-prod.csv"
        scenarios = defaultdict(list)
        with path.open(newline="") as file:
            for node in csv.DictReader(file):
                scenarios[node["mode"]].append(node)
        self.assertEqual(set(scenarios), {"normal", "loss-ru-6a", "loss-ru-6b", "loss-ru-6c"})
        for mode, nodes in scenarios.items():
            with self.subTest(mode=mode):
                count, used, free = self.rows[mode][0]
                self.assertEqual(int(count), len(nodes))
                for index, (resource, unit, scale) in enumerate((
                    ("cpu", "m", 1000), ("ram", "MiB", 1024), ("scratch", "MiB", 1024),
                )):
                    demand = sum(int(n[f"{resource}_used_{unit}"]) for n in nodes)
                    budget = sum(int(n[f"{resource}_budget_{unit}"]) for n in nodes)
                    self.assertEqual(numbers(used)[index], round(Decimal(demand) / scale, 2))
                    self.assertEqual(numbers(free)[index], round(Decimal(budget - demand) / scale, 2))
        totals = self.rows["**Всего**"][0][-3:]
        self.assertEqual([numbers(cell)[0] for cell in totals], numbers(self.rows["normal"][0][1]))
