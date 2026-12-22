"""A changed demand or resource budget must invalidate stale replica arithmetic."""

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

import yaml

from sizing import check, load_peaks, memories_capacity, rounded_replicas


class ReplicaSizingTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.chart = self.root / "deploy/memoryplanet"
        self.chart.mkdir(parents=True)
        (self.root / "docs").mkdir()
        lines = ["### Суммы по связям\n"]
        for number in range(1, 33):
            lines.append(f"| {number} | client → api | 30,00 | 100,00 | 0,00 | 0,00 |")
        (self.root / "docs/2-architecture.md").write_text("\n".join(lines))
        self.profiles = {
            "api": {
                "image": {"repository": "example/api"},
                "replicaCount": 3,
                "autoscaling": {
                    "enabled": True,
                    "minReplicas": 3,
                    "maxReplicas": 6,
                    "cpuTarget": 70,
                },
                "resources": {
                    "requests": {"cpu": "1", "memory": "512Mi"},
                    "limits": {"cpu": "2", "memory": "1Gi"},
                },
            }
        }
        self.model = {
            "protocolReserve": "1.10",
            "burstWindowFraction": "0.80",
            "totalZones": 3,
            "survivingZones": 2,
            "roles": {
                "api": {
                    "links": {"1": "1"},
                    "perReplica": "100",
                    "unit": "requests/s",
                    "basis": "engineering budget",
                    "assumedRequests": {"cpu": "1", "memory": "512Mi"},
                }
            },
        }

    def write(self):
        (self.chart / "values-prod.yaml").write_text(yaml.safe_dump(self.profiles))
        (self.chart / "sizing.yaml").write_text(yaml.safe_dump(self.model))

    def test_exact_zone_rounding_and_full_load_table(self):
        self.write()
        (row,) = check(self.root)
        self.assertEqual(
            (row["peak"], row["calculated_minimum"], row["maximum"]), ("100.00", 3, 6)
        )
        self.assertEqual(rounded_replicas(Decimal("3.00000000001"), 3), 6)
        self.assertEqual(len(load_peaks(self.root / "docs/2-architecture.md")), 32)

    def test_incomplete_load_table_is_not_a_zero_demand(self):
        path = self.root / "docs/2-architecture.md"
        path.write_text(path.read_text().replace("| 32 |", "| 33 |"))
        with self.assertRaisesRegex(ValueError, "32 numbered"):
            load_peaks(path)
        path.write_text("# Missing load table\n")
        with self.assertRaisesRegex(ValueError, "section is missing"):
            load_peaks(path)

    def test_nonfinite_inputs_do_not_turn_into_valid_capacity(self):
        for value in ("NaN", "Infinity", "-1", "not-a-number"):
            with self.subTest(value=value):
                self.model["roles"]["api"]["perReplica"] = value
                self.write()
                with self.assertRaises(ValueError):
                    check(self.root)

    def test_more_work_does_not_keep_an_old_smaller_hpa(self):
        self.model["roles"]["api"]["links"]["1"] = "4"
        self.write()
        with self.assertRaisesRegex(ValueError, "zone-loss"):
            check(self.root)

    def test_lower_requests_require_a_new_capacity_estimate(self):
        self.profiles["api"]["resources"]["requests"]["cpu"] = "500m"
        self.write()
        with self.assertRaisesRegex(ValueError, "capacity conditions"):
            check(self.root)

    def test_negative_reserve_and_missing_role_cannot_hide_work(self):
        self.model["protocolReserve"] = "0.9"
        self.write()
        with self.assertRaisesRegex(ValueError, "reserves"):
            check(self.root)
        self.model["protocolReserve"] = "1.1"
        self.model["roles"] = {}
        self.write()
        with self.assertRaisesRegex(ValueError, "every application role"):
            check(self.root)

    def test_maximum_covers_the_shorter_window_after_zone_loss(self):
        self.profiles["api"]["autoscaling"]["maxReplicas"] = 3
        self.write()
        with self.assertRaisesRegex(ValueError, "HPA range"):
            check(self.root)

    def test_invalid_burst_window(self):
        for window in ("0", "1", "1.2"):
            with self.subTest(window=window):
                self.model["burstWindowFraction"] = window
                self.write()
                with self.assertRaisesRegex(ValueError, "burst window"):
                    check(self.root)


class MemoriesMixTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(__file__).resolve().parents[2]
        self.chart = self.root / "deploy/memoryplanet"
        self.doc = self.root / "docs/2-architecture.md"

    def test_load_weighted_cpu_and_zone_capacity(self):
        rows = {r["role"]: r for r in check(self.root)}
        memories = rows["memories"]
        ops = memories["operations"]
        self.assertEqual(len(ops), 12)
        self.assertEqual(Decimal(ops["3a"]["cpu_us"]), 900)
        self.assertEqual(Decimal(ops["3b"]["cpu_us"]), Decimal("1526.7"))
        self.assertEqual(ops["3b"]["cpu_us"], ops["3i"]["cpu_us"])
        self.assertEqual(Decimal(ops["3c"]["cpu_us"]), 340)
        self.assertEqual(Decimal(memories["peak_cpu_cores"]), Decimal("160.012349569"))
        self.assertEqual((memories["per_replica"], memories["minimum"]), ("769", 378))
        self.assertEqual(rows["web-bff"]["maximum_capacity"], "363000")
        for row in rows.values():
            self.assertGreaterEqual(
                Decimal(row["maximum_after_zone_loss"]),
                Decimal(row["peak"]) * Decimal("1.375"),
                row["role"],
            )

    def test_larger_cards_lower_capacity_and_inconsistent_sql_is_rejected(self):
        model = yaml.safe_load((self.chart / "sizing.yaml").read_text())
        role = model["roles"]["memories"]
        peaks = load_peaks(self.doc)
        with tempfile.TemporaryDirectory() as tmp:
            doc = Path(tmp) / self.doc.name
            text = self.doc.read_text()
            doc.write_text(text.replace("| 3c | 48,00 |", "| 3c | 128,00 |"))
            capacity, _ = memories_capacity(doc, role, peaks, 70)
            self.assertLess(capacity, 769)
            doc.write_text(text.replace("| 12n |", "| missing |"))
            with self.assertRaisesRegex(ValueError, "12n"):
                memories_capacity(doc, role, peaks, 70)
            role["requestMix"]["shardShares"] = {1: "1"}
            with self.assertRaisesRegex(ValueError, "fan-out"):
                memories_capacity(self.doc, role, peaks, 70)
