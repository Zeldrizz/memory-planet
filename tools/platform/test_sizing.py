"""A changed demand or resource budget must invalidate stale replica arithmetic."""

import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

import yaml

from sizing import check, load_peaks, rounded_replicas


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
            "maximumReserve": "1.25",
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
