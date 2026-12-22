"""Storage, HA and label envelopes must survive changed replica counts."""

import copy
import unittest
from pathlib import Path

import yaml

from monitoring import collector_shape, estimate, positive, validate_prometheus

ROOT = Path(__file__).resolve().parents[2]


class MonitoringBudgetTest(unittest.TestCase):
    def setUp(self):
        self.model = yaml.safe_load(
            (ROOT / "infra/platform/monitoring-sizing.yaml").read_text()
        )
        self.profiles = yaml.safe_load(
            (ROOT / "deploy/memoryplanet/values-prod.yaml").read_text()
        )
        self.owners = yaml.safe_load(
            (ROOT / "deploy/charts/data/values-prod.yaml").read_text()
        )["postgresql"]["owners"]

        self.gateway = yaml.safe_load(
            (ROOT / "infra/platform/gateway-values-prod.yaml").read_text()
        )

    def estimate(self):
        return estimate(self.model, self.profiles, self.owners, 984, self.gateway)

    def test_proxy_budget_includes_rollout_and_tracks_replica_counts(self):
        before = self.estimate()
        maxima = [
            role["autoscaling"]["maxReplicas"]
            for role in self.profiles.values()
            if isinstance(role, dict) and "autoscaling" in role
        ]
        self.assertEqual(len(maxima), 14)
        # По одному поду на обновление каждой роли и один на канарейку Web BFF.
        sidecars = sum(maxima) + len(maxima) + 1
        gateways = (
            self.gateway["replicaCount"]
            + self.gateway["strategy"]["rollingUpdate"]["maxSurge"]
        )
        self.assertEqual(before["proxy_series"], sidecars * 160 + gateways * 963)
        self.gateway["strategy"]["rollingUpdate"]["maxSurge"] += 1
        self.profiles["media"]["autoscaling"]["maxReplicas"] += 2
        after = self.estimate()
        self.assertEqual(after["proxy_series"] - before["proxy_series"], 963 + 2 * 160)
        self.assertEqual(
            after["infrastructure_series"] - before["infrastructure_series"], 963 + 2 * 160
        )

    def test_unsupported_gateway_sizing_is_rejected(self):
        self.gateway["strategy"]["rollingUpdate"]["maxSurge"] = "10%"
        with self.assertRaisesRegex(ValueError, "maxSurge"):
            self.estimate()
        self.gateway["autoscaling"]["enabled"] = True
        with self.assertRaisesRegex(ValueError, "fixed replica"):
            self.estimate()

    def test_histograms_and_prepared_phases_are_separate_series(self):
        rows = {r["role"]: r for r in self.estimate()["roles"]}
        self.assertEqual(
            rows["identity-worker"]["series_per_process"], 64 * 23 + 4 + 1500
        )
        self.assertEqual(
            rows["memories-worker"]["series_per_process"], 64 * (23 + 84) + 4 + 1500
        )
        self.assertEqual(rows["web-bff"]["replicas_with_surge"], 167)

    def test_more_replicas_increase_every_ingestion_budget(self):
        before = self.estimate()
        self.profiles["memories"]["autoscaling"]["maxReplicas"] += 100
        after = self.estimate()
        for name in (
            "series_per_ha_replica",
            "required_memory_bytes",
            "required_disk_bytes",
        ):
            self.assertGreater(after[name], before[name])

    def test_longer_retention_changes_blocks_but_not_head_or_wal(self):
        before = self.estimate()
        self.model["retentionDays"] = 14
        after = self.estimate()
        self.assertEqual(
            after["block_bytes_with_reserve"], 2 * before["block_bytes_with_reserve"]
        )
        self.assertEqual(
            after["required_memory_bytes"], before["required_memory_bytes"]
        )
        self.assertEqual(after["wal_bytes"], before["wal_bytes"])

    def test_ha_copy_is_not_a_divisor_of_series(self):
        result = self.estimate()
        self.assertEqual(
            result["series_per_ha_replica"],
            sum(row["series"] for row in result["roles"])
            + result["infrastructure_series"],
        )
        self.assertGreater(
            result["required_disk_bytes"], result["block_bytes_with_reserve"]
        )

    def test_missing_role_or_new_prepared_owner_requires_a_new_model(self):
        model = copy.deepcopy(self.model)
        self.model["routeMethodPairs"].pop("identity")
        with self.assertRaisesRegex(ValueError, "seven HTTP"):
            self.estimate()
        self.model = model
        self.model["preparedOwners"].append("identity")
        with self.assertRaisesRegex(ValueError, "2PC owner"):
            self.estimate()

    def test_actual_collector_shape_matches_the_finite_vocabularies(self):
        self.assertEqual(
            collector_shape(ROOT),
            {
                "shardBaseSeries": 23,
                "preparedSeriesPerShard": 84,
                "httpHistogramSeries": 14,
            },
        )

    def test_resource_shortage_and_misleading_ha_are_rejected(self):
        original = yaml.safe_load(
            (ROOT / "infra/platform/monitoring-values-prod.yaml").read_text()
        )["prometheus"]["prometheusSpec"]
        cases = [
            (
                "memory",
                lambda spec: spec["resources"]["requests"].update(memory="3500Mi"),
            ),
            ("cpu", lambda spec: spec["resources"]["requests"].update(cpu="800m")),
            (
                "pvc",
                lambda spec: spec["storageSpec"]["volumeClaimTemplate"]["spec"][
                    "resources"
                ]["requests"].update(storage="100Gi"),
            ),
            ("ha", lambda spec: spec.update(shards=2)),
            ("zone", lambda spec: spec.update(podAntiAffinity="soft")),
            ("retention", lambda spec: spec.update(retention="30d")),
            ("full_disk", lambda spec: spec.update(retentionSize="4TB")),
        ]
        result = self.estimate()
        validate_prometheus(self.model, result, original)
        for name, mutate in cases:
            with self.subTest(case=name):
                spec = copy.deepcopy(original)
                mutate(spec)
                with self.assertRaises(ValueError):
                    validate_prometheus(self.model, result, spec)

    def test_bad_or_shrinking_estimates_fail_closed(self):
        for value in ("NaN", "Infinity", -1, 0, True):
            with self.subTest(value=value), self.assertRaises(ValueError):
                positive(value, "example")
        self.model["blockReserveFactor"] = "0.9"
        with self.assertRaisesRegex(ValueError, "cannot shrink"):
            self.estimate()


if __name__ == "__main__":
    unittest.main()
