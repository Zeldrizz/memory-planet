"""Placement regressions: aggregate sums alone are not a scheduling proof."""

import unittest
from decimal import Decimal

from capacity import (
    Node,
    Workload,
    check,
    inventory,
    place,
    placement,
    reloader_requests,
)
from resources import Resources, planning_allocatable, pod_requests, quantity


def pod(cpu="100m", memory="128Mi", **extra):
    return {
        "containers": [
            {"name": "app", "resources": {"requests": {"cpu": cpu, "memory": memory}}}
        ],
        **extra,
    }


def cloud(zones=("a",), app=1, data=1):
    return {
        "environment": "prod" if len(zones) > 1 else "dev",
        "zones": zones,
        "node_groups": {
            name: {
                "workload": name,
                "cpus": 8,
                "memory_mb": 32768,
                "boot_disk_gb": 100,
                "nodes_per_zone": count,
            }
            for name, count in (("application", app), ("data", data))
        },
    }


class ResourcesTest(unittest.TestCase):
    def test_quantity_units_and_rounding(self):
        self.assertEqual(quantity("1.5Gi"), Decimal(1610612736))
        self.assertEqual(quantity("500m"), Decimal(".5"))
        self.assertEqual(quantity("1e3"), 1000)
        for value in ("1bad", "-1", "inf", ""):
            with self.subTest(value=value), self.assertRaises(ValueError):
                quantity(value)
        self.assertEqual(pod_requests(pod("0.0001", "1")), Resources(1, 1))

    def test_missing_requests_fail_instead_of_counting_zero(self):
        with self.assertRaisesRegex(ValueError, "explicit"):
            pod_requests({"containers": [{"name": "app"}]})

    def test_request_over_limit_and_pod_level_budget_fail(self):
        spec = pod()
        spec["containers"][0]["resources"]["limits"] = {"memory": "64Mi"}
        with self.assertRaisesRegex(ValueError, "exceeds limit"):
            pod_requests(spec)
        with self.assertRaisesRegex(ValueError, "Pod-level"):
            pod_requests(pod(resources={"requests": {"cpu": "1"}}))

    def test_native_sidecar_and_init_phase_peak(self):
        spec = pod(
            "1",
            "256Mi",
            initContainers=[
                {
                    "name": "proxy",
                    "restartPolicy": "Always",
                    "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}},
                },
                {
                    "name": "prepare",
                    "resources": {"requests": {"cpu": "2", "memory": "64Mi"}},
                },
            ],
        )
        self.assertEqual(pod_requests(spec), Resources(2100, 384))
        spec["initContainers"].reverse()
        self.assertEqual(pod_requests(spec), Resources(2000, 384))

    def test_istio_injection_is_counted_exactly_once(self):
        annotations = {
            "sidecar.istio.io/inject": "true",
            "sidecar.istio.io/proxyCPU": "100m",
            "sidecar.istio.io/proxyMemory": "128Mi",
        }
        spec = pod()
        self.assertEqual(pod_requests(spec, annotations), Resources(200, 256))
        spec["initContainers"] = [
            {
                "name": "istio-proxy",
                "restartPolicy": "Always",
                "resources": {"requests": {"cpu": "100m", "memory": "128Mi"}},
            }
        ]
        self.assertEqual(pod_requests(spec, annotations), Resources(200, 256))

    def test_provider_and_extra_node_reserves(self):
        self.assertEqual(planning_allocatable(8, 32768), Resources(7500, 28672, 56320))
        self.assertEqual(
            planning_allocatable(32, 131072), Resources(30000, 118784, 56320)
        )


class InventoryTest(unittest.TestCase):
    def test_hpa_maximum_and_percentage_surge(self):
        deployment = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "bff", "namespace": "app"},
            "spec": {
                "template": {"spec": pod()},
                "strategy": {"rollingUpdate": {"maxSurge": "25%"}},
            },
        }
        hpa = {
            "apiVersion": "autoscaling/v2",
            "kind": "HorizontalPodAutoscaler",
            "metadata": {"name": "bff", "namespace": "app"},
            "spec": {
                "scaleTargetRef": {"name": "bff"},
                "minReplicas": 3,
                "maxReplicas": 10,
            },
        }
        (workload,) = inventory([deployment, hpa])
        self.assertEqual((workload.count, workload.minimum, workload.surge), (10, 3, 3))
        with self.assertRaisesRegex(ValueError, "duplicate"):
            inventory([deployment, deployment])

    def test_hard_host_anti_affinity_requires_distinct_real_nodes(self):
        spec = pod(
            "100m",
            "128Mi",
            affinity={
                "podAntiAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": [
                        {
                            "topologyKey": "kubernetes.io/hostname",
                            "labelSelector": {"matchLabels": {"app": "test"}},
                        }
                    ],
                }
            },
        )
        (workload,) = inventory(
            [
                {
                    "apiVersion": "apps/v1",
                    "kind": "Deployment",
                    "metadata": {"name": "test"},
                    "spec": {"replicas": 2, "template": {"spec": spec}},
                }
            ]
        )
        self.assertTrue(workload.spread_hosts)
        self.assertFalse(workload.anti_zone)
        nodes = [
            Node(name, "a", "data", Resources(1000, 1024)) for name in ("one", "two")
        ]
        place([(workload, "a")] * 2, nodes)
        self.assertTrue(all(node.pods[workload.key] == 1 for node in nodes))
        with self.assertRaisesRegex(ValueError, "cannot place"):
            place(
                [(workload, "a")] * 2, [Node("one", "a", "data", Resources(1000, 1024))]
            )

    def test_unmodeled_placement_constraint_fails(self):
        for spec in (
            pod(nodeSelector={"gpu": "yes"}),
            pod(affinity={"nodeAffinity": {"required": {}}}),
        ):
            document = {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": "test"},
                "spec": {"template": {"spec": spec}},
            }
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                inventory([document])

    def test_standalone_persistent_claim_has_explicit_storage_budget(self):
        claim = {
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {"name": "history", "namespace": "monitoring"},
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": "fast-retain",
                "resources": {"requests": {"storage": "1Gi"}},
            },
        }
        self.assertEqual(inventory([claim]), [])
        result = check([claim], cloud())
        self.assertEqual(result["standalone_persistent_claims"][0]["bytes"], 1073741824)
        claim["spec"]["resources"]["requests"] = {}
        with self.assertRaisesRegex(ValueError, "explicit storage"):
            inventory([claim])

    def test_retained_volume_deployment_keeps_its_failure_domain(self):
        document = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "journey-prober", "namespace": "monitoring"},
            "spec": {
                "replicas": 1,
                "strategy": {"type": "Recreate"},
                "template": {
                    "spec": pod(
                        volumes=[
                            {
                                "name": "history",
                                "persistentVolumeClaim": {"claimName": "history"},
                            }
                        ]
                    )
                },
            },
        }
        (worker,) = inventory([document])
        self.assertTrue(worker.stateful)
        self.assertEqual(worker.surge, 0)
        self.assertEqual(worker.category, "monitoring")
        document["spec"]["template"]["spec"]["volumes"] = [
            {"name": "tmp", "emptyDir": {}}
        ]
        (worker,) = inventory([document])
        self.assertFalse(worker.stateful)

    def test_cronjob_has_one_bounded_peak_worker(self):
        job = {
            "apiVersion": "batch/v1",
            "kind": "CronJob",
            "metadata": {"name": "checkpoint", "namespace": "memoryplanet-app"},
            "spec": {
                "concurrencyPolicy": "Forbid",
                "jobTemplate": {
                    "spec": {
                        "parallelism": 1,
                        "completions": 1,
                        "podReplacementPolicy": "Failed",
                        "template": {"spec": pod("2", "4Gi")},
                    }
                },
            },
        }
        (worker,) = inventory([job])
        self.assertEqual(
            (worker.kind, worker.count, worker.minimum, worker.surge),
            ("CronJob", 1, 0, 0),
        )
        self.assertEqual(worker.resource, Resources(2000, 4096))
        job["spec"]["concurrencyPolicy"] = "Allow"
        with self.assertRaisesRegex(ValueError, "Forbid"):
            inventory([job])
        job["spec"]["concurrencyPolicy"] = "Forbid"
        job["spec"]["jobTemplate"]["spec"]["podReplacementPolicy"] = (
            "TerminatingOrFailed"
        )
        with self.assertRaisesRegex(ValueError, "termination"):
            inventory([job])

    def test_istio_configuration_is_not_a_pod_creating_gateway_controller(self):
        policies = [
            {
                "apiVersion": group,
                "kind": kind,
                "metadata": {"name": "policy"},
                "spec": {},
            }
            for group, kind in (
                ("networking.istio.io/v1", "Gateway"),
                ("networking.istio.io/v1", "VirtualService"),
                ("networking.istio.io/v1", "DestinationRule"),
                ("security.istio.io/v1", "PeerAuthentication"),
            )
        ]
        self.assertEqual(inventory(policies), [])
        policies[0]["apiVersion"] = "gateway.networking.k8s.io/v1"
        with self.assertRaisesRegex(ValueError, "unaccounted"):
            inventory(policies[:1])

    def test_only_the_rendered_application_is_already_accounted_for(self):
        objects = [
            {
                "apiVersion": "argoproj.io/v1alpha1",
                "kind": kind,
                "metadata": {"name": "memoryplanet", "namespace": "argocd"},
                "spec": {},
            }
            for kind in ("AppProject", "Application")
        ]
        self.assertEqual(inventory(objects), [])
        objects[1]["metadata"]["name"] = "another-app"
        with self.assertRaisesRegex(ValueError, "unaccounted"):
            inventory(objects)

    def test_unknown_controller_cannot_silently_disappear(self):
        with self.assertRaisesRegex(ValueError, "unaccounted"):
            inventory(
                [
                    {
                        "apiVersion": "custom.example/v1",
                        "kind": "QueueCluster",
                        "metadata": {"name": "queue"},
                    }
                ]
            )

    def test_pooler_update_does_not_deadlock_hard_zone_anti_affinity(self):
        spec = pod(
            affinity={
                "podAntiAffinity": {
                    "requiredDuringSchedulingIgnoredDuringExecution": [
                        {
                            "topologyKey": "topology.kubernetes.io/zone",
                            "labelSelector": {"matchLabels": {"pooler": "one"}},
                        }
                    ]
                }
            }
        )
        document = {
            "apiVersion": "postgresql.cnpg.io/v1",
            "kind": "Pooler",
            "metadata": {"name": "one"},
            "spec": {"instances": 3, "template": {"spec": spec}},
        }
        with self.assertRaisesRegex(ValueError, "rolling update"):
            inventory([document])
        document["spec"]["deploymentStrategy"] = {
            "type": "RollingUpdate",
            "rollingUpdate": {"maxSurge": 0, "maxUnavailable": 1},
        }
        self.assertEqual(len(inventory([document])), 1)

    def test_prometheus_reloader_comes_from_rendered_operator(self):
        args = [
            "--prometheus-config-reloader=example@sha256:abc",
            "--config-reloader-cpu-request=20m",
            "--config-reloader-memory-request=64Mi",
        ]
        operator = {
            "kind": "Deployment",
            "spec": {"template": {"spec": {"containers": [{"args": args}]}}},
        }
        self.assertEqual(reloader_requests([operator]), Resources(20, 64))
        with self.assertRaises(ValueError):
            reloader_requests([operator, operator])
        operator["spec"]["template"]["spec"]["containers"][0]["args"][-1] = (
            "--config-reloader-memory-request=0"
        )
        with self.assertRaises(ValueError):
            reloader_requests([operator])

    def test_failed_zone_spread_requires_taint_awareness(self):
        spec = pod(
            topologySpreadConstraints=[
                {
                    "topologyKey": "topology.kubernetes.io/zone",
                    "maxSkew": 1,
                    "whenUnsatisfiable": "DoNotSchedule",
                }
            ]
        )
        document = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "test"},
            "spec": {"template": {"spec": spec}},
        }
        with self.assertRaisesRegex(ValueError, "honor node taints"):
            inventory([document])
        spec["topologySpreadConstraints"][0]["nodeTaintsPolicy"] = "Honor"
        self.assertEqual(len(inventory([document])), 1)


class PlacementTest(unittest.TestCase):
    def test_aggregate_fit_can_still_fail_per_node(self):
        nodes = [Node(str(i), "a", "data", Resources(4000, 4096)) for i in range(2)]
        workload = Workload("oversized", "Pod", Resources(5000, 512), 1)
        with self.assertRaisesRegex(ValueError, "cannot place"):
            place([(workload, "a")], nodes)

    def test_ephemeral_storage_is_not_hidden_by_free_ram(self):
        node = Node("a", "a", "application", Resources(8000, 32768, 56320))
        worker = Workload("archive", "Deployment", Resources(500, 512, 17408), 4)
        with self.assertRaisesRegex(ValueError, "cannot place"):
            place([(worker, "a")] * 4, [node])

    def test_daemonset_selectors_apply_to_each_eligible_node(self):
        workload = Workload(
            "security", "DaemonSet", Resources(20, 64), 1, pool="application"
        )
        result = placement([workload], cloud(app=2, data=3))
        (row,) = result["workloads"]
        self.assertEqual(row["count"], 2)
        data = [n for n in result["nodes"] if n["pool"] == "data"]
        self.assertTrue(all("security" not in n["pods"] for n in data))

    def test_zonal_storage_is_not_fictionally_rescheduled(self):
        workloads = [
            Workload(
                "database",
                "Cluster",
                Resources(100, 256),
                3,
                pool="data",
                stateful=True,
                anti_zone=True,
            ),
            Workload("api", "Deployment", Resources(100, 256), 9, pool="application"),
        ]
        result = placement(workloads, cloud(("a", "b", "c")), lost_zone="b")
        counts = {row["key"]: row["count"] for row in result["workloads"]}
        self.assertEqual(counts, {"api": 9, "database": 2})
        for name in ("api", "database"):
            by_zone = [
                sum(n["pods"].get(name, 0) for n in result["nodes"] if n["zone"] == z)
                for z in ("a", "c")
            ]
            self.assertLessEqual(max(by_zone) - min(by_zone), 1)

    def test_redis_hostname_spread_prevents_two_copies_on_one_node(self):
        nodes = [Node(str(i), "a", "data", Resources(4000, 4096)) for i in range(2)]
        workload = Workload(
            "redis", "StatefulSet", Resources(100, 256), 3, spread_hosts=True
        )
        with self.assertRaisesRegex(ValueError, "cannot place"):
            place([(workload, "a")] * 3, nodes)

    def test_hostname_spread_balances_multiple_pods_per_node(self):
        nodes = [Node(str(i), "a", "application", Resources(4000, 4096)) for i in range(3)]
        workload = Workload(
            "api", "Deployment", Resources(100, 256), 7, balance_hosts=True
        )
        place([(workload, "a")] * 7, nodes)
        self.assertEqual(sorted(node.pods[workload.key] for node in nodes), [2, 2, 3])

    def test_hard_zone_anti_affinity_has_a_real_domain_limit(self):
        with self.assertRaisesRegex(ValueError, "anti-affinity"):
            placement(
                [Workload("pooler", "Pooler", Resources(100, 256), 4, anti_zone=True)],
                cloud(("a", "b", "c")),
            )

    def test_dev_checks_each_rollout_without_inventing_simultaneous_surge(self):
        spec = pod("200m", "256Mi")
        documents = [
            {
                "apiVersion": "apps/v1",
                "kind": "Deployment",
                "metadata": {"name": n},
                "spec": {
                    "template": {"spec": spec},
                    "strategy": {"rollingUpdate": {"maxSurge": 1}},
                },
            }
            for n in ("one", "two")
        ]
        result = check(documents, cloud())
        self.assertEqual(len(result["scenarios"]), 3)
        for key, scenario in result["scenarios"].items():
            counts = {row["key"]: row["count"] for row in scenario["workloads"]}
            self.assertEqual(sum(counts.values()), 2 if key == "normal" else 3)


if __name__ == "__main__":
    unittest.main()
