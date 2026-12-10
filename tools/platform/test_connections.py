"""Connection budgets include HPA ceilings, rollout surge and auth-query pools."""

import copy
import unittest

from connections import SQL_OWNERS, check, maximum_surge


def fixture():
    applications, stores = [], []
    for owner in sorted(SQL_OWNERS):
        applications.append(
            {
                "kind": "Deployment",
                "metadata": {"name": owner},
                "spec": {
                    "replicas": 2,
                    "strategy": {"rollingUpdate": {"maxSurge": 1}},
                    "template": {
                        "spec": {
                            "containers": [
                                {
                                    "env": [
                                        {
                                            "name": "MP_DATABASE_MAX_CONNS_PER_SHARD",
                                            "value": "4",
                                        }
                                    ]
                                }
                            ]
                        }
                    },
                },
            }
        )
        stores.extend(
            [
                {
                    "apiVersion": "postgresql.cnpg.io/v1",
                    "kind": "Cluster",
                    "metadata": {
                        "name": owner,
                        "labels": {"memoryplanet.io/owner": owner},
                    },
                    "spec": {"postgresql": {"parameters": {"max_connections": "60"}}},
                },
                {
                    "kind": "Pooler",
                    "metadata": {"name": owner + "-pooler"},
                    "spec": {
                        "cluster": {"name": owner},
                        "instances": 3,
                        "pgbouncer": {
                            "parameters": {
                                "max_client_conn": "12",
                                "max_db_connections": "4",
                                "default_pool_size": "2",
                                "reserve_pool_size": "0",
                            }
                        },
                    },
                },
            ]
        )
    return applications, stores


class ConnectionBudgetTest(unittest.TestCase):
    def test_surge_and_auth_query_are_part_of_the_budget(self):
        report = check(*fixture())
        self.assertEqual(report["memories"]["max_clients"], 12)
        self.assertEqual(report["memories"]["pooled_server_connections"], 18)
        self.assertEqual(report["memories"]["non_pooler_reserve"], 32)
        self.assertEqual(maximum_surge("25%", 5), 2)

    def test_hpa_maximum_and_independent_worker_surge_are_added(self):
        applications, stores = fixture()
        worker = copy.deepcopy(
            next(
                item for item in applications if item["metadata"]["name"] == "memories"
            )
        )
        worker["metadata"]["name"] = "memories-worker"
        worker["spec"]["replicas"] = 6
        applications.append(worker)
        applications.append(
            {
                "kind": "HorizontalPodAutoscaler",
                "spec": {"scaleTargetRef": {"name": "memories"}, "maxReplicas": 474},
            }
        )
        for item in stores:
            if item["kind"] == "Pooler":
                item["spec"]["pgbouncer"]["parameters"]["max_client_conn"] = "2048"
        self.assertEqual(check(applications, stores)["memories"]["max_clients"], 1928)

    def test_aggregate_capacity_does_not_hide_one_skewed_pooler(self):
        applications, stores = fixture()
        next(item for item in stores if item["kind"] == "Pooler")["spec"]["pgbouncer"][
            "parameters"
        ]["max_client_conn"] = "11"
        with self.assertRaisesRegex(ValueError, "one remaining/skewed pooler"):
            check(applications, stores)

    def test_auth_query_and_operator_connections_cannot_be_ignored(self):
        applications, stores = fixture()
        next(item for item in stores if item["kind"] == "Cluster")["spec"][
            "postgresql"
        ]["parameters"]["max_connections"] = "48"
        with self.assertRaisesRegex(ValueError, "primary budget"):
            check(applications, stores)

    def test_a_hidden_connection_limit_in_a_secret_is_not_a_proof(self):
        applications, stores = fixture()
        applications[0]["spec"]["template"]["spec"]["containers"][0]["env"] = []
        with self.assertRaisesRegex(
            ValueError, "declare its per-primary connection bound"
        ):
            check(applications, stores)
