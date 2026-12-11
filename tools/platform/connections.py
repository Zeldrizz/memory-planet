"""Bound the rendered application fleet against every primary's poolers."""

from collections import defaultdict
from math import ceil

SQL_OWNERS = frozenset({"identity", "memories", "media", "discovery", "archives"})
# Direct migrations, operator/monitoring, replication and backup connections.
NON_POOLER_RESERVE = 32


def maximum_surge(value, replicas):
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    if isinstance(value, str) and value.endswith("%"):
        percent = int(value[:-1])
        if percent >= 0:
            return ceil(replicas * percent / 100)
    raise ValueError("unsupported Deployment maxSurge")


def check(applications, stores):
    maxima = {
        item["spec"]["scaleTargetRef"]["name"]: item["spec"]["maxReplicas"]
        for item in applications
        if item["kind"] == "HorizontalPodAutoscaler"
    }
    clients = defaultdict(int)
    roles = defaultdict(list)
    for item in applications:
        if item["kind"] != "Deployment":
            continue
        name = item["metadata"]["name"]
        owner = name.split("-", 1)[0]
        if owner not in SQL_OWNERS:
            continue
        spec = item["spec"]
        replicas = maxima.get(name, spec.get("replicas", 1))
        surge = maximum_surge(
            spec.get("strategy", {}).get("rollingUpdate", {}).get("maxSurge", "25%"),
            replicas,
        )
        env = {
            entry["name"]: entry.get("value")
            for entry in spec["template"]["spec"]["containers"][0]["env"]
        }
        bound = int(env.get("MP_DATABASE_MAX_CONNS_PER_SHARD") or 0)
        if bound < 1:
            raise ValueError(
                f"SQL role must declare its per-primary connection bound: {name}"
            )
        upper = (replicas + surge) * bound
        clients[owner] += upper
        roles[owner].append(
            {
                "role": name,
                "max_replicas": replicas,
                "surge": surge,
                "connections_per_pod": bound,
                "max_clients": upper,
            }
        )
    if clients.keys() != SQL_OWNERS:
        raise ValueError("application SQL owners differ from the database design")
    clusters = {
        item["metadata"]["name"]: item
        for item in stores
        if item["kind"] == "Cluster" and item["apiVersion"] == "postgresql.cnpg.io/v1"
    }
    result = {}
    for pooler in (item for item in stores if item["kind"] == "Pooler"):
        spec = pooler["spec"]
        cluster = clusters[spec["cluster"]["name"]]
        owner = cluster["metadata"]["labels"]["memoryplanet.io/owner"]
        instances = int(spec["instances"])
        parameters = spec["pgbouncer"]["parameters"]
        frontend = int(parameters["max_client_conn"])
        database = int(parameters["max_db_connections"])
        default_pool = int(parameters["default_pool_size"])
        if frontend < clients[owner]:
            raise ValueError(
                f"one remaining/skewed pooler cannot accept the declared fleet: {owner}"
            )
        if int(parameters["reserve_pool_size"]) != 0 or default_pool > database:
            raise ValueError(
                "unaccounted reserve pool or inconsistent server connection limit"
            )
        # auth_query uses the postgres database and has its own server pool.
        # Its fixed auth_user is bounded by default_pool_size; the application
        # database can consume max_db_connections across its users.
        pooled = instances * (database + default_pool)
        limit = int(cluster["spec"]["postgresql"]["parameters"]["max_connections"])
        if pooled + NON_POOLER_RESERVE > limit:
            raise ValueError(
                f"pooler/auth-query connections exceed the primary budget: {owner}"
            )
        item = result.setdefault(
            owner,
            {
                "roles": roles[owner],
                "max_clients": clients[owner],
                "clusters": 0,
                "pooler_instances": instances,
                "clients_per_pooler": frontend,
                "pooled_server_connections": pooled,
                "non_pooler_reserve": NON_POOLER_RESERVE,
                "primary_max_connections": limit,
            },
        )
        item["clusters"] += 1
    if result.keys() != SQL_OWNERS:
        raise ValueError("missing SQL owner pooler")
    return result
