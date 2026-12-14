"""Initial complete owner placement and separate runtime/migration credentials."""

from __future__ import annotations

import base64
import json
from urllib.parse import quote, urlencode

from material import APP_NAMESPACE, DATA_NAMESPACE, DATABASES, object_secret

BUCKETS = 4096


def unpack(resources: list[dict]) -> dict[tuple[str, str], dict[str, bytes]]:
    result = {}
    for item in resources:
        key = (item["metadata"]["namespace"], item["metadata"]["name"])
        if key in result:
            raise ValueError("duplicate Secret in the private bundle")
        result[key] = {
            name: base64.b64decode(value, validate=True)
            for name, value in item["data"].items()
        }
    return result


def catalogue(
    owner: str, count: int, epoch: str, password: str, *, migration: bool
) -> dict[str, str]:
    if owner not in DATABASES or type(count) is not int or not 1 <= count <= BUCKETS:
        raise ValueError("invalid physical SQL owner or shard count")
    role = "migration" if migration else "runtime"
    mount = "/run/database-ca" if migration else "/run/shards"
    endpoints, placements, values = [], [], {}
    for index in range(count):
        shard = f"{owner}-{index:02d}"
        filename = shard + ".dsn"
        target = "rw" if migration else "pooler"
        host = f"pg-{shard}-{target}.{DATA_NAMESPACE}.svc.cluster.local"
        query = urlencode(
            {
                "sslmode": "verify-full",
                "sslrootcert": mount + "/ca.crt",
                "target_session_attrs": "read-write",
                "channel_binding": "require",
            }
        )
        # The runtime SDK explicitly terminates channel binding at PgBouncer;
        # the direct migration path retains mandatory SCRAM-PLUS.
        values[filename] = (
            f"postgresql://mp_{owner}_{role}:{quote(password, safe='')}@{host}:5432/mp_{owner}?{query}"
        )
        endpoints.append(
            {
                "id": shard,
                "dsn_file": filename,
                "connection_mode": "direct" if migration else "transaction_pool",
            }
        )
        placements.append(
            {
                "first": index * BUCKETS // count,
                "last": (index + 1) * BUCKETS // count - 1,
                "shard_id": shard,
                "generation": 1,
            }
        )
    values["catalog.json"] = json.dumps(
        {
            "format": 1,
            "map_version": 1,
            "service": owner,
            "recovery_epoch": epoch,
            "control_shard": endpoints[0]["id"],
            "shards": endpoints,
            "placements": placements,
        },
        separators=(",", ":"),
    )
    return values


def secrets(resources: list[dict], owners: dict, metadata: dict) -> list[dict]:
    if owners.keys() != set(DATABASES):
        raise ValueError("SQL chart owners differ from the application owners")
    existing = unpack(resources)
    ca = existing[DATA_NAMESPACE, "workload-ca"]["ca.crt"]
    result = [object_secret("postgres-ca", APP_NAMESPACE, {"ca.crt": ca}, metadata)]
    for owner in DATABASES:
        for migration in (False, True):
            purpose = "migration" if migration else "runtime"
            password = existing[DATA_NAMESPACE, f"db-{owner}-{purpose}"][
                "password"
            ].decode()
            values = catalogue(
                owner,
                owners[owner]["shards"],
                metadata["recovery_epoch"],
                password,
                migration=migration,
            )
            if not migration:
                values["ca.crt"] = ca
            name = owner + ("-migration" if migration else "-shards")
            result.append(object_secret(name, APP_NAMESPACE, values, metadata))
    return result
