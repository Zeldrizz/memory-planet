"""Check S3 traffic at the physical bucket boundary using LOAD and tfvars."""

from decimal import Decimal as D
from pathlib import Path

from config import hcl
from network_capacity import budget
from resources import quantity
from sizing import load_peaks

# Selectel S3 API ceilings per bucket, in requests per second.
LIMITS = {"get_head": 1000, "post": 200, "put": 300, "delete": 300, "all": 2000}


def check(root: Path, cloud: dict) -> dict:
    profile = (cloud["media_bucket_slots"], cloud["map_origin_slots"])
    if cloud["environment"] == "dev":
        if profile != (1, 1):
            raise ValueError("dev uses one bucket per storage role")
        return {"scope": "development; the production peak does not apply", "buckets": list(profile)}
    if profile != (8, 64):
        raise ValueError("production bootstrap requires eight media slots and 64 map origins")

    media_slots, map_origins = profile
    peaks = load_peaks(root / "docs/2-architecture.md")
    files = peaks["16"]
    reserve = D("1.25")
    # Per S4: begin/complete, upload plus two derivatives, HEAD plus verification
    # and three reads for the warm copy. One delete is budgeted for cleanup.
    demands = {
        "media": (media_slots, {"post": 2 * files, "put": 3 * files, "get_head": 5 * files, "delete": files}),
        "replica": (media_slots, {"put": 3 * files, "get_head": 3 * files}),
        # One origin may be taken out. CDN already accounts for the miss rate
        # in LOAD. The budget does not rely on an extra estimated shield hit.
        "map": (map_origins - 1, {"get_head": peaks["29"]}),
    }
    result = {}
    for name, (available, traffic) in demands.items():
        rates = {method: rate * reserve / available for method, rate in traffic.items()}
        rates["all"] = sum(rates.values())
        if any(rate > LIMITS[method] for method, rate in rates.items()):
            raise ValueError(f"Selectel S3 limit exceeded on a {name} bucket: {rates}")
        result[name] = {"serving_buckets": available, "rps_per_bucket": {method: str(rate.quantize(D('0.01'))) for method, rate in rates.items()}}
    return result


def prod_network(module: Path, configured: dict | None) -> tuple[dict, str]:
    """Use the same private S3 links as the offline Terraform plan."""
    if configured is not None:
        return configured, "prod.tfvars"

    # В репозитории нет выделенных облаком адресов. Параметры частной сети
    # для локальной проверки заданы в плане Terraform с подменой провайдеров.
    fixture = "tests/regional.tftest.hcl"
    tests = hcl((module / fixture).read_text())
    networks = [
        values["storage_network"]
        for run in tests["run"]
        for case in run.values()
        for values in case.get("variables", [])
        if values.get("environment") == "prod" and values.get("storage_network")
    ]
    if len(networks) != 1:
        raise ValueError("Для расчёта сети S3 нужен один тестовый профиль prod")
    return networks[0], fixture


def check_transport(architecture: Path, stores: list[dict], storage_network: dict | None) -> dict:
    """Compare Media and cold-restore traffic with the configured network profile."""
    bytes_to_gigabits = D(8) / D(10**9)
    headroom = D("1.25")
    nat_gbit = D(5)

    files_per_second = load_peaks(architecture)["16"]
    original_bytes = 5 * 1024**2
    derivatives_factor = D("1.35")
    originals_gbit = files_per_second * original_bytes * bytes_to_gigabits
    copy_gbit = originals_gbit * derivatives_factor
    # Copy reads each object from the source and verifies it by reading the
    # destination. Codecs, PostgreSQL and ordinary reads add separate traffic.
    shards = [
        item for item in stores
        if item["kind"] == "Cluster" and item["apiVersion"] == "postgresql.cnpg.io/v1"
    ]
    if not shards:
        raise ValueError("prod restore budget requires the PostgreSQL shard manifests")
    restore_bytes = sum(quantity(shard["spec"]["storage"]["size"]) for shard in shards)
    restore_gbit = restore_bytes * bytes_to_gigabits / (3 * 3600)
    if storage_network is not None:
        # Primary local exchange: read source objects for backup, read each
        # original for decoding and hashing, and upload the derivatives.
        local_gbit = (copy_gbit + 2 * originals_gbit + (derivatives_factor - 1) * originals_gbit)
        return {
            "s3_primary_local_private_link": budget(local_gbit * headroom, 1, D(storage_network["primary_gbit"])),
            "s3_replication_private_link": budget(2 * copy_gbit * headroom, 1, D(storage_network["interregional_gbit"])),
            "s3_restore_private_link": budget(restore_gbit * headroom, 1, D(storage_network["regional_gbit"])),
        }
    return {
        "s3_warm_copy_transmit_through_default_nat": budget(copy_gbit * headroom, 1, nat_gbit),
        "s3_warm_copy_receive_through_default_nat": budget(2 * copy_gbit * headroom, 1, nat_gbit),
        "s3_cold_restore_receive_through_default_nat": budget(restore_gbit * headroom, 1, nat_gbit),
    }
