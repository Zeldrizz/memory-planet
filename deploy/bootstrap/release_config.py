"""Bounded private operator inputs; no credentials are read from the environment."""

from __future__ import annotations

import hashlib
import ipaddress
import json
import re
import uuid
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from files import read

DNS = re.compile(
    r"(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\.)+[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$"
)
BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
REGIONS = frozenset({"ru-6", "ru-1"})
PEER_REGIONS = {"dev": frozenset({"ru-6", "ru-1"}), "prod": frozenset({"ru-8", "ru-1"})}


def obj(value: object, fields: set[str], name: str) -> dict:
    if not isinstance(value, dict) or value.keys() != fields:
        raise ValueError(f"missing or unexpected fields in {name}")
    return value


def text(value: object, name: str, maximum: int = 1024) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > maximum
        or any(ord(char) < 32 or ord(char) == 127 for char in value)
    ):
        raise ValueError(f"invalid nonempty text in {name}")
    return value


def hostname(value: object, name: str) -> str:
    value = text(value, name)
    if not DNS.fullmatch(value):
        raise ValueError(f"ASCII DNS name required in {name}")
    try:
        ipaddress.ip_address(value)
    except ValueError:
        return value
    raise ValueError(f"DNS name rather than an IP address required in {name}")


def https(value: object, name: str, *, origin: bool = True) -> str:
    value = text(value, name)
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError as error:
        raise ValueError(f"invalid HTTPS endpoint in {name}") from error
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or not hostname(parsed.hostname, name)
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or (origin and parsed.path)
        or port not in (None, 443)
    ):
        raise ValueError(f"verified HTTPS endpoint required in {name}")
    return value


def storage(value: object, name: str) -> dict:
    value = obj(value, {"endpoint", "region", "bucket", "accessKey", "secretKey"}, name)
    https(value["endpoint"], name)
    if text(value["region"], name + ".region") not in REGIONS or not BUCKET.fullmatch(
        text(value["bucket"], name)
    ):
        raise ValueError(f"invalid storage region or bucket in {name}")
    if value["endpoint"] != "https://s3." + value["region"] + ".storage.selcloud.ru":
        raise ValueError(
            f"Selectel endpoint does not match the selected region in {name}"
        )
    for key in ("accessKey", "secretKey"):
        text(value[key], name + "." + key, 16384)
    return value


def validate_smtp(value: object) -> None:
    smtp = obj(value, {"hostname", "port", "username", "password", "from"}, "smtp")
    if (
        not hostname(smtp["hostname"], "smtp.hostname")
        or type(smtp["port"]) is not int
        or smtp["port"] not in (25, 587)
    ):
        raise ValueError("SMTP requires a DNS name and STARTTLS port 25 or 587")
    if not re.fullmatch(r"[^\s@<>]+@[^\s@<>]+", text(smtp["from"], "smtp.from")):
        raise ValueError("smtp.from must be a plain mailbox address")
    for key in ("username", "password"):
        text(smtp[key], "smtp." + key, 16384)


def validate_stores(value: object) -> None:
    stores = obj(
        value,
        {"media", "cors", "backup", "witness", "witnessControl", "replica"},
        "storage",
    )
    for name, item in stores.items():
        storage(item, "storage." + name)
    if stores["media"]["region"] != "ru-6" or stores["backup"]["region"] != "ru-1":
        raise ValueError("media and backups require the selected independent regions")
    if any(
        stores["cors"][key] != stores["media"][key]
        for key in ("endpoint", "region", "bucket")
    ):
        raise ValueError("CORS credentials must address the same media bucket")
    if stores["witness"]["region"] != "ru-1" or any(
        stores["witnessControl"][key] != stores["witness"][key]
        for key in ("endpoint", "region", "bucket")
    ):
        raise ValueError(
            "witness control credentials must address the same independent witness bucket"
        )
    if stores["replica"]["region"] != "ru-1" or stores["replica"]["bucket"] in {
        stores[name]["bucket"] for name in ("media", "backup", "witness")
    }:
        raise ValueError("replication requires its own independent ru-1 bucket")
    if len({item["accessKey"] for item in stores.values()}) != len(stores):
        raise ValueError(
            "runtime, CORS, backup, witness and witness control need distinct credentials"
        )
    if stores["witness"]["bucket"] in {
        stores["media"]["bucket"],
        stores["backup"]["bucket"],
    }:
        raise ValueError("witness requires its own control bucket")


def validate_journal(value: object) -> None:
    journal = obj(
        value,
        {"ledgerID", "site", "epoch", "partitions", "replicas"},
        "journal",
    )
    try:
        identity = uuid.UUID(journal["ledgerID"])
    except (ValueError, AttributeError, TypeError) as error:
        raise ValueError("journal requires a canonical ledger UUID") from error
    if (
        identity.int == 0
        or str(identity) != journal["ledgerID"]
        or text(journal["site"], "journal.site") not in REGIONS
        or type(journal["epoch"]) is not int
        or not 1 <= journal["epoch"] < 2**64
    ):
        raise ValueError("invalid journal ledger identity or authority epoch")
    partitions = journal["partitions"]
    if (
        type(partitions) is not int
        or not 1 <= partitions <= 256
        or partitions & (partitions - 1)
    ):
        raise ValueError("journal partitions must be a power of two in 1..256")
    peers = journal["replicas"]
    if not isinstance(peers, dict) or peers.keys() not in PEER_REGIONS.values():
        raise ValueError("journal requires ru-1 and a distinct second replica")
    for region, endpoint in peers.items():
        https(endpoint, "journal.replicas." + region)
    if len(set(peers.values())) != 2:
        raise ValueError("journal replicas must have distinct origins")


@dataclass(frozen=True)
class Inputs:
    data: dict
    certificate: bytes
    private_key: bytes

    @property
    def digest(self) -> str:
        content = json.dumps(self.data, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(
            content + b"\0" + self.certificate + b"\0" + self.private_key
        ).hexdigest()


def unique_fields(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate field in deployment input")
        value[key] = item
    return value


def load(path: Path) -> Inputs:
    try:
        value = json.loads(read(path, 256 << 10), object_pairs_hook=unique_fields)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ValueError("invalid private release JSON") from error
    fields = {
        "format",
        "placement",
        "publicHostname",
        "publicTLS",
        "imageRegistry",
        "imageTag",
        "registryAuth",
        "mapStyleURL",
        "placeSearchURL",
        "trustedProxyCIDRs",
        "smtp",
        "storage",
        "journal",
        "replication",
    }
    value = obj(value, fields, "release")
    replica = obj(value["replication"], {"id", "copyTimeout"}, "replication")
    try:
        replica_id = uuid.UUID(replica["id"])
    except (ValueError, TypeError, AttributeError) as error:
        raise ValueError("canonical replication UUID required") from error
    if (
        replica_id.int == 0
        or str(replica_id) != replica["id"]
        or replica["copyTimeout"] != "1h"
    ):
        raise ValueError(
            "replication requires a fixed UUID and one-hour attempt deadline"
        )
    if (
        type(value["format"]) is not int
        or value["format"] != 1
        or value["placement"] != "initial"
    ):
        raise ValueError(
            "this assembler requires format 1 and explicit initial placement"
        )
    if not hostname(value["publicHostname"], "publicHostname"):
        raise ValueError("publicHostname must be an ASCII DNS name")
    if not re.fullmatch(
        r"[a-z0-9][a-z0-9.:-]*(/[a-z0-9_.-]+)*",
        text(value["imageRegistry"], "imageRegistry"),
    ):
        raise ValueError("invalid imageRegistry")
    tag = text(value["imageTag"], "imageTag", 128)
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", tag) or tag in {
        "latest",
        "local",
    }:
        raise ValueError("an immutable imageTag is required")
    registry = value["registryAuth"]
    if registry is not None:
        obj(registry, {"username", "password"}, "registryAuth")
        for key in registry:
            text(registry[key], "registryAuth." + key, 16384)
    proxies = value["trustedProxyCIDRs"]
    if not isinstance(proxies, list) or not 1 <= len(proxies) <= 8:
        raise ValueError("trustedProxyCIDRs requires an explicit bounded list")
    for raw in proxies:
        try:
            network = ipaddress.ip_network(text(raw, "trustedProxyCIDRs"))
        except ValueError as error:
            raise ValueError("invalid trusted proxy CIDR") from error
        if network.version != 4 or network.prefixlen < 8 or str(network) != raw:
            raise ValueError("trusted proxies require canonical bounded IPv4 networks")
    for name in ("mapStyleURL", "placeSearchURL"):
        https(value[name], name, origin=False)
    validate_smtp(value["smtp"])
    validate_stores(value["storage"])
    validate_journal(value["journal"])
    tls = obj(value["publicTLS"], {"certificateFile", "keyFile"}, "publicTLS")

    def resolve(name):
        p = Path(text(tls[name], "publicTLS." + name))
        return p if p.is_absolute() else path.parent / p

    return Inputs(
        value,
        read(resolve("certificateFile"), 128 << 10),
        read(resolve("keyFile"), 64 << 10),
    )


def validate_peer_placement(inputs: Inputs, environment: str) -> None:
    if inputs.data["journal"]["replicas"].keys() != PEER_REGIONS[environment]:
        raise ValueError("journal peer locations must match the environment")


def validate_map_style(inputs: Inputs, environment: str) -> None:
    if environment != "prod":
        return
    style = urlsplit(inputs.data["mapStyleURL"])
    if (
        not style.hostname
        or style.hostname == inputs.data["publicHostname"]
        or style.hostname.endswith(".storage.selcloud.ru")
        or not re.fullmatch(r"/releases/[A-Za-z0-9][A-Za-z0-9._-]*/style[.]json", style.path)
    ):
        raise ValueError("prod requires a versioned map style on its public CDN domain")


def validate_cloud_storage(
    inputs: Inputs, path: Path, *, require_map_origin: bool = False, require_prod_layout: bool = False
) -> None:
    """Bind runtime targets to the nonsecret outputs from the cloud state."""
    try:
        cloud = json.loads(read(path, 64 << 10), object_pairs_hook=unique_fields)
    except (UnicodeError, json.JSONDecodeError) as error:
        raise ValueError("invalid public cloud storage JSON") from error
    if isinstance(cloud, dict):
        map_origin = cloud.pop("map_origin", None)
        traffic = cloud.pop("traffic", None)
    else:
        map_origin = None
        traffic = None
    cloud = obj(
        cloud,
        {
            "journal_ledger_id",
            "object_replica_id",
            "media",
            "backup",
            "witness",
            "annual",
            "replica",
        },
        "cloud storage outputs",
    )
    if cloud["journal_ledger_id"] != inputs.data["journal"]["ledgerID"]:
        raise ValueError("cloud policy ledger differs from the runtime witness ledger")
    if cloud["object_replica_id"] != inputs.data["replication"]["id"]:
        raise ValueError("cloud copy prefix differs from the runtime replication ID")
    for name in ("media", "backup", "witness", "annual", "replica"):
        store = obj(
            cloud[name], {"endpoint", "region", "bucket"}, "public cloud storage"
        )
        expected_region = "ru-6" if name == "media" else "ru-1"
        if (
            store["region"] != expected_region
            or store["endpoint"]
            != "https://s3." + expected_region + ".storage.selcloud.ru"
            or not isinstance(store["bucket"], str)
            or not BUCKET.fullmatch(store["bucket"])
        ):
            raise ValueError("invalid Selectel cloud storage output")
        if name != "annual" and any(
            store[key] != inputs.data["storage"][name][key] for key in store
        ):
            raise ValueError("cloud bucket differs from the selected runtime storage")
    if require_prod_layout:
        layout = obj(traffic, {"media", "replica", "map_origins"}, "cloud S3 layout")
        if not isinstance(map_origin, dict) or not isinstance(map_origin.get("bucket"), str):
            raise ValueError("prod needs the dedicated map origin buckets")
        for name, base, slots in (
            ("media", cloud["media"]["bucket"], 8),
            ("replica", cloud["replica"]["bucket"], 8),
            ("map_origins", map_origin["bucket"], 64),
        ):
            expected = [base] + [f"{base}-{slot:02d}" for slot in range(1, slots)]
            if layout[name] != expected or any(not BUCKET.fullmatch(bucket) for bucket in expected):
                raise ValueError(f"cloud S3 slot names or count differ for {name}")
    if require_map_origin:
        origin = obj(
            map_origin, {"endpoint", "region", "bucket", "prefix", "cdn_domain"},
            "cloud map origin",
        )
        if (
            origin["endpoint"] != "https://s3.ru-6.storage.selcloud.ru"
            or origin["region"] != "ru-6"
            or origin["prefix"] != "releases/"
            or not isinstance(origin["bucket"], str)
            or not BUCKET.fullmatch(origin["bucket"])
            or origin["bucket"] in {
                cloud[name]["bucket"] for name in ("media", "backup", "witness", "annual", "replica")
            }
        ):
            raise ValueError("cloud map origin must be a dedicated Selectel bucket")
        validate_map_style(inputs, "prod")
        if hostname(origin["cdn_domain"], "cloud map CDN domain") != urlsplit(
            inputs.data["mapStyleURL"]
        ).hostname:
            raise ValueError("map style host differs from the selected cloud CDN domain")
