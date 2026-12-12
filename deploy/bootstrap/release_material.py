"""Assemble least-purpose Secret projections from a validated bootstrap and inputs."""

from __future__ import annotations

import base64
import copy
import json
from pathlib import Path
from urllib.parse import urlsplit

import yaml

import catalogues
from material import (
    APP_NAMESPACE,
    DATA_NAMESPACE,
    APPLICATIONS,
    Certificate,
    issue_certificate,
    object_secret,
    openssl,
)
from release_config import Inputs
from files import read, write

ROOT = Path(__file__).resolve().parents[2]


def encoded(value: object) -> str:
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def s3_environment(store: dict, environment: str) -> dict[str, str]:
    return {
        "MP_S3_REGION": store["region"],
        "MP_S3_BUCKET": store["bucket"],
        "MP_S3_BUCKET_SLOTS": "8" if environment == "prod" else "1",
        "MP_S3_ENDPOINT": store["endpoint"],
        "MP_S3_PUBLIC_ENDPOINT": store["endpoint"],
        "MP_S3_ACCESS_KEY": store["accessKey"],
        "MP_S3_SECRET_KEY": store["secretKey"],
    }


def application_environments(inputs: Inputs, metadata: dict) -> list[dict]:
    values = inputs.data
    endpoints = {
        "MP_"
        + name.replace("privacy-journal", "journal").upper()
        + "_URL": f"https://{name}.{APP_NAMESPACE}.svc.cluster.local:8443"
        for name in APPLICATIONS
        if name != "web-bff"
    }
    common = endpoints | {
        "MP_NATS_URL": f"tls://nats.{DATA_NAMESPACE}.svc.cluster.local:4222"
    }
    result = []
    for role in APPLICATIONS:
        env = dict(common)
        if role in {"identity", "memories", "media"}:
            env["MP_KEYS_FILE"] = "/run/keys/keys.json"
        if role == "identity":
            smtp = values["smtp"]
            env.update(
                MP_SIGNING_KEY_FILE="/run/keys/signing-key.pem",
                MP_SIGNING_KEY_ID=metadata["signing_key_id"],
                MP_SMTP_ADDR=f"{smtp['hostname']}:{smtp['port']}",
                MP_SMTP_USER=smtp["username"],
                MP_SMTP_PASSWORD=smtp["password"],
                MP_MAIL_FROM=smtp["from"],
            )
        if role == "media":
            env.update(s3_environment(values["storage"]["media"], metadata["environment"]))
        if role == "discovery":
            env.update(
                MP_MAP_STYLE_URL=values["mapStyleURL"],
                MP_SEARCH_ENDPOINT=values["placeSearchURL"],
            )
        if role == "web-bff":
            style = urlsplit(values["mapStyleURL"])
            env["MP_CONNECT_ORIGINS"] = " ".join(
                sorted(
                    {
                        values["storage"]["media"]["endpoint"],
                        style.scheme + "://" + style.netloc,
                    }
                )
            )
            env["MP_TRUSTED_PROXIES"] = " ".join(values["trustedProxyCIDRs"])
        result.append(object_secret(role + "-env", APP_NAMESPACE, env, metadata))
    return result


def primary_secrets(inputs: Inputs, metadata: dict, base: list[dict]) -> list[dict]:
    profiles = yaml.safe_load(
        (
            ROOT / "deploy/charts/data" / f"values-{metadata['environment']}.yaml"
        ).read_text()
    )
    result = copy.deepcopy(base)
    result.extend(catalogues.secrets(base, profiles["postgresql"]["owners"], metadata))
    result.extend(application_environments(inputs, metadata))
    data = inputs.data
    target = {
        "id": data["replication"]["id"],
        "epoch": metadata["recovery_epoch"],
        "source_bucket": data["storage"]["media"]["bucket"],
        "bucket": data["storage"]["replica"]["bucket"],
    }
    store = data["storage"]["replica"]
    replica = {
        "target": target,
        "copy_timeout": data["replication"]["copyTimeout"],
        "store": {
            "endpoint": store["endpoint"],
            "region": store["region"],
            "bucket": store["bucket"],
            "access_key": store["accessKey"],
            "secret_key": store["secretKey"],
        },
    }
    for secret in result:
        if secret["metadata"]["name"] == "media-keys":
            secret["data"]["replication.json"] = base64.b64encode(
                encoded(replica).encode()
            ).decode()
    result.append(
        object_secret(
            "media-replication-target",
            APP_NAMESPACE,
            {"target.json": encoded(target)},
            metadata,
        )
    )
    store = data["storage"]["backup"]
    result.append(
        object_secret(
            "postgres-backup-s3",
            DATA_NAMESPACE,
            {
                "AWS_ACCESS_KEY_ID": store["accessKey"],
                "AWS_SECRET_ACCESS_KEY": store["secretKey"],
                "AWS_REGION": store["region"],
            },
            metadata,
        )
    )
    result.append(
        object_secret(
            "media-cors-s3",
            APP_NAMESPACE,
            s3_environment(data["storage"]["cors"], metadata["environment"]),
            metadata,
        )
    )
    witness = data["storage"]["witness"]
    journal = data["journal"]
    config = {
        "endpoint": witness["endpoint"],
        "region": witness["region"],
        "bucket": witness["bucket"],
        "credentials_file": "/run/keys/witness-credentials.json",
        "ledger_id": journal["ledgerID"],
        "site": journal["site"],
        "epoch": journal["epoch"],
        "partitions": journal["partitions"],
        "path_style": True,
    }
    replicas = {
        "replicas": [
            {
                "region": region,
                "identity": "journal-replica-" + region,
                "endpoint": endpoint,
            }
            for region, endpoint in sorted(journal["replicas"].items())
        ]
    }
    result.append(
        object_secret(
            "privacy-journal-config",
            APP_NAMESPACE,
            {
                "replicas.json": encoded(replicas),
                "witness.json": encoded(config),
                "witness-credentials.json": encoded(
                    {
                        "access_key": witness["accessKey"],
                        "secret_key": witness["secretKey"],
                    }
                ),
            },
            metadata,
        )
    )
    control = data["storage"]["witnessControl"]
    result.append(
        object_secret(
            "privacy-journal-control",
            APP_NAMESPACE,
            {
                "witness.json": encoded(config),
                "witness-credentials.json": encoded(
                    {
                        "access_key": control["accessKey"],
                        "secret_key": control["secretKey"],
                    }
                ),
            },
            metadata,
        )
    )
    result.append(
        object_secret(
            "memoryplanet-public-tls",
            "istio-ingress",
            {"tls.crt": inputs.certificate, "tls.key": inputs.private_key},
            metadata,
            "kubernetes.io/tls",
        )
    )
    if data["registryAuth"] is not None:
        auth = data["registryAuth"]
        server = data["imageRegistry"].split("/", 1)[0]
        payload = encoded(
            {
                "auths": {
                    server: {
                        "auth": base64.b64encode(
                            (auth["username"] + ":" + auth["password"]).encode()
                        ).decode()
                    }
                }
            }
        )
        for namespace in (APP_NAMESPACE, DATA_NAMESPACE, "monitoring", "istio-system"):
            result.append(
                object_secret(
                    "registry-credentials",
                    namespace,
                    {".dockerconfigjson": payload},
                    metadata,
                    "kubernetes.io/dockerconfigjson",
                )
            )
    catalogues.unpack(result)  # Reject duplicate names before publishing a bundle.
    if any(
        sum(len(base64.b64decode(v, validate=True)) for v in secret["data"].values())
        > 512 << 10
        for secret in result
    ):
        raise ValueError("a projected Secret exceeds the conservative payload bound")
    return result


def public_variables(inputs: Inputs, metadata: dict) -> dict:
    data = inputs.data
    return {
        "recovery_epoch": metadata["recovery_epoch"],
        "initialize_placement": False,
        "public_hostname": data["publicHostname"],
        "image_registry": data["imageRegistry"],
        "image_tag": data["imageTag"],
        "image_pull_secrets": ["registry-credentials"] if data["registryAuth"] else [],
        "backup_s3_endpoint": data["storage"]["backup"]["endpoint"],
        "backup_s3_bucket": data["storage"]["backup"]["bucket"],
    }


def peers(
    state: Path, authority: Path, binary: str, inputs: Inputs, metadata: dict
) -> None:
    for region, endpoint in sorted(inputs.data["journal"]["replicas"].items()):
        identity = "journal-replica-" + region
        profile = Certificate(
            identity + "-tls",
            "memoryplanet-journal",
            identity,
            (urlsplit(endpoint).hostname,),
        )
        target = state / "peers" / region
        # No CA private key is exported to either regional peer.
        issue_certificate(
            target,
            authority / "authority/ca.crt",
            authority / "authority/ca.key",
            binary,
            profile,
            metadata,
        )
        write(target / "ca.crt", (authority / "authority/ca.crt").read_bytes())


def public_certificate(
    state: Path, binary: str, inputs: Inputs, environment: str
) -> None:
    cert, key = state / "public.crt", state / "public.key"
    write(cert, inputs.certificate)
    write(key, inputs.private_key)
    trust = ["-trusted", str(cert), "-partial_chain"] if environment == "dev" else []
    openssl(
        binary,
        "verify",
        *trust,
        "-untrusted",
        str(cert),
        "-purpose",
        "sslserver",
        "-verify_hostname",
        inputs.data["publicHostname"],
        str(cert),
    )
    openssl(binary, "x509", "-in", str(cert), "-checkend", str(7 * 86400), "-noout")
    if openssl(binary, "x509", "-in", str(cert), "-pubkey", "-noout") != openssl(
        binary, "pkey", "-in", str(key), "-pubout"
    ):
        raise ValueError("public TLS certificate does not match its private key")
    cert.unlink()
    key.unlink()


def validate_peers(state: Path, authority: Path, binary: str, inputs: Inputs) -> None:
    for region, endpoint in sorted(inputs.data["journal"]["replicas"].items()):
        identity = "journal-replica-" + region
        target = state / "peers" / region
        cert, key = target / "tls.crt", target / "tls.key"
        if read(target / "ca.crt") != read(authority / "authority/ca.crt"):
            raise ValueError("regional peer trust root disagrees with the authority")
        openssl(
            binary,
            "verify",
            "-CAfile",
            str(authority / "authority/ca.crt"),
            "-purpose",
            "sslserver",
            "-verify_hostname",
            urlsplit(endpoint).hostname,
            "-verify_email",
            identity + "@memoryplanet.local",
            str(cert),
        )
        openssl(
            binary, "x509", "-in", str(cert), "-checkend", str(30 * 86400), "-noout"
        )
        if openssl(binary, "x509", "-in", str(cert), "-pubkey", "-noout") != openssl(
            binary, "pkey", "-in", str(key), "-pubout"
        ):
            raise ValueError("regional peer certificate does not match its key")
        san = openssl(
            binary, "x509", "-in", str(cert), "-ext", "subjectAltName", "-noout"
        ).decode()
        identities = [
            part.strip()
            for part in san.partition("\n")[2].split(",")
            if part.strip().startswith("URI:")
        ]
        if identities != ["URI:spiffe://memoryplanet.local/service/" + identity]:
            raise ValueError("regional peer has an unexpected workload identity")


def peer_secrets(
    state: Path, metadata: dict, primary: list[dict], region: str
) -> list[dict]:
    """Export only a regional TLS leaf and optional pull credential, never authority keys."""
    if region not in {"ru-6", "ru-1"}:
        raise ValueError("unsupported journal region")
    target = state / "peers" / region
    resources = [
        object_secret(
            "journal-replica-tls",
            "memoryplanet-journal",
            {name: read(target / name) for name in ("tls.crt", "tls.key", "ca.crt")},
            metadata,
            "kubernetes.io/tls",
        )
    ]
    for item in primary:
        if (
            item["metadata"]["name"] == "registry-credentials"
            and item["metadata"]["namespace"] == APP_NAMESPACE
        ):
            secret = copy.deepcopy(item)
            secret["metadata"]["namespace"] = "memoryplanet-journal"
            resources.append(secret)
    for item in resources:
        item["metadata"]["labels"]["memoryplanet.io/region"] = region
    return resources
