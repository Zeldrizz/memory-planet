#!/usr/bin/env python3
"""Seal or recover the original release's application keys with offline age."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import re
import subprocess
import tempfile
import uuid
from pathlib import Path

from files import directory, read, sync_directory, write
from material import APP_NAMESPACE, validate
from release_config import unique_fields

ROOT = Path(__file__).resolve().parents[2]
MAX_BYTES = 2 << 20
RINGS = {
    "identity": {"journal", "csrf", "mail"},
    "media": {"journal"},
    "memories": {"journal", "cursor"},
    "web-bff": {"cursor"},
}
KEY_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}")
RECIPIENT = re.compile(r"age1pq1[023456789acdefghjklmnpqrstuvwxyz]{1900,2100}")
ED25519_HEADER = bytes.fromhex("302a300506032b6570032100")


def parse(raw: bytes) -> dict:
    if len(raw) > MAX_BYTES:
        raise ValueError("key escrow input exceeds its byte limit")
    result = json.loads(raw, object_pairs_hook=unique_fields)
    if not isinstance(result, dict):
        raise ValueError("key escrow requires a JSON object")
    return result


def encoded(value: dict) -> bytes:
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode() + b"\n"


def identity(value: str) -> str:
    if not isinstance(value, str):
        raise ValueError("canonical source epoch required")
    result = uuid.UUID(value)
    if result.int == 0 or str(result) != value:
        raise ValueError("canonical source epoch required")
    return value


def inspect_bundle(value: dict, epoch: str, openssl: str) -> list[str]:
    if (
        value.keys() != {"format", "source_epoch", "rings", "signing"}
        or type(value["format"]) is not int
        or value["format"] != 1
        or identity(value["source_epoch"]) != identity(epoch)
        or not isinstance(value["rings"], dict)
        or value["rings"].keys() != RINGS.keys()
    ):
        raise ValueError("escrow lineage or key inventory mismatch")
    ids = []
    for service, purposes in RINGS.items():
        bundle = value["rings"][service]
        if not isinstance(bundle, dict) or bundle.keys() != purposes:
            raise ValueError("escrow key purpose inventory mismatch")
        for purpose, ring in bundle.items():
            if (
                not isinstance(ring, dict)
                or ring.keys() != {"Current", "Keys"}
                or not isinstance(ring["Keys"], dict)
                or not isinstance(ring["Current"], str)
                or ring["Current"] not in ring["Keys"]
            ):
                raise ValueError("invalid escrow keyring")
            for key_id, key in ring["Keys"].items():
                if (
                    not KEY_ID.fullmatch(key_id)
                    or not isinstance(key, str)
                    or len(base64.b64decode(key, validate=True)) != 32
                ):
                    raise ValueError("invalid escrow symmetric key")
                ids.append(f"{service}/{purpose}/{key_id}")
    sender = value["signing"]
    if (
        not isinstance(sender, dict)
        or sender.keys() != {"id", "pem"}
        or not isinstance(sender["id"], str)
        or not KEY_ID.fullmatch(sender["id"])
        or not isinstance(sender["pem"], str)
    ):
        raise ValueError("invalid Identity signing key envelope")
    secret = base64.b64decode(sender["pem"], validate=True)
    if len(secret) > 1024 or not secret.startswith(b"-----BEGIN PRIVATE KEY-----\n"):
        raise ValueError("Identity signing key must use unencrypted Ed25519 PKCS8 PEM")
    result = subprocess.run(
        [openssl, "pkey", "-pubout", "-outform", "DER"],
        input=secret,
        capture_output=True,
        timeout=15,
    )
    if (
        result.returncode
        or len(result.stdout) != 44
        or not result.stdout.startswith(ED25519_HEADER)
    ):
        raise ValueError("invalid Ed25519 Identity signing key")
    return sorted([*ids, f"identity/signing/{sender['id']}"])


def from_authority(path: Path, environment: str, openssl: str) -> dict:
    directory(path)
    metadata, resources = validate(path, environment, openssl)
    selected = {
        item["metadata"]["name"]: item["data"]
        for item in resources
        if item["metadata"]["namespace"] == APP_NAMESPACE
        and item["metadata"]["name"] in {f"{name}-keys" for name in RINGS}
    }
    rings = {
        service: parse(
            base64.b64decode(selected[f"{service}-keys"]["keys.json"], validate=True)
        )
        for service in RINGS
        if service != "web-bff"
    }
    rings["web-bff"] = {
        "cursor": parse(
            base64.b64decode(selected["web-bff-keys"]["cursor.json"], validate=True)
        )
    }
    return {
        "format": 1,
        "source_epoch": metadata["recovery_epoch"],
        "rings": rings,
        "signing": {
            "id": metadata["signing_key_id"],
            "pem": selected["identity-keys"]["signing-key.pem"],
        },
    }


def archive_bytes(age: str, args: list[str], payload: bytes) -> bytes:
    result = subprocess.run(
        [age, *args], input=payload, capture_output=True, timeout=30
    )
    if result.returncode or not 0 < len(result.stdout) <= MAX_BYTES:
        raise ValueError("age could not process the escrow archive")
    return result.stdout


def publish(path: Path, contents: bytes) -> None:
    directory(path.parent)
    with tempfile.TemporaryDirectory(prefix=".key-escrow-", dir=path.parent) as temp:
        source = Path(temp) / "payload"
        write(source, contents)
        os.link(source, path)
        sync_directory(path.parent)


def private_path(path: Path) -> Path:
    path = path.expanduser().absolute()
    resolved = path.resolve()
    if resolved != path or resolved.is_relative_to(ROOT):
        raise ValueError(
            "escrow files must be outside the repository without symbolic links"
        )
    return resolved


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--age", default="age")
    parser.add_argument("--openssl", default="openssl")
    actions = parser.add_subparsers(dest="action", required=True)
    seal = actions.add_parser("seal")
    inputs = seal.add_mutually_exclusive_group(required=True)
    inputs.add_argument("--authority", type=Path)
    inputs.add_argument("--key-bundle", type=Path)
    seal.add_argument("--environment", choices=("dev", "prod"))
    seal.add_argument("--recipient", required=True)
    seal.add_argument("--output", type=Path, required=True)
    recover = actions.add_parser("open")
    recover.add_argument("--input", type=Path, required=True)
    recover.add_argument("--identity", type=Path, required=True)
    recover.add_argument("--topology", type=Path, required=True)
    recover.add_argument("--output", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    try:
        if args.action == "seal":
            if not RECIPIENT.fullmatch(args.recipient):
                raise ValueError("a native post-quantum age recipient is required")
            if bool(args.authority) != bool(args.environment):
                raise ValueError("environment is required with authority only")
            if args.authority:
                bundle = from_authority(
                    private_path(args.authority), args.environment, args.openssl
                )
            else:
                bundle = parse(read(private_path(args.key_bundle), MAX_BYTES))
            keys = inspect_bundle(bundle, bundle["source_epoch"], args.openssl)
            ciphertext = archive_bytes(
                args.age, ["--encrypt", "--recipient", args.recipient], encoded(bundle)
            )
            publish(private_path(args.output), ciphertext)
        else:
            topology = parse(read(private_path(args.topology), MAX_BYTES))
            ciphertext = read(private_path(args.input), MAX_BYTES)
            key_file = private_path(args.identity)
            key_data = read(key_file, 16 << 10)
            # Only local age identities that require no plugin or prompt are accepted.
            entries = [
                line
                for line in key_data.splitlines()
                if line and not line.startswith(b"#")
            ]
            if len(entries) != 1 or not entries[0].startswith(b"AGE-SECRET-KEY-PQ-1"):
                raise ValueError(
                    "a private native post-quantum age identity is required"
                )
            bundle = parse(
                archive_bytes(
                    args.age, ["--decrypt", "--identity", str(key_file)], ciphertext
                )
            )
            keys = inspect_bundle(bundle, topology["source_epoch"], args.openssl)
            if keys != topology["key_ids"]:
                raise ValueError(
                    "escrow keys differ from the independently retained inventory"
                )
            if args.output:
                publish(private_path(args.output), encoded(bundle))
        print(
            json.dumps(
                {
                    "format": "age-v1",
                    "source_epoch": bundle["source_epoch"],
                    "key_ids": keys,
                    "sha256": hashlib.sha256(ciphertext).hexdigest(),
                    "bytes": len(ciphertext),
                }
            )
        )
    except (
        OSError,
        ValueError,
        UnicodeError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
    ) as error:
        # The error omits command arguments, provider paths and malformed key fields.
        parser.exit(1, f"key escrow refused ({type(error).__name__})\n")


if __name__ == "__main__":
    main()
