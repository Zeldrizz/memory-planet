#!/usr/bin/env python3
"""Assemble, verify and install an initial release's private configuration.

The offline authority stays in the original bootstrap directory. Terraform
receives only public variables; the Kubernetes API receives Secrets separately.
This command never opens a database or creates paid cloud resources.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

from files import directory, lock, read, sync_directory, sync_tree, write
from material import validate as validate_bootstrap
from prepare import apply, kubectl
from release_config import (
    Inputs,
    load,
    obj,
    validate_cloud_storage,
    validate_map_style,
    validate_peer_placement,
)
from release_material import (
    peers,
    peer_secrets,
    primary_secrets,
    public_certificate,
    public_variables,
    validate_peers,
)

ROOT = Path(__file__).resolve().parents[2]
def release_files(inputs: Inputs) -> set[str]:
    return {"secrets.json", "platform.tfvars.json"} | {
        f"peers/{region}/{name}"
        for region in inputs.data["journal"]["replicas"]
        for name in ("tls.crt", "tls.key", "ca.crt", "secrets.json")
    }



def digest(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def validate(
    target: Path,
    inputs: Inputs,
    base_metadata: dict,
    base: list[dict],
    authority: Path,
    binary: str,
    *,
    verify_crypto: bool = True,
) -> tuple[dict, list[dict]]:
    validate_map_style(inputs, base_metadata["environment"])
    validate_peer_placement(inputs, base_metadata["environment"])
    directory(target)
    metadata = obj(
        json.loads(read(target / "state.json")),
        {
            "format",
            "environment",
            "bootstrap_id",
            "base_digest",
            "inputs_digest",
            "files",
        },
        "private release state",
    )
    if (
        metadata.keys()
        != {
            "format",
            "environment",
            "bootstrap_id",
            "base_digest",
            "inputs_digest",
            "files",
        }
        or metadata["format"] != 2
        or type(metadata["format"]) is not int
    ):
        raise ValueError("unsupported private release state")
    if (
        metadata["base_digest"] != digest(base_metadata)
        or metadata["inputs_digest"] != inputs.digest
        or metadata["bootstrap_id"] != base_metadata["bootstrap_id"]
        or metadata["environment"] != base_metadata["environment"]
    ):
        raise ValueError(
            "release inputs or authority changed; existing configuration was not replaced"
        )
    if not isinstance(metadata["files"], dict) or metadata["files"].keys() != release_files(inputs):
        raise ValueError("private release inventory is incomplete")
    for name, expected in metadata["files"].items():
        relative = Path(name)
        if any((target / parent).is_symlink() for parent in relative.parents):
            raise ValueError("private release must not contain symbolic links")
        if hashlib.sha256(read(target / relative)).hexdigest() != expected:
            raise ValueError("private release files changed or are incomplete")
    bundle = json.loads(read(target / "secrets.json"))
    if (
        not isinstance(bundle, dict)
        or bundle.keys() != {"apiVersion", "kind", "items"}
        or bundle["apiVersion"] != "v1"
        or bundle["kind"] != "List"
    ):
        raise ValueError("invalid private release Secret bundle")
    # Recompute deterministic projections: editing a file and its hash cannot
    # silently change a database password, grant set or recovery epoch.
    if bundle["items"] != primary_secrets(inputs, base_metadata, base) or json.loads(
        read(target / "platform.tfvars.json")
    ) != public_variables(inputs, base_metadata):
        raise ValueError("release projections disagree with their original inputs")
    for region in sorted(inputs.data["journal"]["replicas"]):
        if json.loads(read(target / "peers" / region / "secrets.json")) != peer_bundle(
            target, base_metadata, bundle["items"], region
        ):
            raise ValueError(
                "regional Secret projection disagrees with its source certificate"
            )
    if verify_crypto:
        with tempfile.TemporaryDirectory(
            prefix=".release-check-", dir=target.parent
        ) as temporary:
            public_certificate(
                Path(temporary), binary, inputs, base_metadata["environment"]
            )
        validate_peers(target, authority, binary, inputs)
    return metadata, bundle["items"]


def assemble(
    target: Path,
    authority: Path,
    inputs: Inputs,
    environment: str,
    binary: str,
    *,
    initial_placement: bool = False,
) -> tuple[dict, list[dict]]:
    validate_map_style(inputs, environment)
    validate_peer_placement(inputs, environment)
    if target.is_symlink():
        raise ValueError("release directory must not be a symbolic link")
    directory(authority)
    base_metadata, base = validate_bootstrap(authority, environment, binary)
    with lock(target):
        if target.exists():
            return validate(target, inputs, base_metadata, base, authority, binary)
        if not initial_placement:
            raise ValueError(
                "--initial-placement is required before generating a new complete bucket map"
            )
        temporary = Path(
            tempfile.mkdtemp(prefix=f".{target.name}-preparing-", dir=target.parent)
        )
        try:
            public_certificate(temporary, binary, inputs, environment)
            resources = primary_secrets(inputs, base_metadata, base)
            write(
                temporary / "secrets.json",
                json.dumps(
                    {"apiVersion": "v1", "kind": "List", "items": resources}, indent=2
                )
                + "\n",
            )
            write(
                temporary / "platform.tfvars.json",
                json.dumps(public_variables(inputs, base_metadata), indent=2) + "\n",
            )
            peers(temporary, authority, binary, inputs, base_metadata)
            for region in sorted(inputs.data["journal"]["replicas"]):
                write(
                    temporary / "peers" / region / "secrets.json",
                    json.dumps(
                        peer_bundle(temporary, base_metadata, resources, region),
                        indent=2,
                    )
                    + "\n",
                )
            metadata = {
                "format": 2,
                "environment": environment,
                "bootstrap_id": base_metadata["bootstrap_id"],
                "base_digest": digest(base_metadata),
                "inputs_digest": inputs.digest,
                "files": {
                    name: hashlib.sha256(read(temporary / name)).hexdigest()
                    for name in sorted(release_files(inputs))
                },
            }
            write(temporary / "state.json", json.dumps(metadata, indent=2) + "\n")
            validate(
                temporary,
                inputs,
                base_metadata,
                base,
                authority,
                binary,
                verify_crypto=False,
            )
            sync_tree(temporary)
            os.rename(temporary, target)
            sync_directory(target.parent)
        finally:
            if temporary.exists():
                shutil.rmtree(temporary)
        return metadata, resources


def peer_bundle(state: Path, metadata: dict, primary: list[dict], region: str) -> dict:
    return {
        "apiVersion": "v1",
        "kind": "List",
        "items": peer_secrets(state, metadata, primary, region),
    }


def require_peer_region(context: str, region: str) -> None:
    namespace = kubectl(
        context, "get", "namespace", "memoryplanet-journal", "-o", "json"
    )
    if namespace["metadata"].get("labels", {}).get("memoryplanet.io/region") != region:
        raise ValueError("selected cluster does not own the requested journal region")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("assemble", "check", "apply"))
    parser.add_argument("--environment", required=True, choices=("dev", "prod"))
    parser.add_argument("--authority", required=True, type=Path)
    parser.add_argument("--inputs", required=True, type=Path)
    parser.add_argument("--directory", required=True, type=Path)
    parser.add_argument("--openssl", default="openssl")
    parser.add_argument("--initial-placement", action="store_true")
    parser.add_argument("--context")
    parser.add_argument(
        "--cloud-inputs",
        type=Path,
        help="Public storage_release_inputs JSON from the cloud state; required for apply",
    )
    parser.add_argument(
        "--peer-region",
        choices=("ru-6", "ru-1"),
        help="Apply only one regional peer bundle, never application credentials",
    )
    args = parser.parse_args()
    os.umask(0o077)
    for path in (
        args.authority,
        args.inputs,
        args.directory,
        *((args.cloud_inputs,) if args.cloud_inputs else ()),
    ):
        if path.expanduser().is_symlink() or path.expanduser().resolve().is_relative_to(
            ROOT
        ):
            parser.error(
                "private inputs, authority and release must stay outside the repository without symlinks"
            )
    authority, target = (
        args.authority.expanduser().resolve(),
        args.directory.expanduser().resolve(),
    )
    if (
        authority == target
        or authority.is_relative_to(target)
        or target.is_relative_to(authority)
    ):
        parser.error("authority and release directories must be separate")
    if (args.action == "apply") != bool(args.context):
        parser.error("--context is required exactly for apply")
    if args.action == "apply" and not args.cloud_inputs:
        parser.error("--cloud-inputs is required before installing runtime credentials")
    if args.peer_region and args.action != "apply":
        parser.error("--peer-region only applies to apply")
    if args.initial_placement and args.action != "assemble":
        parser.error("--initial-placement only applies to assemble")
    try:
        inputs = load(args.inputs.expanduser().resolve())
        if args.cloud_inputs:
            validate_cloud_storage(
                inputs,
                args.cloud_inputs.expanduser().resolve(),
                require_map_origin=args.environment == "prod" and args.peer_region is None,
                require_prod_layout=args.environment == "prod",
            )
        if args.action == "assemble":
            metadata, resources = assemble(
                target,
                authority,
                inputs,
                args.environment,
                args.openssl,
                initial_placement=args.initial_placement,
            )
        else:
            directory(authority)
            base_metadata, base = validate_bootstrap(
                authority, args.environment, args.openssl
            )
            with lock(target):
                metadata, resources = validate(
                    target, inputs, base_metadata, base, authority, args.openssl
                )
                if args.action == "apply":
                    cluster_region = args.peer_region or "ru-6"
                    require_peer_region(args.context, cluster_region)
                    selected = [] if args.peer_region else list(resources)
                    if cluster_region in inputs.data["journal"]["replicas"]:
                        selected.extend(json.loads(
                            read(target / "peers" / cluster_region / "secrets.json")
                        )["items"])
                    elif args.peer_region:
                        raise ValueError("the environment has no replica in the requested Kubernetes cluster")
                    created, unchanged = apply(args.context, metadata, selected)
                    print(f"Secrets created: {created}; unchanged: {unchanged}.")
                    return 0
        print(
            f"Private initial release is valid for {args.environment}: {len(resources)} Secrets. No cluster was contacted."
        )
        print(
            "Regional Secret bundles are prepared; deployment and readiness remain separate checks."
        )
        return 0
    except (OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        # Never include Kubernetes/OpenSSL stderr or a decoded Secret in errors.
        print(f"Release preparation failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
