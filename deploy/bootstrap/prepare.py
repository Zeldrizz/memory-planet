#!/usr/bin/env python3
"""Prepare private deployment credentials separately from Git and Terraform state."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

from files import directory, lock, sync_directory, sync_tree
from material import ANNOTATION, generate, validate
from rpc import certificates

ROOT = Path(__file__).resolve().parents[2]


def initialize(target: Path, environment: str, binary: str) -> tuple[dict, list[dict]]:
    with lock(target):
        if target.exists():
            directory(target)
            return validate(target, environment, binary)
        temporary = Path(
            tempfile.mkdtemp(prefix=f".{target.name}-preparing-", dir=target.parent)
        )
        try:
            generate(temporary, environment, binary)
            validate(temporary, environment, binary)
            sync_tree(temporary)
            os.rename(temporary, target)
            sync_directory(target.parent)
        finally:
            if temporary.exists():
                shutil.rmtree(temporary)
        return validate(target, environment, binary)


def kubectl(context: str, *arguments: str, body: dict | None = None):
    result = subprocess.run(
        ["kubectl", "--context", context, "--request-timeout=15s", *arguments],
        input=json.dumps(body) if body is not None else None,
        capture_output=True,
        text=True,
        timeout=30,
    )
    if result.returncode:
        # A Kubernetes validation error can echo the rejected Secret body.
        raise ValueError(
            f"Kubernetes operation {arguments[0]} failed in context {context}; inspect access and connectivity separately"
        )
    return json.loads(result.stdout) if result.stdout.strip() else None


def apply(context: str, metadata: dict, resources: list[dict]) -> tuple[int, int]:
    if not context or context.startswith("-") or any(c.isspace() for c in context):
        raise ValueError("an explicit Kubernetes context is required")
    configuration = kubectl(context, "config", "view", "--minify", "-o", "json")
    clusters = configuration.get("clusters", [])
    if len(clusters) != 1:
        raise ValueError("the selected context must resolve to one Kubernetes cluster")
    cluster = clusters[0]["cluster"]
    endpoint = urlsplit(cluster.get("server", ""))
    if (
        endpoint.scheme != "https"
        or not endpoint.hostname
        or endpoint.username is not None
        or endpoint.password is not None
        or cluster.get("insecure-skip-tls-verify")
    ):
        raise ValueError(
            "bootstrap Secrets require a verified HTTPS Kubernetes endpoint"
        )
    # Preflight the complete inventory before creating the first Secret. A
    # different bootstrap state must never overwrite credentials already in use.
    pending = []
    for namespace in sorted({item["metadata"]["namespace"] for item in resources}):
        value = kubectl(context, "get", "namespace", namespace, "-o", "json")
        labels = value["metadata"].get("labels", {})
        if (
            labels.get("memoryplanet.io/environment") != metadata["environment"]
            or labels.get("app.kubernetes.io/part-of") != "memoryplanet"
        ):
            raise ValueError(f"namespace {namespace} is not owned by this environment")
    for item in resources:
        owner = item["metadata"]
        existing = kubectl(
            context,
            "-n",
            owner["namespace"],
            "get",
            "secret",
            owner["name"],
            "--ignore-not-found",
            "-o",
            "json",
        )
        if existing is None:
            pending.append(item)
            continue
        annotations = existing["metadata"].get("annotations", {})
        if (
            annotations.get(ANNOTATION) != metadata["bootstrap_id"]
            or existing.get("type", "Opaque") != item["type"]
            or existing.get("data", {}) != item["data"]
        ):
            raise ValueError(
                f"existing Secret {owner['namespace']}/{owner['name']} differs; restore or reconcile its original state explicitly"
            )
    for item in pending:
        # CREATE, rather than apply/force, makes a concurrent creation fail with
        # a conflict. An interrupted run safely resumes with the same files.
        kubectl(context, "create", "-f", "-", "-o", "json", body=item)
    return len(pending), len(resources) - len(pending)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("initialize", "check", "apply", "prepare-rpc", "apply-rpc"))
    parser.add_argument("--environment", choices=("dev", "prod"), required=True)
    parser.add_argument(
        "--directory",
        type=Path,
        required=True,
        help="Private state directory outside the repository",
    )
    parser.add_argument("--openssl", default="openssl", help="OpenSSL 3 executable")
    parser.add_argument(
        "--context", help="Required only for applying Secrets to an explicit cluster"
    )
    args = parser.parse_args()
    os.umask(0o077)
    if args.directory.expanduser().is_symlink():
        parser.error("bootstrap directory must not be a symbolic link")
    target = args.directory.expanduser().resolve()
    if target.is_relative_to(ROOT):
        parser.error("bootstrap credentials must be stored outside the repository")
    if args.action in {"apply", "apply-rpc"} and not args.context:
        parser.error("--context is required for apply")
    if args.action not in {"apply", "apply-rpc"} and args.context:
        parser.error("--context only applies to the apply action")
    try:
        version = subprocess.run(
            [args.openssl, "version"], capture_output=True, text=True, timeout=5
        )
        if version.returncode or not version.stdout.startswith("OpenSSL 3."):
            raise ValueError(
                "OpenSSL 3 is required; select its executable with --openssl"
            )
        if args.action == "initialize":
            metadata, resources = initialize(target, args.environment, args.openssl)
        else:
            directory(target)
            with lock(target):
                metadata, resources = validate(target, args.environment, args.openssl)
                if args.action in {"prepare-rpc", "apply-rpc"}:
                    resources = certificates(target, args.openssl, metadata)
                if args.action in {"apply", "apply-rpc"}:
                    created, unchanged = apply(args.context, metadata, resources)
                    print(
                        f"Secrets created: {created}; unchanged: {unchanged}. No workloads or cloud resources were created."
                    )
                    return 0
        print(
            f"Private bootstrap state is valid for {args.environment}: {len(resources)} Secrets. No cluster was contacted."
        )
        print(f"Public recovery_epoch: {metadata['recovery_epoch']}")
        return 0
    except (OSError, ValueError, KeyError, subprocess.TimeoutExpired) as error:
        print(f"Bootstrap failed: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
