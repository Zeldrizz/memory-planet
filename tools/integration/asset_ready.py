#!/usr/bin/env python3
"""Verify ready-event delivery and fenced attachment refresh on native TLS stores."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import subprocess
import tempfile
import uuid
from contextlib import ExitStack
from pathlib import Path

from check import NATS_IMAGE, broker_configuration, published_port
from pki import certificates, private_write
from redis_cluster import local_docker_only
from shards import LABEL, cleanup, command, sql, start

ROOT = Path(__file__).resolve().parents[2]
CASES = {
    "memories": ("TestRoutedAssetReadyInboxAndFencedRefresh", "TestRoutedUploads"),
    "media": (
        "TestRoutedReadyAssetOwnerGenerationAndEpoch",
        "TestRoutedAttachmentBindingDelivery",
    ),
}


def start_broker(stack: ExitStack, state: Path, token: str, epoch: str) -> str:
    name = f"mp-asset-ready-{token}-nats"
    private_write(
        state / "nats.conf",
        json.dumps(broker_configuration({"recovery_epoch": epoch})),
    )
    stack.callback(cleanup, name, token)
    command(
        "docker",
        "run",
        "-d",
        "--name",
        name,
        "--label",
        f"{LABEL}={token}",
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--memory=128m",
        "--cpus=1",
        "--tmpfs",
        "/data:rw,mode=1777,size=256m",
        "-p",
        "127.0.0.1::4222",
        "-v",
        f"{state}/nats.conf:/etc/nats/nats.conf:ro",
        "-v",
        f"{state}/pki/nats:/run/workload:ro",
        NATS_IMAGE,
        "-c",
        "/etc/nats/nats.conf",
    )
    return f"tls://127.0.0.1:{published_port(name, 4222)}"


def run(image: str) -> None:
    local_docker_only()
    if os.getuid() == 0:
        raise RuntimeError("run this fixture as an ordinary user")
    os.umask(0o077)
    with ExitStack() as stack:
        state = Path(
            stack.enter_context(tempfile.TemporaryDirectory(prefix="mp-asset-ready-"))
        )
        binaries = {}
        for service, cases in CASES.items():
            binary = state / f"{service}.test"
            command(
                "go",
                "test",
                "-c",
                "-race",
                "-tags=integration",
                "-p",
                "1",
                "-o",
                str(binary),
                f"./services/{service}/internal/postgres",
                timeout=180,
            )
            listed = command(str(binary), f"-test.list=^({'|'.join(cases)})$")
            if set(listed.splitlines()) != set(cases):
                raise RuntimeError("required ready-event test is absent")
            binaries[service] = binary
        certificates(state, key_algorithm="ec-p256")
        token, epoch = secrets.token_hex(8), str(uuid.uuid4())
        nodes = [start(stack, state, image, token, i, cohorts=False) for i in range(2)]
        # Empty service databases already contain only their owned schemas and
        # runtime grants. Clone those, including Memories' PostGIS extension;
        # feature migrations are applied by the Go fixtures themselves.
        for node in nodes:
            for service, suffixes in {
                "memories": ("ready", "uploads"),
                "media": ("ready", "binding"),
            }.items():
                for suffix in suffixes:
                    sql(
                        node["container"],
                        f"""
CREATE DATABASE mp_{service}_{suffix} TEMPLATE mp_{service} OWNER mp_{service}_owner;
REVOKE ALL ON DATABASE mp_{service}_{suffix} FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_{service}_{suffix} TO mp_{service}_runtime,mp_{service}_migration;
""",
                    )
        private_write(
            state / "shards.json",
            json.dumps({"format": 1, "epoch": epoch, "nodes": nodes}),
        )
        env = os.environ | {
            "GOMAXPROCS": "2",
            "MP_RECOVERY_EPOCH": epoch,
            "MP_TEST_SQL_SHARDS": str(state / "shards.json"),
            "MP_FIXTURE_DIR": str(state),
            "MP_TEST_NATS_URL": start_broker(stack, state, token, epoch),
        }
        command("go", "run", "./tools/integration/broker.go", env=env, timeout=90)
        for service, binary in binaries.items():
            subprocess.run(
                [
                    str(binary),
                    "-test.v",
                    "-test.count=1",
                    "-test.timeout=90s",
                    f"-test.run=^({'|'.join(CASES[service])})$",
                ],
                cwd=ROOT,
                env=env,
                check=True,
                timeout=120,
            )
    print(
        "Attachment-event delivery, owner routing, lease fencing, binding receipts and ready-descriptor scope passed.",
        flush=True,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--postgres-image",
        required=True,
        help="Locally built deploy/images/postgresql.Dockerfile image",
    )
    args = parser.parse_args()
    try:
        run(args.postgres_image)
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(str(error), flush=True)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
