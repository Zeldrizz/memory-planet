#!/usr/bin/env python3
"""Run only the changed warm-copy path on two disposable TLS primaries and S3."""

import argparse
import json
import os
import secrets
import subprocess
import tempfile
import uuid
from contextlib import ExitStack
from pathlib import Path

from pki import certificates, private_write
from shards import ROOT, command, start
from witness_store import start_witness_store


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--postgres-image", default="memoryplanet-cnpg-postgres:check")
    args = parser.parse_args()
    args.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    state = Path(tempfile.mkdtemp(prefix="media-replication-", dir=args.state_dir))
    os.umask(0o077)
    binary = state / "media.test"
    command(
        "go",
        "test",
        "-c",
        "-race",
        "-tags=integration",
        "-o",
        str(binary),
        "./services/media/internal/postgres",
        timeout=180,
    )
    with ExitStack() as stack:
        certificates(state, key_algorithm="ec-p256")
        token = secrets.token_hex(8)
        nodes = [
            start(
                stack,
                state,
                args.postgres_image,
                token,
                index,
                cohorts=False,
                max_connections=30,
            )
            for index in range(2)
        ]
        private_write(
            state / "shards.json",
            json.dumps({"format": 1, "epoch": str(uuid.uuid4()), "nodes": nodes}),
        )
        manifest = start_witness_store(stack, state / "s3", tls=True)
        config = json.loads(manifest.read_text())
        env = os.environ | {
            "MP_TEST_SQL_SHARDS": str(state / "shards.json"),
            "MP_TEST_WITNESS_STORE": str(manifest),
            "SSL_CERT_FILE": config["ca_file"],
            "GOMAXPROCS": "2",
        }
        completed = subprocess.run(
            [
                str(binary),
                "-test.v",
                "-test.run=^TestRoutedMediaReplication$",
                "-test.timeout=120s",
            ],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=150,
        )
        output = completed.stdout + completed.stderr
        private_write(state / "test-output.txt", output)
        if (
            completed.returncode
            or "--- PASS: TestRoutedMediaReplication" not in output
            or "--- SKIP:" in output
        ):
            raise RuntimeError(
                f"actual replication failed; private diagnostics: {state / 'test-output.txt'}"
            )
        private_write(
            state / "result.json",
            json.dumps(
                {
                    "result": "pass",
                    "scope": "two local PostgreSQL TLS primaries + actual versioned TLS S3, not separate cloud regions",
                    "test": "TestRoutedMediaReplication",
                },
                indent=2,
            ),
        )
        print(output)
    print(f"Evidence: {state}")


if __name__ == "__main__":
    main()
