#!/usr/bin/env python3
"""Verify Media recovery on two disposable PostgreSQL TLS primaries."""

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
    parser.add_argument("--control-restore", action="store_true", help="verify quota and archive state without S3")
    args = parser.parse_args()
    case = "TestMediaControlRestore" if args.control_restore else "TestRoutedMediaReplication"
    prefix = "media-control-" if args.control_restore else "media-replication-"
    args.state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    state = Path(tempfile.mkdtemp(prefix=prefix, dir=args.state_dir))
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
        stack.callback(binary.unlink, missing_ok=True)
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
        scope = "two local PostgreSQL TLS primaries"
        env = os.environ | {
            "MP_TEST_SQL_SHARDS": str(state / "shards.json"),
            "GOMAXPROCS": "2",
        }
        if not args.control_restore:
            manifest = start_witness_store(stack, state / "s3", tls=True)
            config = json.loads(manifest.read_text())
            env.update(MP_TEST_WITNESS_STORE=str(manifest), SSL_CERT_FILE=config["ca_file"])
            scope += " and local versioned TLS S3"
        completed = subprocess.run(
            [
                str(binary),
                "-test.v",
                f"-test.run=^{case}$",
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
            or f"--- PASS: {case}" not in output
            or "--- SKIP:" in output
        ):
            raise RuntimeError(
                f"{case} failed; private diagnostics: {state / 'test-output.txt'}"
            )
        private_write(
            state / "result.json",
            json.dumps(
                {
                    "result": "pass",
                    "scope": scope,
                    "test": case,
                },
                indent=2,
            ),
        )
        print(output)
    print(f"Evidence: {state}")


if __name__ == "__main__":
    main()
