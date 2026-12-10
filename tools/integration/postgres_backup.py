#!/usr/bin/env python3
"""Exercise the shipped PostgreSQL/Barman image against disposable TLS S3.

This Linux-only check uses host networking solely to reach the fixture's
loopback S3 port. PostgreSQL listens on a Unix socket, never on a host TCP port.
No kubeconfig, application database, cloud credentials or existing volume is read.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import secrets
import subprocess
import tempfile
from contextlib import ExitStack
from pathlib import Path

from pki import private_write
from redis_cluster import local_docker_only
from witness_store import start_witness_store

ROOT = Path(__file__).resolve().parents[2]
LABEL = "memoryplanet.test.postgres-backup"


def remove_owned(name: str, token: str) -> None:
    result = subprocess.run(
        ["docker", "inspect", name], capture_output=True, text=True, timeout=15
    )
    if result.returncode:
        return
    state = json.loads(result.stdout)[0]
    if state["Config"].get("Labels", {}).get(LABEL) != token:
        raise RuntimeError("refusing to remove a foreign PostgreSQL container")
    subprocess.run(
        ["docker", "rm", "-f", "-v", name],
        check=True,
        capture_output=True,
        timeout=30,
    )


def run(directory: Path, image: str) -> dict:
    if platform.system() != "Linux":
        raise RuntimeError("this isolated loopback backup check requires Linux")
    local_docker_only()
    inspected = subprocess.run(
        ["docker", "image", "inspect", image, "--format", "{{.Id}}"],
        check=True,
        capture_output=True,
        text=True,
        timeout=15,
    )
    image_id = inspected.stdout.strip()
    if not image_id.startswith("sha256:") or len(image_id) != 71:
        raise RuntimeError("could not resolve the local PostgreSQL image")
    with ExitStack() as stack:
        binary = directory / "database-cut.test"
        stack.callback(binary.unlink, missing_ok=True)
        subprocess.run(
            [
                "go",
                "test",
                "-c",
                "-tags=integration",
                "-o",
                str(binary),
                "./pkg/platform/recoveryset",
            ],
            cwd=ROOT,
            env=os.environ | {"CGO_ENABLED": "0"},
            check=True,
            timeout=180,
        )
        binary.chmod(0o755)
        manifest = start_witness_store(stack, directory / "s3", tls=True)
        credentials = json.loads(manifest.read_text())
        credentials["ca_pem"] = Path(credentials.pop("ca_file")).read_text()
        token = secrets.token_hex(8)
        name = "mp-postgres-backup-" + token
        stack.callback(remove_owned, name, token)
        # Only the public test source is mounted. Credentials cross stdin and
        # live in the disposable container's private tmpfs, not Docker argv/env.
        try:
            completed = subprocess.run(
                [
                    "docker",
                    "run",
                    "--rm",
                    "--pull=never",
                    "-i",
                    "--name",
                    name,
                    "--label",
                    f"{LABEL}={token}",
                    "--network=host",
                    "--read-only",
                    "--cap-drop=ALL",
                    "--security-opt=no-new-privileges",
                    "--user=26:26",
                    "--memory=1g",
                    "--cpus=2",
                    "--pids-limit=128",
                    "--tmpfs",
                    "/work:rw,mode=1777,size=768m",
                    "--tmpfs",
                    "/tmp:rw,mode=1777,size=32m",
                    "--mount",
                    f"type=bind,src={ROOT / 'tools/integration/postgres_backup_case.py'},dst=/case.py,readonly",
                    "--mount",
                    f"type=bind,src={binary},dst=/database-cut.test,readonly",
                    "--entrypoint=python3",
                    image_id,
                    "/case.py",
                ],
                input=json.dumps(credentials),
                text=True,
                capture_output=True,
                timeout=300,
                check=False,
            )
        except subprocess.TimeoutExpired as error:
            raise RuntimeError(
                "isolated backup/restore exceeded five minutes"
            ) from error
        private_write(directory / "case-output.txt", completed.stdout)
        private_write(directory / "case-errors.txt", completed.stderr)
        if completed.returncode:
            raise RuntimeError(
                "backup/restore failed; inspect private case diagnostics"
            )
        result = json.loads(completed.stdout)
        if result.get("result") != "pass":
            raise RuntimeError("backup check did not produce affirmative evidence")
        result["image"] = {"reference": image, "id": image_id}
        private_write(directory / "result.json", json.dumps(result, indent=2) + "\n")
        return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--image", default="memoryplanet-cnpg-postgres:check")
    args = parser.parse_args()
    parent = args.state_dir.expanduser().resolve()
    parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.umask(0o077)
    directory = Path(tempfile.mkdtemp(prefix="postgres-backup-", dir=parent))
    result = run(directory, args.image)
    print(json.dumps({"evidence": str(directory), **result}, indent=2))


if __name__ == "__main__":
    main()
