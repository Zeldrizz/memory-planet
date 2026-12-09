"""Start a disposable loopback-only S3 fixture with private credentials.

Single-node setup follows the Garage quick-start documentation:
https://garagehq.deuxfleurs.fr/documentation/quick-start/
This fixture tests object semantics, not replicated storage or regional recovery.
"""

from __future__ import annotations

import json
import os
import secrets
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path

from pki import private_write
from redis_cluster import local_docker_only

IMAGE = "dxflrs/garage:v2.3.0@sha256:866bd13ed2038ba7e7190e840482bc27234c4afaf77be8cfa439ae088c1e4690"
LABEL = "memoryplanet.test.object-store"


def command(*args: str) -> str:
    result = subprocess.run(args, check=True, text=True, capture_output=True, timeout=30)
    return result.stdout.strip()


def cleanup(name: str, token: str) -> None:
    try:
        state = json.loads(command("docker", "inspect", name))[0]
        if state["Config"].get("Labels", {}).get(LABEL) != token:
            raise RuntimeError("refusing to alter an object store outside this fixture")
        command("docker", "rm", "-f", "-v", name)
    except (OSError, RuntimeError, subprocess.SubprocessError):
        print("Could not clean the object-store fixture; inspect its test label.", flush=True)


def start_object_store(stack: ExitStack, directory: Path) -> Path:
    local_docker_only()
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    token = secrets.token_hex(8)
    name = f"mp-object-store-{token}"
    bucket = f"fixture-{token}"
    access, secret = "GK" + secrets.token_hex(16), secrets.token_hex(32)
    private_write(
        directory / "garage.toml",
        '\n'.join([
            'metadata_dir = "/var/lib/garage/meta"',
            'data_dir = "/var/lib/garage/data"',
            'db_engine = "sqlite"',
            'replication_factor = 1',
            'rpc_bind_addr = "127.0.0.1:3901"',
            'rpc_public_addr = "127.0.0.1:3901"',
            f'rpc_secret = "{secrets.token_hex(32)}"',
            '[s3_api]',
            's3_region = "fixture"',
            'api_bind_addr = "0.0.0.0:3900"',
            'root_domain = ".s3.fixture.localhost"',
            '',
        ]),
    )
    private_write(
        directory / "garage.env",
        f"GARAGE_DEFAULT_ACCESS_KEY={access}\nGARAGE_DEFAULT_SECRET_KEY={secret}\nGARAGE_DEFAULT_BUCKET={bucket}\n",
    )
    command(
        "docker", "run", "--rm", "-d", "--name", name,
        "--label", f"{LABEL}={token}",
        "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
        "--user", f"{os.getuid()}:{os.getgid()}",
        "--memory=256m", "--cpus=1",
        "--tmpfs", "/var/lib/garage:rw,mode=1777,size=128m",
        "--tmpfs", "/tmp:rw,mode=1777,size=16m",
        "-p", "127.0.0.1::3900",
        "-v", f"{directory}/garage.toml:/etc/garage.toml:ro",
        "--env-file", str(directory / "garage.env"),
        "--entrypoint", "/garage", IMAGE,
        "server", "--single-node", "--default-bucket",
    )
    stack.callback(cleanup, name, token)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        probe = subprocess.run(
            ["docker", "exec", name, "/garage", "bucket", "info", bucket],
            capture_output=True, timeout=5,
        )
        if probe.returncode == 0:
            break
        time.sleep(0.1)
    else:
        raise RuntimeError("isolated S3 bucket did not become ready")
    published = command("docker", "port", name, "3900/tcp")
    host, separator, port = published.partition(":")
    if host != "127.0.0.1" or separator != ":" or not port.isdigit():
        raise RuntimeError("S3 fixture requires exactly one loopback port")
    manifest = directory / "object-store.json"
    private_write(manifest, json.dumps({
        "endpoint": f"http://127.0.0.1:{port}",
        "region": "fixture", "bucket": bucket,
        "access_key": access, "secret_key": secret,
    }))
    return manifest
