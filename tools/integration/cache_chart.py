#!/usr/bin/env python3
"""Run the rendered Redis startup/probe scripts and its restricted TLS exporter."""

from __future__ import annotations

import argparse
import base64
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import ExitStack
from pathlib import Path

import yaml

from pki import certificates, private_write
from redis_cluster import command, local_docker_only, remove

ROOT = Path(__file__).resolve().parents[2]


def workload_files(state: Path, destination: Path, identity: str) -> None:
    destination.mkdir(mode=0o700)
    for source, target in {
        "cert.pem": "tls.crt",
        "key.pem": "tls.key",
        "ca.pem": "ca.crt",
    }.items():
        shutil.copyfile(state / "pki" / identity / source, destination / target)


def port(container: str, internal: int) -> int:
    host, value = command("docker", "port", container, f"{internal}/tcp").rsplit(":", 1)
    if host != "127.0.0.1":
        raise RuntimeError("rendered cache fixture must publish loopback ports only")
    return int(value)


def redis_cli(container: str, user: str, *args: str) -> str:
    return command(
        "docker",
        "exec",
        container,
        "sh",
        "-c",
        'user="$1"; shift; REDISCLI_AUTH="$(cat "/run/credentials/${user}-password")"; export REDISCLI_AUTH; '
        "exec redis-cli --raw --tls --cacert /run/server-tls/ca.crt --cert /run/server-tls/tls.crt "
        '--key /run/server-tls/tls.key --user "$user" -h localhost -p 6379 "$@"',
        "redis-cli",
        user,
        *args,
    )


def wait_health(container: str) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        result = subprocess.run(
            ["docker", "exec", container, "sh", "/etc/redis-config/health.sh", "ready"],
            capture_output=True,
            timeout=5,
        )
        if result.returncode == 0:
            return
        time.sleep(0.2)
    raise RuntimeError(
        "rendered Redis configuration did not pass its real readiness probe"
    )


def wait_metrics(address: int, exporter: str, secrets_to_redact: list[str]) -> str:
    deadline = time.monotonic() + 30
    raw = ""
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{address}/metrics", timeout=3
            ) as response:
                raw = response.read(2 << 20).decode()
            if "redis_up 1\n" in raw and any(
                line.startswith("redis_exporter_last_scrape_error")
                and line.rsplit(" ", 1)[-1] == "0"
                for line in raw.splitlines()
            ):
                return raw
        except (OSError, ValueError, urllib.error.URLError):
            pass
        time.sleep(0.25)
    status = "\n".join(
        line
        for line in raw.splitlines()
        if line.startswith(("redis_up ", "redis_exporter_last_scrape_error"))
    )
    logs = subprocess.run(
        ["docker", "logs", "--tail", "12", exporter],
        capture_output=True,
        text=True,
        timeout=5,
    )
    detail = status + "\n" + logs.stdout + logs.stderr
    for secret in secrets_to_redact:
        detail = detail.replace(secret, "[redacted]")
    raise RuntimeError(
        "rendered redis_exporter could not scrape with its restricted TLS credentials: "
        + detail[-3500:]
    )


def prepare_credentials(state: Path, bootstrap: Path | None) -> None:
    if bootstrap is None:
        certificates(state)
        workload_files(state, state / "server-tls", "redis")
        workload_files(state, state / "exporter-tls", "redis-exporter")
        credentials = state / "credentials"
        for name in ("discovery", "operator", "replicator", "health", "exporter"):
            private_write(credentials / f"{name}-password", secrets.token_urlsafe(32))
        private_write(
            state / "exporter-credentials/passwords.json",
            json.dumps(
                {
                    "rediss://exporter@localhost:6379": (
                        credentials / "exporter-password"
                    ).read_text(),
                }
            ),
        )
        return
    metadata = json.loads((bootstrap / "state.json").read_text())
    environment = metadata.get("environment")
    if environment not in {"dev", "prod"}:
        raise ValueError("bootstrap environment must be dev or prod")
    command(
        sys.executable,
        str(ROOT / "deploy/bootstrap/prepare.py"),
        "check",
        "--environment",
        environment,
        "--directory",
        str(bootstrap),
    )
    items = json.loads((bootstrap / "secrets.json").read_text())["items"]
    selected = {
        item["metadata"]["name"]: item["data"]
        for item in items
        if item["metadata"]["namespace"] == "memoryplanet-data"
    }
    for secret, directory in (
        ("redis-server-tls", "server-tls"),
        ("redis-exporter-tls", "exporter-tls"),
    ):
        for filename, value in selected[secret].items():
            private_write(
                state / directory / filename,
                base64.b64decode(value, validate=True).decode(),
            )
    for name in ("discovery", "operator", "replicator", "health", "exporter"):
        value = selected["redis-credentials"][f"{name}-password"]
        private_write(
            state / "credentials" / f"{name}-password",
            base64.b64decode(value, validate=True).decode(),
        )
    private_write(
        state / "exporter-credentials/passwords.json",
        base64.b64decode(
            selected["redis-credentials"]["exporter-passwords.json"], validate=True
        ).decode(),
    )


def run(bootstrap: Path | None = None) -> None:
    local_docker_only()
    if os.getuid() == 0:
        raise RuntimeError("run this fixture as an ordinary user")
    os.umask(0o077)
    chart = ROOT / "deploy/charts/cache"
    arguments = [
        "helm",
        "template",
        "cache",
        str(chart),
        "--namespace",
        "memoryplanet-data",
        "-f",
        str(chart / "values-dev.yaml"),
    ]
    common = list(yaml.safe_load_all(command(*arguments)))
    config = next(
        item["data"]
        for item in common
        if item["kind"] == "ConfigMap" and item["metadata"]["name"] == "redis-config"
    )
    zone = list(yaml.safe_load_all(command(*arguments, "--set", "role=zone")))
    pod = next(
        item["spec"]["template"]["spec"]
        for item in zone
        if item["kind"] == "StatefulSet"
    )
    server, exporter = pod["containers"]
    token = secrets.token_hex(6)
    redis_name, exporter_name = f"mp-cache-chart-{token}", f"mp-cache-exporter-{token}"
    with ExitStack() as stack:
        state = Path(
            stack.enter_context(tempfile.TemporaryDirectory(prefix="mp-cache-chart-"))
        )
        prepare_credentials(state, bootstrap)
        for key, value in config.items():
            private_write(state / "config" / key, value)
        credentials = state / "credentials"
        stack.callback(remove, "rm", "-f", redis_name)
        command(
            "docker",
            "run",
            "-d",
            "--name",
            redis_name,
            "--label",
            f"memoryplanet.test.cache-chart={token}",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--memory=768m",
            "--cpus=1",
            "--pids-limit=64",
            "--tmpfs",
            "/data:rw,mode=1777,size=32m",
            "--tmpfs",
            "/run/local:rw,mode=1777,size=16m",
            "-p",
            "127.0.0.1::6379",
            "-p",
            "127.0.0.1::9121",
            "-v",
            f"{state}/config:/etc/redis-config:ro",
            "-v",
            f"{credentials}:/run/credentials:ro",
            "-v",
            f"{state}/server-tls:/run/server-tls:ro",
            "--entrypoint",
            "sh",
            server["image"],
            "/etc/redis-config/start.sh",
        )
        wait_health(redis_name)
        stack.callback(remove, "rm", "-f", exporter_name)
        command(
            "docker",
            "run",
            "-d",
            "--name",
            exporter_name,
            "--label",
            f"memoryplanet.test.cache-chart={token}",
            "--network",
            f"container:{redis_name}",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--memory=128m",
            "--cpus=0.5",
            "--pids-limit=64",
            "-v",
            f"{state}/exporter-credentials:/run/exporter-credentials:ro",
            "-v",
            f"{state}/exporter-tls:/run/exporter-tls:ro",
            exporter["image"],
            *exporter["args"],
        )
        marker = "private-fixture-value-" + secrets.token_hex(8)
        if (
            redis_cli(
                redis_name,
                "discovery",
                "SET",
                "candidates:fixture",
                marker,
                "EX",
                "300",
            )
            != "OK"
        ):
            raise RuntimeError("Discovery could not write its permitted cache prefix")
        if "NOPERM" not in redis_cli(
            redis_name, "exporter", "GET", "candidates:fixture"
        ):
            raise RuntimeError("exporter could read cache values")
        metrics = wait_metrics(
            port(redis_name, 9121),
            exporter_name,
            [p.read_text() for p in credentials.glob("*-password")],
        )
        if marker in metrics:
            raise RuntimeError("private cache value appeared in metrics")
        for name in (
            "redis_memory_used_bytes",
            "redis_memory_max_bytes",
            "redis_evicted_keys_total",
            "redis_commands_processed_total",
        ):
            if not any(
                line.startswith(name + " ") or line.startswith(name + "{")
                for line in metrics.splitlines()
            ):
                raise RuntimeError(f"required Redis metric {name} is absent")
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port(redis_name, 9121)}/scrape?target=localhost:6379",
                timeout=3,
            ) as response:
                body = response.read(65536).decode()
                if (
                    "text/html" not in response.headers.get("Content-Type", "")
                    or "redis_up " in body
                ):
                    raise RuntimeError(
                        "redis_exporter unexpectedly exposed the arbitrary-target scrape endpoint"
                    )
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
        print(
            "Rendered Redis startup and readiness passed. The pinned exporter scraped real TLS Redis with its own restricted user; no key values or arbitrary-target scrape endpoint are exposed.",
            flush=True,
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bootstrap-directory",
        type=Path,
        help="Use prepared deployment certificates and credentials in the isolated fixture",
    )
    options = parser.parse_args()
    for binary in ("docker", "helm", "openssl"):
        if shutil.which(binary) is None:
            parser.error(f"{binary} is required")
    try:
        run(
            options.bootstrap_directory.resolve()
            if options.bootstrap_directory
            else None
        )
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
        print(f"Rendered cache check failed: {error}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
