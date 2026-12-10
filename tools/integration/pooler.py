#!/usr/bin/env python3
"""Check real transaction pooling, verified TLS and owner fencing on two primaries."""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import parse_qs, urlsplit, urlunsplit

import shards
from check import published_port
from pki import certificates, private_write
from redis_cluster import local_docker_only

ROOT = Path(__file__).resolve().parents[2]
POOLER_IMAGE = "ghcr.io/cloudnative-pg/pgbouncer:1.26.1@sha256:9f648625e11f67f5171f1edd31648c7d02a1a4a5e1b8adf7d4a9db30dce8c22b"


def remove_network(name, token):
    info = json.loads(shards.command("docker", "network", "inspect", name))[0]
    if info.get("Labels", {}).get(shards.LABEL) != token:
        raise RuntimeError("network does not belong to this pooler check")
    shards.command("docker", "network", "rm", name)


def start_pooler(
    stack,
    state,
    node,
    token,
    index,
    image,
    *,
    credential_file: Path,
    server_connections=1,
    trust=False,
):
    source = urlsplit(credential_file.read_text())
    database = source.path.removeprefix("/")
    if (
        source.scheme != "postgresql"
        or source.hostname != "127.0.0.1"
        or not re.fullmatch(r"[a-z][a-z0-9_]{0,62}", database)
        or not re.fullmatch(
            r"mp_(identity|memories|media|discovery|archives)_runtime",
            source.username or "",
        )
        or not re.fullmatch(r"[A-Za-z0-9_-]+", source.password or "")
        or parse_qs(source.query).get("sslmode") != ["verify-full"]
        or not credential_file.resolve().is_relative_to(state.resolve())
        or not 1 <= server_connections <= 16
    ):
        raise ValueError(
            "pooler requires private loopback runtime credentials and bounded server connections"
        )
    network = f"mp-pooler-net-{token}-{index}"
    shards.command(
        "docker", "network", "create", "--label", f"{shards.LABEL}={token}", network
    )
    stack.callback(remove_network, network, token)
    shards.owned(node["container"], token)
    shards.command(
        "docker",
        "network",
        "connect",
        "--alias",
        "postgres",
        network,
        node["container"],
    )
    stack.callback(
        shards.command, "docker", "network", "disconnect", network, node["container"]
    )
    directory = state / f"pooler-{index}"
    directory.mkdir(mode=0o700)
    for name in ("ca.pem", "cert.pem", "key.pem"):
        shutil.copyfile(state / "pki/postgres" / name, directory / name)
        (directory / name).chmod(0o600)
    private_write(directory / "users.txt", f'"{source.username}" "{source.password}"\n')
    private_write(
        directory / "pgbouncer.ini",
        "\n".join(
            [
                "[databases]",
                f"{database} = host=postgres port=5432 dbname={database}",
                "[pgbouncer]",
                "listen_addr=0.0.0.0",
                "listen_port=5432",
                "unix_socket_dir=",
                "pidfile=/tmp/pgbouncer.pid",
                "auth_type=" + ("trust" if trust else "scram-sha-256"),
                "auth_file=/run/pooler/users.txt",
                "pool_mode=transaction",
                "max_client_conn=30",
                f"default_pool_size={server_connections}",
                f"max_db_connections={server_connections}",
                "reserve_pool_size=0",
                "query_wait_timeout=2",
                "server_connect_timeout=2",
                "client_tls_sslmode=require",
                "client_tls_protocols=tlsv1.3",
                "client_tls_cert_file=/run/pooler/cert.pem",
                "client_tls_key_file=/run/pooler/key.pem",
                "server_tls_sslmode=verify-full",
                "server_tls_protocols=tlsv1.3",
                "server_tls_ca_file=/run/pooler/ca.pem",
                "max_prepared_statements=0",
                "log_connections=0",
                "log_disconnections=0",
                "log_stats=0",
                "",
            ]
        ),
    )
    name = f"mp-pooler-{token}-{index}"
    shards.command(
        "docker",
        "run",
        "-d",
        "--name",
        name,
        "--label",
        f"{shards.LABEL}={token}",
        "--network",
        network,
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--memory=128m",
        "--cpus=1",
        "--tmpfs",
        "/tmp:rw,mode=1777,size=8m",
        "-p",
        "127.0.0.1::5432",
        "-v",
        f"{directory}:/run/pooler:ro",
        image,
        "/run/pooler/pgbouncer.ini",
    )
    stack.callback(shards.cleanup, name, token)
    port = published_port(name, 5432)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        info = shards.owned(name, token)
        if not info["State"]["Running"]:
            raise RuntimeError("isolated PgBouncer stopped during startup")
        try:
            with socket.create_connection(("127.0.0.1", int(port)), timeout=0.2):
                break
        except OSError:
            time.sleep(0.1)
    else:
        raise RuntimeError("isolated PgBouncer did not open its listener")
    return urlunsplit(
        source._replace(
            netloc=f"{source.username}:{source.password}@127.0.0.1:{port}",
            path=source.path,
        )
    )


def run(postgres_image, pooler_image):
    local_docker_only()
    for image in (postgres_image, pooler_image):
        shards.command("docker", "image", "inspect", image)
    with tempfile.TemporaryDirectory(
        prefix="mp-pooler-check-"
    ) as temporary, ExitStack() as stack:
        state = Path(temporary)
        state.chmod(0o700)
        environment = os.environ | {"GOMAXPROCS": "2"}
        binary = state / "routing.test"
        shards.command(
            "go",
            "test",
            "-c",
            "-race",
            "-p",
            "2",
            "-tags=integration",
            "-o",
            str(binary),
            "./pkg/platform/shards",
            env=environment,
        )
        certificates(state, key_algorithm="ec-p256")
        token, epoch = secrets.token_hex(8), str(uuid.uuid4())
        nodes = [
            shards.start(stack, state, postgres_image, token, index, cohorts=False)
            for index in range(2)
        ]
        for node in nodes:
            shards.sql(
                node["container"],
                r"""CREATE DATABASE routing_core OWNER mp_discovery_owner;
REVOKE ALL ON DATABASE routing_core FROM PUBLIC;
GRANT CONNECT ON DATABASE routing_core TO mp_discovery_runtime,mp_discovery_migration;
\connect routing_core
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_discovery_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_discovery_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_discovery_runtime;
""",
            )
        entries = []
        inputs = []
        for index in range(2):
            original = urlsplit((state / f"node-{index}.runtime.dsn").read_text())
            path = state / f"node-{index}.pooler-input.dsn"
            private_write(path, urlunsplit(original._replace(path="/routing_core")))
            inputs.append(path)
        for index, node in enumerate(nodes):
            dsn = start_pooler(
                stack,
                state,
                node,
                token,
                index,
                pooler_image,
                credential_file=inputs[index],
            )
            filename = f"node-{index}.pooler.dsn"
            private_write(state / filename, dsn)
            entries.append({"id": node["id"], "dsn_file": filename})
        untrusted = start_pooler(
            stack,
            state,
            nodes[0],
            token,
            2,
            pooler_image,
            credential_file=inputs[0],
            trust=True,
        )
        private_write(state / "trust.pooler.dsn", untrusted)
        private_write(
            state / "shards.json",
            json.dumps(
                {
                    "format": 1,
                    "epoch": epoch,
                    "nodes": [{"id": node["id"]} for node in nodes],
                }
            ),
        )
        private_write(
            state / "poolers.json", json.dumps({"format": 1, "nodes": entries})
        )
        environment |= {
            "MP_TEST_SQL_SHARDS": str(state / "shards.json"),
            "MP_TEST_SQL_POOLERS": str(state / "poolers.json"),
        }
        result = subprocess.run(
            [
                str(binary),
                "-test.run=^TestTransactionPoolRuntime$",
                "-test.v",
                "-test.timeout=90s",
            ],
            cwd=ROOT,
            env=environment,
            text=True,
            capture_output=True,
            timeout=100,
        )
        print(result.stdout, end="", flush=True)
        if (
            result.returncode
            or "--- PASS: TestTransactionPoolRuntime" not in result.stdout
        ):
            raise RuntimeError("actual pooler integration failed")
        print(
            "Verified two real PgBouncer endpoints, TLS, SCRAM and owner transactions; no cloud resources used.",
            flush=True,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-image", required=True)
    parser.add_argument("--pooler-image", default=POOLER_IMAGE)
    args = parser.parse_args()
    try:
        run(args.postgres_image, args.pooler_image)
        return 0
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(str(error), flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
