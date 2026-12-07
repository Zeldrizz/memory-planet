#!/usr/bin/env python3
"""Check the native TLS Redis Cluster adapter with a real primary failure."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import shutil
import socket
import subprocess
import tempfile
import time
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path

from check import REDIS_IMAGE
from pki import certificates, private_write

ROOT = Path(__file__).resolve().parents[2]
LABEL = "memoryplanet.test.redis-cluster"


def command(*args: str, **kwargs) -> str:
    result = subprocess.run(
        args,
        text=True,
        capture_output=True,
        timeout=kwargs.pop("timeout", 30),
        **kwargs,
    )
    if result.returncode:
        # Redis output can include configuration paths. Credentials are never
        # command arguments, and raw container logs are deliberately not dumped.
        raise RuntimeError(f"{args[0]} failed: {result.stderr[-1200:]}")
    return result.stdout.strip()


def local_docker_only() -> None:
    endpoint = os.environ.get("DOCKER_HOST")
    if not endpoint or os.environ.get("DOCKER_CONTEXT"):
        endpoint = json.loads(
            command(
                "docker",
                "context",
                "inspect",
                "--format",
                "{{json .Endpoints.docker.Host}}",
            )
        )
    if not endpoint.startswith(("unix://", "npipe://")):
        raise RuntimeError("this fault-injection check requires a local Docker socket")


def remove(*args: str) -> None:
    subprocess.run(["docker", *args], capture_output=True, timeout=30)


@dataclass(frozen=True)
class Node:
    container: str
    port: int
    peer_ip: str

    def cli(self, *args: str) -> str:
        return command(
            "docker",
            "exec",
            self.container,
            "sh",
            "-c",
            'REDISCLI_AUTH="$(cat /run/credentials/operator-password)" '
            "exec redis-cli --raw --tls --cacert /run/workload/ca.pem "
            "--cert /run/workload/cert.pem --key /run/workload/key.pem "
            '--user operator -h 127.0.0.1 -p "$@"',
            "redis-cli",
            str(self.port),
            *args,
        )


def allocate_ports(stack: ExitStack, count: int) -> list[socket.socket]:
    # Keep reservations until each corresponding container starts. Host ports
    # equal advertised ports; clients never need to route to Docker bridge IPs.
    sockets = []
    for _ in range(count):
        for attempt in range(256):
            listener = socket.socket()
            try:
                listener.bind(("127.0.0.1", 20000 + secrets.randbelow(25000)))
            except OSError:
                listener.close()
                continue
            stack.callback(listener.close)
            sockets.append(listener)
            break
        else:
            raise RuntimeError("could not reserve local Redis test ports")
    return sockets


def credentials(state: Path) -> None:
    password, operator = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    private_write(state / "credentials/discovery-password", password)
    private_write(state / "credentials/operator-password", operator)
    fixture_operator, replicator = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    private_write(state / "credentials/fixture-operator-password", fixture_operator)
    private_write(state / "credentials/replicator-password", replicator)
    private_write(state / "cache-signing-key", secrets.token_hex(32))
    private_write(
        state / "credentials/users.acl",
        "user default off\n"
        "user discovery on #"
        + hashlib.sha256(password.encode()).hexdigest()
        + " ~candidates:* +getrange +set +ping +hello +cluster|slots\n"
        "user operator on #"
        + hashlib.sha256(operator.encode()).hexdigest()
        + " +ping +hello +info +dbsize +cluster|myid +cluster|nodes +cluster|info +cluster|meet +cluster|addslotsrange +cluster|replicate +cluster|failover\n"
        + "user replicator on #"
        + hashlib.sha256(replicator.encode()).hexdigest()
        + " +psync +replconf +ping\n"
        + "user fixture-operator on #"
        + hashlib.sha256(fixture_operator.encode()).hexdigest()
        + " ~* +@all\n",
    )


def start_node(
    stack: ExitStack,
    state: Path,
    network: str,
    token: str,
    index: int,
    reservation: socket.socket,
) -> Node:
    port = reservation.getsockname()[1]
    directory = state / f"node-{index}"
    directory.mkdir(mode=0o700)
    data = directory / "data"
    data.mkdir(mode=0o700)
    private_write(
        directory / "redis.conf",
        "\n".join(
            [
                "bind 0.0.0.0",
                "port 0",
                f"tls-port {port}",
                'tls-protocols "TLSv1.3"',
                "tls-auth-clients yes",
                "tls-cert-file /run/workload/cert.pem",
                "tls-key-file /run/workload/key.pem",
                "tls-ca-cert-file /run/workload/ca.pem",
                "tls-expected-peer-name redis",
                "tls-cluster yes",
                "tls-replication yes",
                "cluster-enabled yes",
                "cluster-allow-replica-migration no",
                "cluster-config-file /data/nodes.conf",
                "cluster-node-timeout 1000",
                "cluster-announce-hostname localhost",
                "cluster-preferred-endpoint-type hostname",
                f"cluster-announce-tls-port {port}",
                f"cluster-announce-bus-port {port + 10000}",
                "aclfile /run/credentials/users.acl",
                "masteruser replicator",
                "masterauth " + (state / "credentials/replicator-password").read_text(),
                "maxmemory 64mb",
                "maxmemory-policy allkeys-lru",
                'save ""',
                "appendonly no",
                "repl-diskless-sync yes",
                "repl-diskless-sync-delay 0",
                "dir /data",
                "",
            ]
        ),
    )
    name = f"mp-cache-cluster-{token}-{index}"
    stack.callback(remove, "rm", "-f", name)
    reservation.close()
    command(
        "docker",
        "run",
        "-d",
        "--name",
        name,
        "--label",
        f"{LABEL}={token}",
        "--network",
        network,
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--memory=128m",
        "--cpus=0.25",
        "--pids-limit=64",
        "-p",
        f"127.0.0.1:{port}:{port}",
        "-v",
        f"{directory}/redis.conf:/run/redis.conf:ro",
        "-v",
        f"{data}:/data",
        "-v",
        f"{state}/credentials:/run/credentials:ro",
        "-v",
        f"{state}/pki/redis:/run/workload:ro",
        REDIS_IMAGE,
        "redis-server",
        "/run/redis.conf",
    )
    addresses = json.loads(
        command(
            "docker", "inspect", "--format", "{{json .NetworkSettings.Networks}}", name
        )
    )
    node = Node(name, port, addresses[network]["IPAddress"])
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if node.cli("PING") == "PONG":
                return node
        except RuntimeError:
            pass
        time.sleep(0.1)
    raise RuntimeError(f"Redis fixture node {index} did not start")


def run(shards: int, failure_scope: str) -> None:
    local_docker_only()
    os.umask(0o077)
    token = secrets.token_hex(6)
    network = f"mp-cache-cluster-{token}"
    with ExitStack() as stack:
        state = Path(
            stack.enter_context(tempfile.TemporaryDirectory(prefix="mp-cache-cluster-"))
        )
        environment = os.environ | {"GOMAXPROCS": "2"}
        binary = state / "cache.test"
        command(
            "go",
            "test",
            "-c",
            "-tags=integration",
            "-o",
            str(binary),
            "./services/discovery/internal/candidatecache",
            cwd=ROOT,
            env=environment,
            timeout=120,
        )
        certificates(state)
        credentials(state)
        reservations = allocate_ports(stack, 3 * shards)
        command("docker", "network", "create", "--label", f"{LABEL}={token}", network)
        stack.callback(remove, "network", "rm", network)
        nodes = [
            start_node(stack, state, network, token, i, port)
            for i, port in enumerate(reservations)
        ]
        private_write(
            state / "plan.json",
            json.dumps(
                {
                    "version": 1,
                    "zones": [
                        {
                            "name": f"zone-{zone}",
                            "nodes": [
                                {
                                    "address": f"127.0.0.1:{node.port}",
                                    "peer_address": f"{node.peer_ip}:{node.port}",
                                }
                                for node in nodes[zone * shards : (zone + 1) * shards]
                            ],
                        }
                        for zone in range(3)
                    ],
                }
            ),
        )
        private_write(
            state / "cluster.json",
            json.dumps(
                {
                    "token": token,
                    "shards": shards,
                    "failure_scope": failure_scope,
                    "nodes": [
                        {
                            "container": node.container,
                            "address": f"127.0.0.1:{node.port}",
                        }
                        for node in nodes
                    ],
                }
            ),
        )
        print(
            f"{3 * shards} fresh TLS Redis nodes ready; checking upgrade deferral, partial bootstrap, idempotency and {failure_scope} failure.",
            flush=True,
        )
        env = os.environ | {
            "MP_FIXTURE_DIR": str(state),
            "MP_TEST_REDIS_CLUSTER_FIXTURE": str(state / "cluster.json"),
            "GOMAXPROCS": "2",
        }
        result = subprocess.run(
            [
                str(binary),
                "-test.v",
                "-test.run=^TestRedisNativeClusterFailover$",
                "-test.timeout=240s",
            ],
            cwd=ROOT,
            env=env,
            timeout=270,
        )
        if result.returncode:
            raise RuntimeError("native Redis Cluster failover verification failed")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--shards",
        type=int,
        default=3,
        help="Native primary shards; three copies of each",
    )
    parser.add_argument("--failure-scope", choices=("zone", "node"), default="zone")
    parser.add_argument(
        "--memory-budget-mib",
        type=int,
        default=4096,
        help="Maximum aggregate container memory limits",
    )
    options = parser.parse_args()
    if options.shards < 3 or 3 * options.shards * 128 > options.memory_budget_mib:
        parser.error(
            "at least three shards are required and their three copies must fit the explicit memory budget"
        )
    for binary in ("docker", "go", "openssl"):
        if shutil.which(binary) is None:
            parser.error(f"{binary} is required")
    try:
        run(options.shards, options.failure_scope)
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as error:
        print(f"Redis cluster check failed: {error}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
