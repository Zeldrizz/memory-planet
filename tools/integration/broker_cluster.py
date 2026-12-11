#!/usr/bin/env python3
"""Check the rendered three-node JetStream topology and a one-node failure."""

import argparse
import contextlib
import json
import os
import secrets
import shutil
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import yaml

from pki import certificates, openssl, private_write

ROOT = Path(__file__).resolve().parents[2]
NAMESPACE = "memoryplanet-data"


def command(*args: str, **kwargs) -> str:
    result = subprocess.run(args, text=True, capture_output=True, **kwargs)
    if result.returncode:
        raise RuntimeError(f"{args[0]} failed: {result.stderr[-1800:]}")
    return result.stdout.strip()


def remove_container(name: str) -> None:
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)


def remove_network(name: str) -> None:
    subprocess.run(["docker", "network", "rm", name], capture_output=True)


def published_port(name: str, internal: int) -> int:
    result = subprocess.run(
        ["docker", "port", name, str(internal)], text=True, capture_output=True
    )
    if result.returncode:
        state = command("docker", "inspect", "--format", "{{json .State}}", name)
        logs = subprocess.run(
            ["docker", "logs", "--tail", "20", name], text=True, capture_output=True
        )
        raise RuntimeError(
            f"broker port unavailable; state={state}; logs={(logs.stdout + logs.stderr)[-3000:]}"
        )
    mapping = result.stdout.strip()
    address, port = mapping.rsplit(":", 1)
    if address != "127.0.0.1":
        raise RuntimeError("broker fixture must bind only loopback")
    return int(port)


def monitoring(port: int, endpoint: str) -> dict:
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}/{endpoint}", timeout=1
    ) as response:
        return json.load(response)


def wait_ready(port: int, *, routes: int, deadline: float) -> None:
    while time.monotonic() < deadline:
        try:
            if monitoring(port, "healthz?js-enabled-only=true").get("status") == "ok":
                peers = monitoring(port, "routez").get("num_routes", 0)
                meta = monitoring(port, "jsz").get("meta_cluster", {})
                if peers >= routes and meta.get("leader"):
                    return
        except (OSError, ValueError, urllib.error.URLError):
            pass
        time.sleep(0.25)
    raise RuntimeError("rendered JetStream cluster did not elect a leader")


def issue_server(state: Path, destination: Path, *, route: bool) -> None:
    destination.mkdir(mode=0o700)
    authority = state / "pki" / "authority"
    ca, ca_key = authority / "ca.pem", authority / "ca.key"
    if route:
        ca, ca_key = destination / "ca.crt", destination / "ca.key"
        openssl(
            "req",
            "-x509",
            "-newkey",
            "ed25519",
            "-noenc",
            "-days",
            "2",
            "-subj",
            "/CN=Isolated NATS routes",
            "-keyout",
            str(ca_key),
            "-out",
            str(ca),
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        )
    else:
        private_write(destination / "ca.crt", ca.read_text())
    csr, extension = destination / "request.pem", destination / "extensions.conf"
    private_write(
        extension,
        "\n".join(
            [
                "basicConstraints=critical,CA:FALSE",
                "keyUsage=critical,digitalSignature",
                "extendedKeyUsage=serverAuth,clientAuth",
                f"subjectAltName=DNS:*.nats-headless.{NAMESPACE}.svc.cluster.local,"
                f"DNS:nats.{NAMESPACE}.svc.cluster.local,DNS:nats,DNS:localhost,IP:127.0.0.1,"
                "URI:spiffe://memoryplanet.local/service/nats,email:nats@memoryplanet.local",
                "",
            ]
        ),
    )
    openssl(
        "req",
        "-new",
        "-newkey",
        "ed25519",
        "-noenc",
        "-subj",
        "/CN=nats",
        "-keyout",
        str(destination / "tls.key"),
        "-out",
        str(csr),
    )
    openssl(
        "x509",
        "-req",
        "-in",
        str(csr),
        "-CA",
        str(ca),
        "-CAkey",
        str(ca_key),
        "-set_serial",
        "0x" + secrets.token_hex(16),
        "-days",
        "2",
        "-extfile",
        str(extension),
        "-out",
        str(destination / "tls.crt"),
    )
    csr.unlink()
    extension.unlink()
    # The route signing key is never mounted into a broker container.
    if route:
        ca_key.unlink()


def verify_stream(state: Path, client_port: int, *, degraded: bool = False) -> None:
    env = os.environ | {
        "MP_FIXTURE_DIR": str(state),
        "MP_TEST_NATS_URL": f"tls://127.0.0.1:{client_port}",
        "MP_TEST_NATS_STREAM_REPLICAS": "3",
        "MP_TEST_NATS_STREAM_MAX_BYTES": str(512 << 20),
        "GOMAXPROCS": "2",
    }
    checks = [
        "TestBrokerConfiguredDurability",
        "TestRestoreBrokerPreparesAllSubscriptions",
    ]
    if not degraded:
        checks.append("TestRestoreBrokerRejectsForeignOrUsedTopology")
    result = subprocess.run(
        [
            "go",
            "test",
            "-count=1",
            "-tags=integration",
            "-p",
            "1",
            "-parallel",
            "1",
            "-run",
            "^(" + "|".join(checks) + ")$",
            "-v",
            "./pkg/platform/events",
        ],
        cwd=ROOT,
        env=env,
    )
    if result.returncode:
        raise RuntimeError("replicated stream verification failed")


def run() -> None:
    os.umask(0o077)
    values = yaml.safe_load((ROOT / "deploy/charts/data/values-prod.yaml").read_text())
    # Keep production quorum/TLS/authorization. Only the test byte capacity is
    # reduced: this checks durability, not the cloud disk performance budget.
    rendered = command(
        "helm",
        "template",
        "data",
        str(ROOT / "deploy/charts/data"),
        "--namespace",
        NAMESPACE,
        "-f",
        str(ROOT / "deploy/charts/data/values-prod.yaml"),
        "--set",
        "nats.streamMaxBytes=536870912",
        "--set",
        "nats.maxFileBytes=1073741824",
        "--show-only",
        "templates/nats-config.yaml",
    )
    config = yaml.safe_load(rendered)["data"]["nats.conf"]
    token = secrets.token_hex(6)
    network = f"mp-broker-check-{token}"
    with contextlib.ExitStack() as stack:
        state = Path(
            stack.enter_context(tempfile.TemporaryDirectory(prefix="mp-broker-check-"))
        )
        certificates(state)
        private_write(
            state / "bootstrap.json",
            json.dumps({"recovery_epoch": values["nats"]["recoveryEpoch"]}),
        )
        private_write(state / "nats.conf", config)
        issue_server(state, state / "client", route=False)
        issue_server(state, state / "routes", route=True)
        command(
            "docker",
            "network",
            "create",
            "--label",
            "memoryplanet.test=broker-quorum",
            network,
        )
        stack.callback(remove_network, network)
        nodes = []
        for number in range(3):
            name = f"mp-broker-{token}-{number}"
            hostname = f"nats-{number}.nats-headless.{NAMESPACE}.svc.cluster.local"
            data = state / f"data-{number}"
            data.mkdir(mode=0o700)
            stack.callback(remove_container, name)
            command(
                "docker",
                "run",
                "-d",
                "--name",
                name,
                "--label",
                "memoryplanet.test=broker-quorum",
                "--network",
                network,
                "--network-alias",
                hostname,
                "--user",
                f"{os.getuid()}:{os.getgid()}",
                "--cap-drop",
                "ALL",
                "--read-only",
                "--security-opt",
                "no-new-privileges=true",
                "--memory",
                "256m",
                "--cpus",
                "0.5",
                "--pids-limit",
                "128",
                "--tmpfs",
                "/tmp:rw,size=64m,mode=1777",
                "-p",
                "127.0.0.1::4222",
                "-p",
                "127.0.0.1::8222",
                "-e",
                f"ROUTE_ADVERTISE={hostname}:6222",
                "-v",
                f"{state}/nats.conf:/etc/nats/nats.conf:ro",
                "-v",
                f"{state}/client:/run/client:ro",
                "-v",
                f"{state}/routes:/run/routes:ro",
                "-v",
                f"{data}:/data",
                values["nats"]["image"],
                "--config",
                "/etc/nats/nats.conf",
                "--name",
                f"nats-{number}",
            )
            nodes.append((name, published_port(name, 4222), published_port(name, 8222)))
        deadline = time.monotonic() + 60
        for _, _, monitor in nodes:
            wait_ready(monitor, routes=2, deadline=deadline)
        print(
            "Three isolated mTLS brokers elected a leader. Checking R=3 and operator idempotency.",
            flush=True,
        )
        verify_stream(state, nodes[0][1])
        command("docker", "stop", "--time", "10", nodes[0][0])
        wait_ready(nodes[1][2], routes=1, deadline=time.monotonic() + 45)
        print(
            "One broker stopped. Reading committed history and publishing through the remaining quorum.",
            flush=True,
        )
        verify_stream(state, nodes[1][1], degraded=True)
        print(
            "Three-replica history and all restore subscriptions remained available with one broker stopped.",
            flush=True,
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    for binary in ("docker", "helm", "go", "openssl"):
        if shutil.which(binary) is None:
            parser.error(f"{binary} is required")
    try:
        run()
        return 0
    except (OSError, ValueError, RuntimeError) as error:
        print(f"Broker cluster check failed: {error}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
