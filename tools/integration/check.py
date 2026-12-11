#!/usr/bin/env python3
"""Run integration tests with fresh loopback-only dependencies and private keys."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import socket
import ssl
import struct
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
import urllib.parse
from contextlib import ExitStack
from pathlib import Path

from pki import certificates, private_write

ROOT = Path(__file__).resolve().parents[2]
OWNERS = ("identity", "memories", "media", "discovery", "archives")
REDIS_IMAGE = "redis:8.12.1-alpine@sha256:87c61606a75b9881ae72965b6c1e3a6d676294877cad108035812c34b06b7434"
REDIS_TEST_LABEL = "memoryplanet.test.redis"
NATS_IMAGE = "nats:2.15.3-alpine@sha256:558394a23dd3c36f2d3a64b51865fd09908010e80a542cea5e75c2af543ed62a"
CONSUMERS = {
    "identity": "identity-provisioning-v1",
    "memories": "memories-media-events-v1",
    "media": "media-lifecycle-v1",
    "discovery": "discovery-projector-v1",
    "archives": "archives-lifecycle-v1",
}


def command(*args: str, **kwargs) -> subprocess.CompletedProcess:
    return subprocess.run(args, cwd=ROOT, check=True, text=True, **kwargs)


def published_port(container: str, port: int) -> str:
    output = command(
        "docker", "port", container, f"{port}/tcp", capture_output=True
    ).stdout.strip()
    host, separator, allocated = output.partition(":")
    if host != "127.0.0.1" or separator != ":" or not allocated.isdigit():
        raise RuntimeError("fixture must publish one explicit loopback port")
    return allocated


def start_container(stack: ExitStack, name: str, *args: str) -> None:
    # Register first: Docker may create/start a container before the client
    # reports an error. A failed launch must still release fixture resources.
    stack.callback(
        subprocess.run, ["docker", "stop", "--timeout", "10", name], capture_output=True
    )
    command("docker", "run", "--rm", "-d", "--name", name, *args, capture_output=True)


def configure_database_tls(container: str, state: Path) -> None:
    command(
        "docker",
        "exec",
        "--user",
        "root",
        container,
        "install",
        "-d",
        "-m",
        "0700",
        "-o",
        "postgres",
        "-g",
        "postgres",
        "/run/memoryplanet-tls",
        capture_output=True,
    )
    for filename in ("cert.pem", "key.pem", "ca.pem"):
        command(
            "docker",
            "cp",
            str(state / "pki/postgres" / filename),
            container + ":/run/memoryplanet-tls/" + filename,
            capture_output=True,
        )
    command(
        "docker",
        "exec",
        "--user",
        "root",
        container,
        "chown",
        "-R",
        "postgres:postgres",
        "/run/memoryplanet-tls",
        capture_output=True,
    )
    command(
        "docker",
        "exec",
        "--user",
        "root",
        container,
        "chmod",
        "0600",
        "/run/memoryplanet-tls/key.pem",
        capture_output=True,
    )
    sql = """ALTER SYSTEM SET ssl='on';
ALTER SYSTEM SET ssl_cert_file='/run/memoryplanet-tls/cert.pem';
ALTER SYSTEM SET ssl_key_file='/run/memoryplanet-tls/key.pem';
ALTER SYSTEM SET ssl_ca_file='/run/memoryplanet-tls/ca.pem';
ALTER SYSTEM SET ssl_min_protocol_version='TLSv1.3';
ALTER SYSTEM SET ssl_max_protocol_version='TLSv1.3';
SELECT pg_reload_conf();
"""
    command(
        "docker",
        "exec",
        "-i",
        container,
        "psql",
        "-X",
        "-q",
        "-U",
        "postgres",
        "-d",
        "postgres",
        "-v",
        "ON_ERROR_STOP=1",
        input=sql,
        capture_output=True,
    )
    trust = ssl.create_default_context(cafile=str(state / "pki/postgres/ca.pem"))
    trust.minimum_version = ssl.TLSVersion.TLSv1_3
    trust.maximum_version = ssl.TLSVersion.TLSv1_3
    port = int(published_port(container, 5432))
    deadline = time.monotonic() + 10
    while True:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1) as connection:
                connection.sendall(struct.pack("!II", 8, 80877103))
                if connection.recv(1) != b"S":
                    raise OSError("database TLS is not ready")
                with trust.wrap_socket(
                    connection, server_hostname="127.0.0.1"
                ) as secure:
                    if secure.version() != "TLSv1.3":
                        raise OSError("database TLS version mismatch")
                    return
        except OSError:
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    "isolated PostgreSQL did not enable verified TLS 1.3"
                ) from None
            time.sleep(0.1)


def start_redis(stack: ExitStack, state: Path, env: dict, suffix: str) -> None:
    directory = state / "redis"
    password, operator = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    private_write(directory / "discovery-password", password)
    private_write(directory / "operator-password", operator)
    # The cache signing key belongs to Discovery; it is not mounted in Redis.
    private_write(state / "cache-signing-key", secrets.token_hex(32))
    private_write(
        directory / "users.acl",
        "\n".join(
            [
                "user default off",
                "user discovery on #"
                + hashlib.sha256(password.encode()).hexdigest()
                + " ~candidates:* +getrange +set +ping +hello +cluster|slots",
                "user fixture-operator on #"
                + hashlib.sha256(operator.encode()).hexdigest()
                + " ~* +@all",
                "",
            ]
        ),
    )
    private_write(
        directory / "redis.conf",
        "\n".join(
            [
                "bind 0.0.0.0",
                "port 0",
                "tls-port 6379",
                'tls-protocols "TLSv1.3"',
                "tls-cert-file /run/workload/cert.pem",
                "tls-key-file /run/workload/key.pem",
                "tls-ca-cert-file /run/workload/ca.pem",
                "tls-auth-clients yes",
                "aclfile /run/credentials/users.acl",
                "maxmemory 64mb",
                "maxmemory-policy allkeys-lru",
                'save ""',
                "appendonly no",
                "dir /data",
                "",
            ]
        ),
    )
    name = f"mp-integration-redis-{suffix}"
    start_container(
        stack,
        name,
        "--label",
        f"{REDIS_TEST_LABEL}={suffix}",
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "--read-only",
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--memory=128m",
        "--cpus=1",
        "--tmpfs",
        "/data:rw,mode=1777,size=16m",
        "-p",
        "127.0.0.1::6379",
        "-v",
        f"{directory}:/run/credentials:ro",
        "-v",
        f"{state}/pki/redis:/run/workload:ro",
        REDIS_IMAGE,
        "redis-server",
        "/run/credentials/redis.conf",
    )
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        ready = subprocess.run(
            [
                "docker",
                "exec",
                name,
                "sh",
                "-c",
                'REDISCLI_AUTH="$(cat /run/credentials/discovery-password)" exec redis-cli --tls --cacert /run/workload/ca.pem --cert /run/workload/cert.pem --key /run/workload/key.pem --user discovery -h 127.0.0.1 -p 6379 ping',
            ],
            capture_output=True,
        )
        if ready.returncode == 0 and ready.stdout.strip() == b"PONG":
            break
        time.sleep(0.1)
    else:
        raise RuntimeError("isolated TLS Redis did not become ready")
    env["MP_TEST_REDIS_URL"] = f"rediss://127.0.0.1:{published_port(name,6379)}"
    env["MP_TEST_REDIS_PASSWORD_FILE"] = str(directory / "discovery-password")
    env["MP_TEST_REDIS_OPERATOR_PASSWORD_FILE"] = str(directory / "operator-password")
    env["MP_TEST_REDIS_CACHE_KEY_FILE"] = str(state / "cache-signing-key")


def wait_database(container: str) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = subprocess.run(
            ["docker", "exec", container, "pg_isready", "-U", "postgres"],
            capture_output=True,
        )
        if result.returncode == 0:
            return
        time.sleep(0.25)
    raise RuntimeError("isolated PostgreSQL did not become ready")


def bootstrap_database(container: str, manifest: dict) -> None:
    # Identifiers are constants and generated passwords use only URL-safe bytes.
    # SQL stays on stdin and is never printed along with fixture credentials.
    statements = [
        "CREATE ROLE fixture_operator SUPERUSER LOGIN;",
        f"ALTER ROLE fixture_operator PASSWORD '{manifest['postgres_password']}';",
        "REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;",
        "REVOKE CONNECT ON DATABASE template1 FROM PUBLIC;",
    ]
    for owner, credentials in manifest["owners"].items():
        database, role = f"mp_{owner}", f"mp_{owner}_owner"
        statements.append(f"CREATE ROLE {role} NOLOGIN NOSUPERUSER;")
        for kind in ("runtime", "migration"):
            login = f"mp_{owner}_{kind}"
            statements.append(
                f"CREATE ROLE {login} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD '{credentials[kind + '_password']}';"
            )
        statements.extend(
            [
                f"GRANT {role} TO {database}_migration;",
                f"CREATE DATABASE {database} OWNER {role};",
                f"REVOKE ALL ON DATABASE {database} FROM PUBLIC;",
                f"GRANT CONNECT ON DATABASE {database} TO {database}_runtime, {database}_migration;",
                f"\\connect {database}",
                "REVOKE CREATE ON SCHEMA public FROM PUBLIC;",
                f"CREATE SCHEMA app AUTHORIZATION {role};",
                f"CREATE SCHEMA runtime AUTHORIZATION {role};",
                f"GRANT USAGE ON SCHEMA app, runtime TO {database}_runtime;",
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {role} IN SCHEMA app, runtime REVOKE ALL ON TABLES FROM {database}_runtime;",
                f"ALTER DEFAULT PRIVILEGES FOR ROLE {role} IN SCHEMA app, runtime REVOKE ALL ON SEQUENCES FROM {database}_runtime;",
                "\\connect postgres",
            ]
        )
    result = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            container,
            "psql",
            "-X",
            "-q",
            "-U",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
        ],
        input="\n".join(statements) + "\n",
        text=True,
        capture_output=True,
    )
    if result.returncode:
        raise RuntimeError("failed to prepare isolated database roles and schemas")


def broker_configuration(manifest: dict, *, max_file_bytes: int = 512 << 20) -> dict:
    epoch = manifest["recovery_epoch"]
    stream = "MP_DOMAIN_" + epoch.replace("-", "_")
    users = []
    for owner, consumer in CONSUMERS.items():
        users.append(
            {
                "user": f"{owner}@memoryplanet.local",
                "permissions": {
                    "publish": [
                        f"mp.{epoch}.{owner}.>",
                        "$JS.API.INFO",
                        f"$JS.API.CONSUMER.INFO.{stream}.{consumer}",
                        f"$JS.API.CONSUMER.MSG.NEXT.{stream}.{consumer}",
                        f"$JS.ACK.{stream}.{consumer}.>",
                    ],
                    "subscribe": [f"_INBOX.{owner}.>"],
                },
            }
        )
    users.append(
        {
            "user": "operator@memoryplanet.local",
            "permissions": {
                "publish": ["mp.>", "$JS.API.>", "$JS.ACK.>"],
                "subscribe": ["_INBOX.operator.>"],
            },
        }
    )
    return {
        "listen": "0.0.0.0:4222",
        "max_payload": 256 << 10,
        "jetstream": {
            "store_dir": "/data",
            "max_memory_store": 32 << 20,
            "max_file_store": max_file_bytes,
        },
        "tls": {
            "cert_file": "/run/workload/cert.pem",
            "key_file": "/run/workload/key.pem",
            "ca_file": "/run/workload/ca.pem",
            "verify_and_map": True,
            "timeout": 2,
        },
        "authorization": {"users": users},
    }


def free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def stop_process(process: subprocess.Popen) -> None:
    process.terminate()
    try:
        process.wait(timeout=30)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def start_journal(stack: ExitStack, state: Path, env: dict[str, str]) -> str:
    executable = state / "privacy-journal"
    command(
        "go",
        "build",
        "-p",
        "2",
        "-o",
        str(executable),
        "./services/privacy-journal/cmd/privacy-journal",
        env=env,
    )
    port, diagnostics = free_port(), free_port()
    while diagnostics == port:
        diagnostics = free_port()
    journal_env = dict(
        env,
        MP_LISTEN=f"127.0.0.1:{port}",
        MP_DIAGNOSTICS_ADDR=f"127.0.0.1:{diagnostics}",
        MP_JOURNAL_DIR=str(state / "journal"),
        MP_JOURNAL_MODE="standalone",
        MP_ENVIRONMENT="development",
    )
    for name, file in (
        ("MP_TLS_CERT_FILE", "cert.pem"),
        ("MP_TLS_KEY_FILE", "key.pem"),
        ("MP_TLS_CA_FILE", "ca.pem"),
    ):
        journal_env[name] = str(state / "pki" / "privacy-journal" / file)
    output = stack.enter_context((state / "journal.log").open("w"))
    process = subprocess.Popen(
        [str(executable)],
        cwd=ROOT,
        env=journal_env,
        stdout=output,
        stderr=subprocess.STDOUT,
    )
    stack.callback(stop_process, process)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("isolated privacy journal exited before readiness")
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{diagnostics}/health/ready", timeout=1
            ) as response:
                if response.status == 204:
                    return f"https://localhost:{port}"
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.1)
    raise RuntimeError("isolated privacy journal did not become ready")


def run(
    postgres_image: str | None,
    selected: list[str] | None = None,
    pattern: str | None = None,
    verbose: bool = False,
    postgres_only: bool = False,
) -> int:
    os.umask(0o077)
    if postgres_image is None:
        postgres_image = "memoryplanet-integration-postgres:local"
        command(
            "docker",
            "build",
            "-f",
            "deploy/images/postgres.Dockerfile",
            "-t",
            postgres_image,
            ".",
        )
    with tempfile.TemporaryDirectory(
        prefix="memoryplanet-integration-"
    ) as temporary, ExitStack() as stack:
        state = Path(temporary)
        manifest = {
            "recovery_epoch": str(uuid.uuid4()),
            "postgres_password": secrets.token_urlsafe(32),
            "owners": {
                owner: {
                    f"{kind}_password": secrets.token_urlsafe(32)
                    for kind in ("runtime", "migration")
                }
                for owner in OWNERS
            },
        }
        private_write(state / "bootstrap.json", json.dumps(manifest))
        private_write(state / "postgres-password", secrets.token_urlsafe(32))
        certificates(state, key_algorithm="ec-p256")
        suffix = secrets.token_hex(5)
        database, broker = (
            f"mp-integration-sql-{suffix}",
            f"mp-integration-nats-{suffix}",
        )
        start_container(
            stack,
            database,
            "--memory=1g",
            "--cpus=2",
            "--tmpfs",
            "/var/lib/postgresql:rw,size=768m",
            "-p",
            "127.0.0.1::5432",
            "-e",
            "POSTGRES_PASSWORD_FILE=/run/credentials/postgres-password",
            "-v",
            f"{state}/postgres-password:/run/credentials/postgres-password:ro",
            postgres_image,
            "-c",
            "shared_buffers=64MB",
            "-c",
            "max_wal_size=64MB",
            "-c",
            "min_wal_size=32MB",
            "-c",
            "max_connections=60",
            "-c",
            "max_prepared_transactions=32",
        )
        wait_database(database)
        configure_database_tls(database, state)
        bootstrap_database(database, manifest)
        sql_port = published_port(database, 5432)
        env = dict(
            os.environ,
            GOMAXPROCS="2",
            MP_FIXTURE_DIR=str(state),
            MP_RECOVERY_EPOCH=manifest["recovery_epoch"],
            DATABASE_URL=(
                f"postgresql://fixture_operator:{manifest['postgres_password']}@127.0.0.1:{sql_port}/postgres?"
                + urllib.parse.urlencode(
                    {
                        "sslmode": "verify-full",
                        "sslrootcert": str(state / "pki/postgres/ca.pem"),
                        "channel_binding": "require",
                        "require_auth": "scram-sha-256",
                    }
                )
            ),
        )
        if not postgres_only:
            # Keep the normal 512 MiB stream and reserve room for isolated restore
            # epochs. This changes only the disposable fixture, not stream policy.
            private_write(
                state / "nats.conf",
                json.dumps(broker_configuration(manifest, max_file_bytes=640 << 20)),
            )
            start_container(
                stack,
                broker,
                "--memory=128m",
                "--cpus=1",
                "--tmpfs",
                "/data:rw,size=768m",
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
            env["MP_TEST_NATS_URL"] = f"tls://127.0.0.1:{published_port(broker,4222)}"
            env["MP_TEST_NATS_STREAM_REPLICAS"] = "1"
            env["MP_TEST_NATS_STREAM_MAX_BYTES"] = str(512 << 20)
            command("go", "run", "./tools/integration/broker.go", env=env)
            start_redis(stack, state, env, suffix)
            env["MP_TEST_JOURNAL_URL"] = start_journal(stack, state, env)
        packages = selected or [
            "./contracts/...",
            "./pkg/platform/...",
            *[
                f"./services/{owner}/..."
                for owner in (*OWNERS, "web-bff", "privacy-journal")
            ],
        ]
        if not postgres_only and any(
            package == "./services/..."
            or package.startswith("./services/privacy-journal")
            for package in packages
        ):
            from witness_store import start_witness_store

            env["MP_TEST_WITNESS_STORE"] = str(
                start_witness_store(stack, state / "witness")
            )
        if postgres_only:
            # Never inherit endpoints from an unrelated old test session.
            env = {
                key: value
                for key, value in env.items()
                if not key.startswith("MP_TEST_")
            }
            return postgres_cases(packages, pattern, env)
        print(
            "Running integration tests with isolated PostgreSQL, mTLS NATS, TLS Redis and privacy journal.",
            flush=True,
        )
        result = subprocess.run(
            [
                "go",
                "test",
                "-count=1",
                "-tags=integration",
                "-p",
                "1",
                "-parallel",
                "2",
                "-timeout",
                "10m",
                *(["-run", pattern] if pattern else []),
                *(["-v"] if verbose else []),
                *packages,
            ],
            cwd=ROOT,
            env=env,
        )
        return result.returncode


def postgres_cases(packages: list[str], pattern: str, env: dict) -> int:
    """Run explicit SQL cases; no skipped or empty selection can count as a pass."""
    from go_results import GoResults

    args = [
        "go",
        "test",
        "-json",
        "-count=1",
        "-tags=integration",
        "-p",
        "1",
        "-parallel",
        "2",
        "-timeout",
        "10m",
        "-run",
        pattern,
        *packages,
    ]
    print(
        "Running selected PostgreSQL-only cases; skipped tests are failures.",
        flush=True,
    )
    results = GoResults()
    checked = subprocess.run(
        args, cwd=ROOT, env=env, capture_output=True, text=True, timeout=620
    )
    for line in checked.stdout.splitlines():
        results.consume(line)
    if checked.stderr:
        print(checked.stderr, end="", flush=True)
    code = results.exit_code(checked.returncode)
    if code and checked.returncode == 0:
        print("SQL selection was empty, skipped, incomplete or invalid.", flush=True)
    return code


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--postgres-image",
        help="Use an existing local PostgreSQL/PostGIS image instead of building it",
    )
    parser.add_argument(
        "--package",
        action="append",
        help="Test one repository Go package; repeat to select several",
    )
    parser.add_argument("--run", help="Go test name pattern")
    parser.add_argument(
        "--verbose", action="store_true", help="Show individual tests and measurements"
    )
    parser.add_argument(
        "--postgres-only",
        action="store_true",
        help="Only PostgreSQL for explicit --package/--run cases; fail if any selected test is skipped",
    )
    options = parser.parse_args()
    if options.postgres_only and (not options.package or not options.run):
        parser.error("--postgres-only requires explicit --package and --run")
    for package in options.package or []:
        if not package.startswith(
            ("./contracts", "./pkg/platform", "./services/")
        ) or ".." in package.split("/"):
            parser.error("--package must select a package inside this repository")
    try:
        return run(
            options.postgres_image,
            options.package,
            options.run,
            options.verbose,
            options.postgres_only,
        )
    except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
        # Commands carry no passwords, but raw child output can contain SQL.
        message = (
            str(error) if isinstance(error, RuntimeError) else type(error).__name__
        )
        print(f"Integration fixture failed: {message}", flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
