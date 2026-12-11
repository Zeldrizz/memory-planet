#!/usr/bin/env python3
"""Run the actual BFF and all owners against disposable local dependencies.

This checks application contracts and physical object transfers on Linux.
The optional browser check renders shared records and uploads through real S3.
It is not a cloud failover, regional durability or load-test proof.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import secrets
import selectors
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections import deque
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path

import shards
from check import (
    NATS_IMAGE,
    REDIS_TEST_LABEL,
    broker_configuration,
    free_port,
    published_port,
    start_redis,
)
from media_codec import copy_tools, native_launcher, stop_owned_group
from object_store import start_object_store
from pki import certificates, private_write
from system_http import SMTPInbox, eventually
from witness_store import start_witness_store

ROOT = Path(__file__).resolve().parents[2]
SERVICES = (
    "identity",
    "memories",
    "media",
    "archives",
    "discovery",
    "web-bff",
    "privacy-journal",
)
JOURNAL_REGIONS = ("ru-6", "ru-1")
SQL_SERVICES = frozenset(SERVICES) - {"web-bff", "privacy-journal"}
WORKER_ROLES = {
    "identity": ("worker",),
    "memories": ("worker",),
    "media": ("control-worker", "transfer-worker", "codec-worker"),
    "archives": ("worker",),
    "discovery": ("worker",),
}
# Match the application's default API pool; bound independent worker processes.
API_SHARD_CONNECTIONS = 4
# Each fixture primary consolidates all five services' databases and workers.
POSTGRES_CPUS = 2
WORKER_SHARD_CONNECTIONS = 2
# Three PostgreSQL admin-reserved slots and three fixture/diagnostic connections.
POSTGRES_CONNECTION_RESERVE = 6
POSTGRES_CONNECTIONS = (
    len(SQL_SERVICES) * API_SHARD_CONNECTIONS
    + sum(
        len(roles) for service, roles in WORKER_ROLES.items() if service in SQL_SERVICES
    )
    * WORKER_SHARD_CONNECTIONS
    + POSTGRES_CONNECTION_RESERVE
)


def emit(stage: str, **fields):
    print(json.dumps({"stage": stage, **fields}), flush=True)


def application_cli(binary: Path, *args, env: dict, timeout: int):
    result = subprocess.run(
        [str(binary), *map(str, args)],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    if result.returncode:
        for line in (result.stdout + result.stderr).splitlines()[-6:]:
            try:
                record = json.loads(line)
            except ValueError:
                continue
            cause = record.get("cause", {})
            emit(
                "command_diagnostic",
                service=binary.name,
                operation=args[0],
                message=record.get("message"),
                kind=cause.get("kind"),
                type=cause.get("type"),
                code=cause.get("code"),
            )
        raise RuntimeError(f"actual {binary.name} command failed: {args[0]}")
    return result.stdout.strip()


class Processes:
    def __init__(self, state: Path):
        self.state = state
        self.children = []
        self.closed = False

    def start(
        self,
        binary: Path,
        environment: dict,
        role: str | None = None,
        *,
        prefix=None,
        label=None,
    ):
        args = [str(binary), *([role] if role else [])]
        reader = writer = None
        if prefix:
            reader, writer = os.pipe()
            args = [*prefix, "--info-fd", str(writer), "--", *args]
        log_name = label or binary.name
        log = (self.state / f"{log_name}-{role or 'api'}.log").open("wb")
        try:
            process = subprocess.Popen(
                args,
                cwd=ROOT,
                env=environment,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                pass_fds=() if writer is None else (writer,),
            )
        except BaseException:
            if reader is not None:
                os.close(reader)
            raise
        finally:
            log.close()
            if writer is not None:
                os.close(writer)
        entry = {
            "process": process,
            "signal_pid": process.pid,
            "name": log_name + ":" + (role or "api"),
            "log": self.state / f"{log_name}-{role or 'api'}.log",
        }
        self.children.append(entry)
        if reader is not None:
            try:
                data = b""
                deadline = time.monotonic() + 5
                with selectors.DefaultSelector() as selector:
                    selector.register(reader, selectors.EVENT_READ)
                    while True:
                        if not selector.select(
                            timeout=max(0, deadline - time.monotonic())
                        ):
                            raise RuntimeError(
                                "codec supervisor did not report its worker"
                            )
                        chunk = os.read(reader, 4096 - len(data))
                        if not chunk:
                            raise RuntimeError(
                                "codec supervisor closed its identity pipe"
                            )
                        data += chunk
                        try:
                            identity = json.loads(data)
                            break
                        except ValueError:
                            if len(data) >= 4096:
                                raise RuntimeError(
                                    "codec supervisor identity exceeded its byte budget"
                                ) from None
                child = identity.get("child-pid", 0)
                if not isinstance(child, int) or child <= 1 or child == process.pid:
                    raise RuntimeError("invalid codec supervisor worker identity")
                entry["signal_pid"] = child
                entry["pidfd"] = os.pidfd_open(child)
            except BaseException:
                stop_owned_group(process)
                raise
            finally:
                os.close(reader)
        return process

    def check(self):
        for entry in self.children:
            if entry["process"].poll() is not None:
                for line in entry["log"].read_text(errors="replace").splitlines()[-6:]:
                    try:
                        record = json.loads(line)
                    except ValueError:
                        continue
                    if record.get("level") in ("ERROR", "WARN"):
                        emit(
                            "process_diagnostic",
                            process=entry["name"],
                            message=record.get("message"),
                            cause=record.get("cause"),
                        )
                raise RuntimeError(f"actual process exited: {entry['name']}")

    def stop(self, name: str):
        matches = [entry for entry in self.children if entry["name"] == name]
        if len(matches) != 1 or matches[0]["process"].poll() is not None:
            raise RuntimeError("expected one live fixture process to stop: " + name)
        entry = matches[0]
        entry["process"].send_signal(signal.SIGTERM)
        code = entry["process"].wait(timeout=12)
        if code not in (0, -signal.SIGTERM):
            raise RuntimeError("fixture process failed during controlled stop: " + name)
        self.children.remove(entry)

    def close(self):
        if self.closed:
            return
        self.closed = True
        failures = []
        for entry in reversed(self.children):
            if entry["process"].poll() is None:
                try:
                    if "pidfd" in entry:
                        signal.pidfd_send_signal(entry["pidfd"], signal.SIGTERM)
                    else:
                        os.kill(entry["signal_pid"], signal.SIGTERM)
                except ProcessLookupError:
                    pass
        deadline = time.monotonic() + 12
        for entry in reversed(self.children):
            process = entry["process"]
            try:
                process.wait(timeout=max(0.1, deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                # Preserve the blocking goroutines before forcing this fixture
                # process down. The shutdown deadline itself is not relaxed.
                process.send_signal(signal.SIGQUIT)
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    stop_owned_group(process)
                text = entry["log"].read_text(errors="replace")
                start = text.rfind("SIGQUIT:")
                if start >= 0:
                    emit(
                        "shutdown_stack",
                        process=entry["name"],
                        stack=text[start:][-60000:],
                    )
                failures.append(entry["name"] + ":deadline")
            finally:
                if "pidfd" in entry:
                    os.close(entry.pop("pidfd"))
            if process.returncode not in (0, -signal.SIGTERM):
                failures.append(entry["name"] + ":exit-" + str(process.returncode))
        if failures:
            raise RuntimeError("actual process shutdown failed: " + ", ".join(failures))


def clean_environment() -> dict:
    return {
        key: value for key, value in os.environ.items() if not key.startswith("MP_")
    } | {"GOMAXPROCS": "2"}


def tls(state: Path, service: str) -> dict:
    root = state / "pki" / service
    return {
        "MP_TLS_CERT_FILE": str(root / "cert.pem"),
        "MP_TLS_KEY_FILE": str(root / "key.pem"),
        "MP_TLS_CA_FILE": str(root / "ca.pem"),
    }


def keyring() -> dict:
    return {
        "current": "fixture",
        "keys": {"fixture": base64.b64encode(secrets.token_bytes(32)).decode()},
    }


def catalogue(state: Path, service: str, epoch: str, *, migration=False) -> Path:
    directory = state / "catalogues" / service
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    role = "migration" if migration else "runtime"
    endpoints = []
    for i, shard in enumerate(("shard-a", "shard-b")):
        prefix = f"node-{i}." + ("" if service == "discovery" else service + ".")
        name = f"{shard}-{role}.dsn"
        private_write(directory / name, (state / f"{prefix}{role}.dsn").read_text())
        endpoints.append({"id": shard, "dsn_file": name})
    spec = {
        "format": 1,
        "map_version": 1,
        "service": service,
        "recovery_epoch": epoch,
        "shards": endpoints,
        "placements": [
            {"first": 0, "last": 2047, "shard_id": "shard-a", "generation": 1},
            {"first": 2048, "last": 4095, "shard_id": "shard-b", "generation": 1},
        ],
    }
    if service == "media":
        spec["control_shard"] = "shard-a"
    path = directory / (role + ".json")
    private_write(path, json.dumps(spec))
    return path


@dataclass(frozen=True)
class Artifacts:
    binaries: dict[str, Path]
    parser: Path
    codec_prefix: list[str]
    web: Path
    journey_client: Path | None = None
    journey_reads: Path | None = None
    journey_prober: Path | None = None


@dataclass(frozen=True)
class Dependencies:
    token: str
    epoch: str
    nodes: list[dict]
    nats: str
    redis: dict
    objects: dict
    smtp: SMTPInbox


class Listeners:
    def __init__(self):
        self.ports: set[int] = set()

    def address(self) -> str:
        for _ in range(100):
            port = free_port()
            if port not in self.ports:
                self.ports.add(port)
                return f"127.0.0.1:{port}"
        raise RuntimeError("could not allocate distinct fixture listeners")


def build_artifacts(
    state: Path,
    stack: ExitStack,
    environment: dict,
    codec_image: str,
    *,
    journeys=False,
) -> Artifacts:
    binaries = {}
    for service in SERVICES:
        binary = state / service
        shards.command(
            "go",
            "build",
            "-race",
            "-o",
            str(binary),
            f"./services/{service}/cmd/{service}",
            env=environment,
            timeout=180,
        )
        binaries[service] = binary
    parser = state / "archive-inspect"
    shards.command(
        "go",
        "build",
        "-o",
        str(parser),
        "./services/archives/cmd/archive-inspect",
        env=environment | {"CGO_ENABLED": "0"},
        timeout=180,
    )
    probe = state / "sandbox-check"
    shards.command(
        "go",
        "build",
        "-o",
        str(probe),
        "./pkg/platform/cmd/sandbox-check",
        env=environment | {"CGO_ENABLED": "0"},
        timeout=180,
    )
    tools = copy_tools(stack, state, codec_image)
    _, prefix = native_launcher(state, tools)
    shards.command(*prefix, "--", str(probe), env=environment, timeout=40)
    web = state / "web"
    shards.command(
        "npm",
        "--prefix",
        "web",
        "run",
        "build",
        "--",
        "--outDir",
        str(web),
        env=environment,
        timeout=180,
    )
    journey_client = journey_reads = journey_prober = None
    if journeys:
        journey_client = state / "journey-http-check"
        shards.command(
            "go",
            "test",
            "-c",
            "-race",
            "-o",
            str(journey_client),
            "./services/journey-prober/internal/publicapi",
            env=environment,
            timeout=180,
        )
        journey_reads = state / "journey-read-check"
        shards.command(
            "go",
            "test",
            "-c",
            "-race",
            "-o",
            str(journey_reads),
            "./services/journey-prober/internal/scenario",
            env=environment,
            timeout=180,
        )
        journey_prober = state / "journey-prober"
        shards.command(
            "go",
            "build",
            "-race",
            "-o",
            str(journey_prober),
            "./services/journey-prober/cmd/journey-prober",
            env=environment,
            timeout=180,
        )
    return Artifacts(
        binaries, parser, prefix, web, journey_client, journey_reads, journey_prober
    )


def start_broker(
    state: Path,
    stack: ExitStack,
    environment: dict,
    binaries: dict,
    token: str,
    epoch: str,
) -> str:
    broker = f"mp-sql-shards-{token}-nats"
    private_write(
        state / "nats.conf",
        json.dumps(broker_configuration({"recovery_epoch": epoch})),
    )
    shards.command(
        "docker",
        "run",
        "-d",
        "--name",
        broker,
        "--label",
        f"{shards.LABEL}={token}",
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
    stack.callback(shards.cleanup, broker, token)
    broker_port = int(published_port(broker, 4222))
    deadline = time.monotonic() + 15
    while True:
        status = shards.owned(broker, token)
        if not status["State"]["Running"]:
            raise RuntimeError("isolated broker exited before readiness")
        try:
            with socket.create_connection(("127.0.0.1", broker_port), timeout=1):
                break
        except OSError:
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    "isolated broker listener did not become ready"
                ) from None
            time.sleep(0.1)
    nats = f"tls://127.0.0.1:{broker_port}"
    operator = (
        environment
        | tls(state, "operator")
        | {
            "MP_RECOVERY_EPOCH": epoch,
            "MP_NATS_URL": nats,
            "MP_NATS_STREAM_REPLICAS": "1",
            "MP_NATS_STREAM_MAX_BYTES": str(512 << 20),
        }
    )
    for _ in range(2):
        application_cli(
            binaries["discovery"], "configure-broker", env=operator, timeout=30
        )
    emit("actual_broker_preparation", consumers=3, repeated=True)
    return nats


def start_dependencies(
    state: Path,
    stack: ExitStack,
    artifacts: Artifacts,
    environment: dict,
    postgres_image: str,
) -> Dependencies:
    certificates(state, key_algorithm="ec-p256")
    token, epoch = secrets.token_hex(8), str(uuid.uuid4())
    nodes = [
        shards.start(
            stack,
            state,
            postgres_image,
            token,
            i,
            cohorts=False,
            max_connections=POSTGRES_CONNECTIONS,
            cpus=POSTGRES_CPUS,
        )
        for i in range(2)
    ]
    nats = start_broker(state, stack, environment, artifacts.binaries, token, epoch)
    redis = {}
    start_redis(stack, state, redis, token)
    objects = json.loads(start_object_store(stack, state / "objects").read_text())
    smtp = SMTPInbox()
    stack.callback(smtp.close)
    return Dependencies(token, epoch, nodes, nats, redis, objects, smtp)


def initialize_database(
    state: Path,
    name: str,
    binary: Path,
    environment: dict,
    epoch: str,
) -> Path:
    runtime = catalogue(state, name, epoch)
    migration = catalogue(state, name, epoch, migration=True)
    migrate_env = environment | {
        "MP_SHARD_CATALOG_FILE": str(runtime),
        "MP_MIGRATION_SHARD_CATALOG_FILE": str(migration),
        "MP_RECOVERY_EPOCH": epoch,
    }
    if name == "identity":
        application_cli(
            binary,
            "bootstrap-genesis",
            env=migrate_env | {"MP_SHARD_CATALOG_FILE": str(migration)},
            timeout=90,
        )
    else:
        application_cli(binary, "initialize-shards", env=migrate_env, timeout=180)
        if name == "media":
            for command in (
                ("initialize-archive-capacity", str(2 << 30)),
                ("initialize-quota-policy",),
                ("initialize-quota-coordinator",),
                ("initialize-runtime",),
            ):
                application_cli(binary, *command, env=migrate_env, timeout=90)
    return runtime


def application_configs(
    state: Path,
    artifacts: Artifacts,
    dependencies: Dependencies,
    environment: dict,
    addresses: dict,
    listeners: Listeners,
) -> dict:
    binaries, parser, web = artifacts.binaries, artifacts.parser, artifacts.web
    epoch, nats = dependencies.epoch, dependencies.nats
    objects, smtp = dependencies.objects, dependencies.smtp
    origin = "http://" + addresses["web-bff"]
    endpoints = {
        "MP_" + name.upper().replace("-", "_") + "_URL": "https://" + address
        for name, address in addresses.items()
        if name not in ("web-bff", "privacy-journal")
    }
    endpoints["MP_JOURNAL_URL"] = "https://" + addresses["privacy-journal"]
    journal_key = keyring()
    configs = {}
    for name in SERVICES:
        configs[name] = (
            environment
            | tls(state, name)
            | endpoints
            | {
                "MP_LISTEN": addresses[name],
                "MP_DIAGNOSTICS_ADDR": listeners.address(),
                "MP_RECOVERY_EPOCH": epoch,
                "MP_PUBLIC_ORIGIN": origin,
                "MP_NATS_URL": nats,
            }
        )
        if name in SQL_SERVICES:
            configs[name]["MP_DATABASE_MAX_CONNS_PER_SHARD"] = str(
                API_SHARD_CONNECTIONS
            )
            emit("initialize_service", service=name)
            runtime = initialize_database(
                state, name, binaries[name], environment, epoch
            )
            configs[name]["MP_SHARD_CATALOG_FILE"] = str(runtime)
        if name in ("identity", "memories", "media"):
            keys = {"journal": journal_key}
            if name in ("identity", "memories"):
                keys["csrf" if name == "identity" else "cursor"] = keyring()
            if name == "identity":
                keys["mail"] = keyring()
            file = state / (name + "-keys.json")
            private_write(file, json.dumps(keys))
            configs[name]["MP_KEYS_FILE"] = str(file)
    signer = state / "identity-signer.pem"
    shards.command("openssl", "genpkey", "-algorithm", "ED25519", "-out", str(signer))
    configs["identity"] |= {
        "MP_SIGNING_KEY_FILE": str(signer),
        "MP_SIGNING_KEY_ID": "fixture",
        "MP_SMTP_ADDR": smtp.address,
        "MP_SMTP_ALLOW_PLAINTEXT": "true",
        "MP_ENVIRONMENT": "development",
        "MP_MAIL_FROM": "noreply@example.test",
    }
    configs["media"] |= {
        "MP_S3_REGION": objects["region"],
        "MP_S3_BUCKET": objects["bucket"],
        "MP_S3_ENDPOINT": objects["endpoint"],
        "MP_S3_PUBLIC_ENDPOINT": objects["endpoint"],
        "MP_S3_ACCESS_KEY": objects["access_key"],
        "MP_S3_SECRET_KEY": objects["secret_key"],
    }
    configs["archives"] |= {
        "MP_ARCHIVE_INSPECTOR": str(parser),
        "MP_SCRATCH_DIR": str(state / "archive-scratch"),
    }
    replicas = []
    for region in JOURNAL_REGIONS:
        name = "journal-replica-" + region
        address = listeners.address()
        configs[name] = (
            environment
            | tls(state, name)
            | {
                "MP_LISTEN": address,
                "MP_DIAGNOSTICS_ADDR": listeners.address(),
                "MP_JOURNAL_MODE": "replica",
                "MP_JOURNAL_DIR": str(state / name),
            }
        )
        replicas.append(
            {"region": region, "identity": name, "endpoint": "https://" + address}
        )
    replica_file = state / "journal-replicas.json"
    private_write(replica_file, json.dumps({"replicas": replicas}))
    configs["privacy-journal"] |= {
        "MP_JOURNAL_MODE": "coordinator",
        "MP_JOURNAL_REPLICAS_FILE": str(replica_file),
    }
    redis_address = urllib.parse.urlsplit(
        dependencies.redis["MP_TEST_REDIS_URL"]
    ).netloc
    configs["discovery"] |= {
        "MP_REDIS_MODE": "single",
        "MP_REDIS_ADDRESSES": redis_address,
        "MP_REDIS_PASSWORD_FILE": dependencies.redis["MP_TEST_REDIS_PASSWORD_FILE"],
        "MP_REDIS_CACHE_KEY_FILE": dependencies.redis["MP_TEST_REDIS_CACHE_KEY_FILE"],
    }
    cursor = state / "bff-cursor.json"
    private_write(cursor, json.dumps(keyring()))
    configs["web-bff"] |= {
        "MP_WEB_DIR": str(web),
        "MP_COOKIE_NAME": "mp_session",
        "MP_CURSOR_KEYS_FILE": str(cursor),
        "MP_SECURE_COOKIES": "false",
        "MP_CONNECT_ORIGINS": objects["endpoint"],
    }
    (state / "archive-scratch").mkdir(mode=0o700)
    (state / "codec-scratch").mkdir(mode=0o700)
    configs["media"]["MP_SCRATCH_DIR"] = str(state / "codec-scratch")
    return configs


def configure_journal_witness(stack, state, binary, environment):
    storage = json.loads(start_witness_store(stack, state / "witness").read_text())
    credentials = state / "witness-credentials.json"
    private_write(
        credentials,
        json.dumps(
            {
                "access_key": storage["access_key"],
                "secret_key": storage["secret_key"],
            }
        ),
    )
    configuration = state / "witness.json"
    private_write(
        configuration,
        json.dumps(
            {
                "endpoint": storage["endpoint"],
                "region": storage["region"],
                "bucket": storage["bucket"],
                "credentials_file": str(credentials),
                "path_style": True,
                "development": True,
                "ledger_id": str(uuid.uuid4()),
                "site": "local",
                "epoch": 1,
                "partitions": 4,
            }
        ),
    )
    application_cli(
        binary,
        "witness-init",
        "--config",
        str(configuration),
        env=environment,
        timeout=30,
    )
    emit("independent_journal_initialized", partitions=4, local_fixture_only=True)
    return str(configuration)


def import_catalogue(
    state: Path, binary: Path, environment: dict, epoch: str, cities: Path
) -> str:
    sha = hashlib.sha256(cities.read_bytes()).hexdigest()
    for _ in range(2):
        application_cli(
            binary,
            "import-catalog-shards",
            str(cities),
            sha,
            env=environment
            | {
                "MP_MIGRATION_SHARD_CATALOG_FILE": str(
                    state / "catalogues/discovery/migration.json"
                ),
                "MP_RECOVERY_EPOCH": epoch,
            },
            timeout=180,
        )
    emit("actual_catalogue_preparation", primaries=2, repeated=True)
    return sha


def configure_runtime_poolers(stack, state, dependencies, configs):
    from pooler import POOLER_IMAGE, start_pooler

    nodes = {node["id"]: node for node in dependencies.nodes}
    index = 0
    for service in sorted(SQL_SERVICES):
        path = Path(configs[service]["MP_SHARD_CATALOG_FILE"])
        catalog = json.loads(path.read_text())
        for endpoint in catalog["shards"]:
            credential = path.parent / endpoint["dsn_file"]
            dsn = start_pooler(
                stack,
                state,
                nodes[endpoint["id"]],
                dependencies.token,
                index,
                POOLER_IMAGE,
                credential_file=credential,
                server_connections=API_SHARD_CONNECTIONS,
            )
            # Migration DSNs and their catalogue remain direct and untouched.
            private_write(credential, dsn, replace=True)
            endpoint["connection_mode"] = "transaction_pool"
            index += 1
        private_write(path, json.dumps(catalog), replace=True)
    emit("actual_runtime_poolers_ready", poolers=index, services=len(SQL_SERVICES))


def start_applications(
    processes: Processes, artifacts: Artifacts, configs: dict, listeners: Listeners
):
    for region in JOURNAL_REGIONS:
        name = "journal-replica-" + region
        processes.start(
            artifacts.binaries["privacy-journal"], configs[name], label=name
        )
    for name in SERVICES:
        processes.start(artifacts.binaries[name], configs[name])
    for name, roles in WORKER_ROLES.items():
        for role in roles:
            env = configs[name] | {
                "MP_DIAGNOSTICS_ADDR": listeners.address(),
                "MP_DATABASE_MAX_CONNS_PER_SHARD": str(WORKER_SHARD_CONNECTIONS),
            }
            processes.start(
                artifacts.binaries[name],
                env,
                role,
                prefix=artifacts.codec_prefix if role == "codec-worker" else None,
            )


def wait_for_apis(state: Path, processes: Processes, configs: dict, addresses: dict):
    deadline = time.monotonic() + 30
    for name in SERVICES:
        while True:
            processes.check()
            try:
                with urllib.request.urlopen(
                    "http://" + configs[name]["MP_DIAGNOSTICS_ADDR"] + "/health/ready",
                    timeout=1,
                ) as response:
                    if response.status == 204:
                        break
            except (OSError, urllib.error.URLError):
                pass
            if time.monotonic() >= deadline:
                raise RuntimeError("service readiness deadline: " + name)
            time.sleep(0.1)
    # A diagnostics listener can bind before the service's HTTP listener.
    # Wait for the actual mTLS API as well; no fixed startup sleeps.
    client_tls = ssl.create_default_context(cafile=str(state / "pki/web-bff/ca.pem"))
    client_tls.minimum_version = ssl.TLSVersion.TLSv1_3
    client_tls.load_cert_chain(
        str(state / "pki/web-bff/cert.pem"), str(state / "pki/web-bff/key.pem")
    )
    deadline = time.monotonic() + 30
    for name in SERVICES:
        endpoint = (
            ("http://" if name == "web-bff" else "https://")
            + addresses[name]
            + "/health/live"
        )
        while True:
            processes.check()
            try:
                with urllib.request.urlopen(
                    endpoint, context=client_tls, timeout=1
                ) as response:
                    if response.status == 204:
                        break
            except (OSError, urllib.error.URLError):
                pass
            if time.monotonic() >= deadline:
                raise RuntimeError("actual API listener readiness deadline: " + name)
            time.sleep(0.1)


def failure_diagnostics(state: Path, dependencies: Dependencies):
    for node in dependencies.nodes:
        shards.owned(node["container"], dependencies.token)
        diagnostic = subprocess.run(
            [
                "docker",
                "exec",
                node["container"],
                "psql",
                "-X",
                "-q",
                "-t",
                "-A",
                "-U",
                "postgres",
                "-d",
                "postgres",
                "-c",
                "SELECT json_build_object('database',datname,'sessions',count(*),'active',count(*) FILTER(WHERE state='active'),"
                "'waiting_on_lock',count(*) FILTER(WHERE wait_event_type='Lock'),'blocked',sum(cardinality(pg_blocking_pids(pid)))) "
                "FROM pg_stat_activity WHERE usename LIKE 'mp_%_runtime' GROUP BY datname",
            ],
            capture_output=True,
            text=True,
            timeout=5,
        )
        for line in diagnostic.stdout.splitlines():
            try:
                emit("sql_diagnostic", shard=node["id"], **json.loads(line))
            except ValueError:
                pass
    for log in sorted(state.glob("*.log")):
        failures = deque(maxlen=16 if log.stem.endswith("-api") else 2)
        with log.open(errors="replace") as stream:
            for line in stream:
                try:
                    record = json.loads(line)
                except ValueError:
                    continue
                if record.get("level") in ("ERROR", "WARN"):
                    failures.append(record)
        for record in failures:
            emit(
                "process_diagnostic",
                process=log.stem,
                message=record.get("message"),
                cause=record.get("cause"),
                error_code=record.get("error_code"),
                correlation_id=record.get("correlation_id"),
                request_id=record.get("request_id"),
                route=record.get("route"),
                status=record.get("status"),
                duration_ms=record.get("duration_ms"),
            )


def verify_journal_copies(state: Path, dependencies: Dependencies):
    """Match every observed DURABLE database receipt to both real volume files."""
    checked = 0
    sample = None
    expected_receipts = {}
    for node in dependencies.nodes:
        shards.owned(node["container"], dependencies.token)
        for owner in ("identity", "memories", "media"):
            rows = shards.command(
                "docker",
                "exec",
                node["container"],
                "psql",
                "-X",
                "-q",
                "-t",
                "-A",
                "-U",
                "postgres",
                "-d",
                "mp_" + owner,
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                "SELECT id::text || ':' || journal_reference || ':' || envelope_hash FROM app.privacy_intents WHERE state='DURABLE'",
            )
            for row in rows.splitlines():
                event_id, reference, expected = row.split(":")
                if (
                    str(uuid.UUID(event_id)) != event_id
                    or len(reference) != 64
                    or reference != expected
                ):
                    raise RuntimeError("DURABLE journal receipt is invalid")
                for region in JOURNAL_REGIONS:
                    raw = (
                        state
                        / ("journal-replica-" + region)
                        / "events"
                        / hashlib.sha256(event_id.encode()).hexdigest()[:4]
                        / (event_id + ".json")
                    ).read_bytes()
                    if hashlib.sha256(raw).hexdigest() != reference:
                        raise RuntimeError(
                            "DURABLE restriction lacks a matching physical journal copy"
                        )
                previous = expected_receipts.setdefault(event_id, reference)
                if previous != reference:
                    raise RuntimeError("DURABLE replicas disagree about one receipt")
                checked += 1
                sample = raw
    if checked == 0:
        raise RuntimeError("the scenario produced no DURABLE privacy restrictions")
    emit(
        "actual_journal_copies_verified",
        durable_restrictions=checked,
        independent_processes=2,
        local_filesystem_copies=2,
        regional_failure_proof=False,
    )
    return sample, expected_receipts


def verify_journal_pages(state, artifacts, addresses, processes, expected, resume=None):
    """Verify actual coordinator pages with the built Go stream verifier."""
    operator = state / "pki" / "operator"
    tls = ssl.create_default_context(cafile=str(operator / "ca.pem"))
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    tls.load_cert_chain(str(operator / "cert.pem"), str(operator / "key.pem"))
    origin = "https://" + addresses["privacy-journal"] + "/internal/v1/manifest"
    deadline = time.monotonic() + 10

    def read(cursor):
        query = urllib.parse.urlencode(
            {"limit": 1, **({"cursor": cursor} if cursor else {})}
        )
        while True:
            processes.check()
            try:
                response = urllib.request.urlopen(
                    origin + "?" + query, context=tls, timeout=2
                )
            except urllib.error.HTTPError as error:
                response = error
            with response:
                if response.status == 200:
                    body = response.read((512 << 10) + 1)
                    if len(body) > 512 << 10:
                        raise RuntimeError("journal page exceeded its wire bound")
                    return body, json.loads(body)
                pending = (
                    response.status == 503
                    and response.headers.get("Retry-After") == "1"
                )
            if cursor or not pending or time.monotonic() >= deadline:
                raise RuntimeError("actual journal page unavailable")
            time.sleep(min(1, max(0, deadline - time.monotonic())))

    if resume is not None:
        _, page = read(resume["cursor"])
        if page != resume["page"]:
            raise RuntimeError(
                "replica restart changed the signed snapshot continuation"
            )
    verifier = subprocess.Popen(
        [str(artifacts.binaries["privacy-journal"]), "manifest-verify"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    missing = dict(expected)
    cursor = ""
    pages = 0
    items = 0
    continuation = None
    previous_cursor = None
    try:
        while True:
            body, page = read(cursor)
            verifier.stdin.write(body.strip() + b"\n")
            verifier.stdin.flush()
            pages += 1
            for receipt in page["items"]:
                expected_reference = missing.pop(receipt["id"], None)
                if (
                    expected_reference is not None
                    and receipt["reference"] != expected_reference
                ):
                    raise RuntimeError(
                        "HTTP manifest changed a DURABLE database receipt"
                    )
                items += 1
            if previous_cursor is not None and continuation is None:
                continuation = {"cursor": previous_cursor, "page": page}
            previous_cursor = page["next_cursor"]
            if previous_cursor is None:
                break
            cursor = previous_cursor
        verifier.stdin.close()
        verifier.stdin = None
        output, _ = verifier.communicate(timeout=10)
        if verifier.returncode or len(output) > 4096:
            raise RuntimeError("actual Go manifest stream verification failed")
        summary = json.loads(output)
        if missing or summary["count"] != items or items == 0:
            raise RuntimeError("HTTP manifest omitted an observed DURABLE receipt")
    finally:
        if verifier.poll() is None:
            verifier.kill()
        verifier.wait(timeout=10)
    emit(
        "actual_journal_pages_verified",
        pages=pages,
        receipts=items,
        durable_receipts=len(expected),
        signed_cursor_after_restart=resume is not None,
        complete_go_stream_verification=True,
    )
    return continuation


def verify_journal_process_recovery(
    state, artifacts, configs, addresses, processes, raw
):
    """Stop one tracked replica process; replay a real persisted envelope."""
    event = json.loads(raw)
    peer_name = "journal-replica-" + JOURNAL_REGIONS[1]
    processes.stop(peer_name + ":api")
    producer = state / "pki" / event["producer"]
    tls = ssl.create_default_context(cafile=str(producer / "ca.pem"))
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    tls.load_cert_chain(str(producer / "cert.pem"), str(producer / "key.pem"))
    url = (
        "https://" + addresses["privacy-journal"] + "/internal/v1/events/" + event["id"]
    )

    def append():
        request = urllib.request.Request(
            url, data=raw, method="PUT", headers={"Content-Type": "application/json"}
        )
        try:
            response = urllib.request.urlopen(request, context=tls, timeout=2)
        except urllib.error.HTTPError as error:
            response = error
        with response:
            return response.status, response.read(4097)

    status, _ = append()
    if status != 503:
        raise RuntimeError(
            "stopped journal replica still allowed a final acknowledgement"
        )
    processes.start(
        artifacts.binaries["privacy-journal"],
        configs[peer_name],
        label=peer_name + "-restart",
    )
    ready = "http://" + configs[peer_name]["MP_DIAGNOSTICS_ADDR"] + "/health/ready"
    deadline = time.monotonic() + 10
    while True:
        processes.check()
        try:
            with urllib.request.urlopen(ready, timeout=1) as response:
                if response.status == 204:
                    break
        except (OSError, urllib.error.URLError):
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError("restarted journal replica failed readiness")
        time.sleep(0.05)
    status, body = append()
    if status != 200 or len(body) > 4096:
        raise RuntimeError("journal replay did not complete after replica restart")
    receipt = json.loads(body)
    if (
        receipt.get("id") != event["id"]
        or receipt.get("reference") != hashlib.sha256(raw).hexdigest()
        or receipt.get("digest") != receipt.get("reference")
    ):
        raise RuntimeError("journal restart changed the durable receipt")
    emit(
        "actual_journal_replica_process_recovered",
        stopped_replica_status=503,
        replayed_status=200,
        immutable_receipt=True,
        local_process_failure_only=True,
    )


def verify_independent_checkpoint(artifacts, configs, receipts):
    environment = configs["privacy-journal"]
    response = application_cli(
        artifacts.binaries["privacy-journal"],
        "witness-checkpoint",
        "--config",
        environment["MP_JOURNAL_WITNESS_FILE"],
        env=environment,
        timeout=60,
    )
    checkpoint = json.loads(response)
    reference = checkpoint["reference"]
    if len(reference) != 64 or any(
        char not in "0123456789abcdef" for char in reference
    ):
        raise RuntimeError("actual checkpoint command returned an invalid reference")
    count = checkpoint["summary"]["count"]
    if count < len(receipts):
        raise RuntimeError("independent checkpoint omitted a durable receipt")
    emit(
        "actual_independent_checkpoint_published",
        durable_receipts=len(receipts),
        checkpoint_receipts=count,
        local_s3_fixture_only=True,
    )


def verify_map_cache(diagnostics, dependencies, read_map, memory_id):
    keys = {
        "miss": 'memoryplanet_discovery_cache_reads_total{outcome="miss"}',
        "hit": 'memoryplanet_discovery_cache_reads_total{outcome="hit"}',
        "unavailable": 'memoryplanet_discovery_cache_reads_total{outcome="unavailable"}',
        "load": 'memoryplanet_discovery_candidate_loads_total{outcome="success"}',
    }

    def counters():
        with urllib.request.urlopen(f"http://{diagnostics}/metrics", timeout=2) as response:
            metrics = response.read(262145)
        if len(metrics) > 262144:
            raise RuntimeError("Discovery fixture metrics exceeded the expected size")
        values = dict(
            line.split(maxsplit=1) for line in metrics.decode().splitlines()
            if line and not line.startswith("#")
        )
        return {key: float(values[metric]) for key, metric in keys.items()}

    def checked_map():
        response = read_map()
        items = response.json()["items"]
        if [item.get("id") for item in items] != [memory_id]:
            raise RuntimeError("Redis state changed the visible map result")
        directives = {part.strip() for part in response.headers.get("cache-control", "").split(",")}
        if not {"private", "no-store"} <= directives:
            raise RuntimeError("the map response with private coordinates is cacheable")
        return items

    baseline = counters()
    expected = checked_map()
    cold = counters()
    if cold["miss"] != baseline["miss"] + 1 or cold["load"] != baseline["load"] + 1:
        raise RuntimeError("a cold viewport did not use the Discovery database")
    if checked_map() != expected:
        raise RuntimeError("a cache hit changed the map response")
    warm = counters()
    if warm["hit"] != cold["hit"] + 1 or warm["load"] != cold["load"]:
        raise RuntimeError("the second viewport request did not use Redis alone for candidates")

    name = f"mp-integration-redis-{dependencies.token}"
    container = json.loads(shards.command("docker", "inspect", "--type", "container", name))[0]
    if container["Config"].get("Labels", {}).get(REDIS_TEST_LABEL) != dependencies.token:
        raise RuntimeError("refusing to alter Redis outside this fixture")
    # Pause the disposable Redis server long enough for one cache read to
    # time out. Redis automatically resumes; no service settings are changed.
    reply = shards.command(
        "docker", "exec", name, "sh", "-c",
        'REDISCLI_AUTH="$(cat /run/credentials/operator-password)" exec redis-cli --tls '
        '--cacert /run/workload/ca.pem --cert /run/workload/cert.pem '
        '--key /run/workload/key.pem --user fixture-operator -h 127.0.0.1 -p 6379 '
        'CLIENT PAUSE 2000 ALL',
        timeout=5,
    )
    if reply != "OK":
        raise RuntimeError("could not pause fixture Redis")
    if checked_map() != expected:
        raise RuntimeError("a cache timeout changed the map response")
    stalled = counters()
    if stalled["unavailable"] != warm["unavailable"] + 1 or stalled["load"] != warm["load"] + 1:
        raise RuntimeError("a Redis timeout did not fall back to the Discovery database")
    emit(
        "actual_map_cache_paths", miss_loads=1, cached_loads=0, timeout_loads=1,
        same_visible_points=True, private_no_store=True,
    )


@contextmanager
def revocation_outage(
    processes, artifacts, configs, listeners, dependencies, owner, editor, memory_id
):
    from system_purge import query
    from system_sharing import primary, shared_map

    node = primary(owner)
    owner_id = str(uuid.UUID(owner.user["id"]))
    memory_id = str(uuid.UUID(memory_id))

    def projection():
        processes.check()
        return query(dependencies, node, "discovery", f"""
            SELECT COALESCE((
                SELECT json_build_object('build', s.current_build, 'revision', s.revision)
                FROM app.owner_segments s
                JOIN app.candidate_points p
                    ON p.owner_id=s.owner_id AND p.build_id=s.current_build
                WHERE s.owner_id='{owner_id}' AND p.memory_id='{memory_id}'
            ), 'null'::json)
        """)

    def confirm_retry(operation_id):
        eventually(
            "the revocation job to retry a real journal write",
            lambda: query(dependencies, node, "memories", f"""
                SELECT to_json(EXISTS (
                    SELECT 1
                    FROM app.jobs j
                    JOIN app.job_attempts a ON a.job_id=j.id
                    WHERE j.owner_id='{owner_id}' AND j.aggregate_id='{operation_id}'
                        AND j.kind='PRIVACY_JOURNAL' AND a.error_code='dependency_unavailable'
                        AND a.finished_at IS NOT NULL
                ))
            """),
            timeout=30, interval=0.5,
        )

    before = eventually("the shared pin in the Discovery projection", projection, timeout=30)
    verify_map_cache(
        configs["discovery"]["MP_DIAGNOSTICS_ADDR"], dependencies,
        lambda: shared_map(editor, owner_id, east=69.24), memory_id,
    )
    peer = "journal-replica-" + JOURNAL_REGIONS[1]
    processes.stop("discovery:worker")
    processes.stop(peer + ":api")
    try:
        yield confirm_retry
        if projection() != before:
            raise RuntimeError("Discovery replaced the stale pin during the outage")
    finally:
        processes.start(artifacts.binaries["privacy-journal"], configs[peer], label=peer)
        processes.start(artifacts.binaries["discovery"], configs["discovery"] | {
            "MP_DIAGNOSTICS_ADDR": listeners.address(),
            "MP_DATABASE_MAX_CONNS_PER_SHARD": str(WORKER_SHARD_CONNECTIONS),
        }, "worker")


def run(
    postgres_image: str,
    codec_image: str,
    cities_archive: Path,
    *,
    browser=False,
    poolers=False,
    defer_callbacks=False,
    journeys=False,
    journeys_only=False,
    purge_only=False,
    revocation_only=False,
):
    if purge_only and (browser or defer_callbacks or journeys or journeys_only):
        raise RuntimeError("purge-only mode requires an independent fixture run")
    if journeys_only and (browser or defer_callbacks):
        raise RuntimeError(
            "journey-only mode cannot defer callbacks or run browser scenarios"
        )
    if revocation_only and (
        browser or defer_callbacks or journeys or journeys_only or purge_only
    ):
        raise RuntimeError("revocation-only mode requires an independent fixture run")
    if sys.platform != "linux":
        raise RuntimeError("the native full-process check requires Linux")
    shards.local_docker_only()
    cities = cities_archive.resolve(strict=True)
    if not cities.is_file() or cities.stat().st_size > 64 << 20:
        raise RuntimeError("a bounded complete GeoNames cities500 archive is required")
    os.umask(0o077)
    environment = clean_environment()
    with tempfile.TemporaryDirectory(
        prefix="mp-system-"
    ) as temporary, ExitStack() as stack:
        state = Path(temporary)
        artifacts = build_artifacts(
            state, stack, environment, codec_image, journeys=journeys or journeys_only
        )
        dependencies = start_dependencies(
            state, stack, artifacts, environment, postgres_image
        )
        listeners = Listeners()
        addresses = {name: listeners.address() for name in SERVICES}
        configs = application_configs(
            state, artifacts, dependencies, environment, addresses, listeners
        )
        configs["privacy-journal"]["MP_JOURNAL_WITNESS_FILE"] = (
            configure_journal_witness(
                stack,
                state,
                artifacts.binaries["privacy-journal"],
                configs["privacy-journal"],
            )
        )
        configs["discovery"]["MP_GEONAMES_SHA256"] = import_catalogue(
            state,
            artifacts.binaries["discovery"],
            environment,
            dependencies.epoch,
            cities,
        )
        cors = environment | {
            key: value
            for key, value in configs["media"].items()
            if key.startswith("MP_S3_") or key == "MP_PUBLIC_ORIGIN"
        }
        for _ in range(2):
            application_cli(
                artifacts.binaries["media"], "configure-cors", env=cors, timeout=20
            )
        emit(
            "actual_cors_preparation",
            repeated=True,
            database_credentials=False,
            runtime_keys=False,
        )
        if defer_callbacks:
            from system_events import defer_result_callbacks

            defer_result_callbacks(dependencies)
            emit("isolated_result_callbacks_deferred", production_changes=False)
        if poolers:
            configure_runtime_poolers(stack, state, dependencies, configs)
        processes = Processes(state)
        # Stop applications before removing their dependencies and private files.
        stack.callback(processes.close)
        start_applications(processes, artifacts, configs, listeners)
        wait_for_apis(state, processes, configs, addresses)
        emit(
            "actual_services_ready",
            services=len(SERVICES),
            sql_primaries=2,
            database_transport="transaction_pool" if poolers else "direct",
            journal_storage_processes=len(JOURNAL_REGIONS),
        )
        from system_scenarios import exercise
        from system_sharing import exercise_shared

        try:
            origin = "http://" + addresses["web-bff"]
            if purge_only:
                from system_purge import verify_purge

                verify_purge(origin, dependencies, processes.check)
                verify_journal_copies(state, dependencies)
                processes.check()
                processes.close()
                emit("selected_purge_scenario_passed")
                return
            if revocation_only:
                def outage(owner, editor, memory_id):
                    return revocation_outage(
                        processes, artifacts, configs, listeners, dependencies, owner, editor, memory_id
                    )

                exercise_shared(
                    origin, dependencies.smtp, processes.check, revocation_fault=outage
                )
                verify_journal_copies(state, dependencies)
                processes.check()
                processes.close()
                emit("selected_revocation_scenario_passed")
                return
            if journeys_only:
                from system_journey import verify_mutations

                verify_mutations(
                    artifacts.journey_reads,
                    state,
                    environment
                    | {"MP_JOURNEY_PROBER_BINARY": str(artifacts.journey_prober)},
                    origin,
                    dependencies.smtp,
                    configs["media"]["MP_S3_PUBLIC_ENDPOINT"],
                )
                processes.check()
                processes.close()
                emit("selected_journey_scenarios_passed")
                return
            exercise(origin, dependencies.smtp, processes.check)
            observer = None
            if browser:
                from system_browser import exercise as observe_browser

                observer = observe_browser
            verify_preserved = exercise_shared(
                origin, dependencies.smtp, processes.check, observe=observer
            )
            from system_events import verify_binding_delivery, verify_ready_delivery

            emit(
                "actual_attachment_binding_delivery",
                **verify_binding_delivery(dependencies, processes.check),
            )

            emit(
                "actual_file_ready_delivery",
                **verify_ready_delivery(
                    dependencies, processes.check, callbacks_deferred=defer_callbacks
                ),
            )
            if defer_callbacks:
                from system_events import release_result_callbacks

                release_result_callbacks(dependencies)
                emit("isolated_result_callbacks_resumed", production_changes=False)
            if journeys:
                from system_journey import verify_http_client

                verify_http_client(
                    artifacts.journey_client,
                    artifacts.journey_reads,
                    state,
                    environment
                    | {"MP_JOURNEY_PROBER_BINARY": str(artifacts.journey_prober)},
                    origin,
                    dependencies.smtp,
                    configs["media"]["MP_S3_PUBLIC_ENDPOINT"],
                )
                from system_journey import verify_mutations

                verify_mutations(
                    artifacts.journey_reads,
                    state,
                    environment
                    | {"MP_JOURNEY_PROBER_BINARY": str(artifacts.journey_prober)},
                    origin,
                    dependencies.smtp,
                    configs["media"]["MP_S3_PUBLIC_ENDPOINT"],
                )
                processes.check()
            for owner in sorted(SQL_SERVICES):
                application_cli(
                    artifacts.binaries[owner],
                    "migrate-shards",
                    env=configs[owner]
                    | {
                        "MP_MIGRATION_SHARD_CATALOG_FILE": str(
                            state / "catalogues" / owner / "migration.json"
                        )
                    },
                    timeout=180,
                )
            verify_preserved()
            emit(
                "actual_repeated_schema_preparation",
                services=5,
                physical_databases=10,
                saved_memory=True,
                owner_quota=True,
                private_files=True,
                revoked_access=True,
            )
            processes.check()
            raw, receipts = verify_journal_copies(state, dependencies)
            verify_independent_checkpoint(artifacts, configs, receipts)
            continuation = verify_journal_pages(
                state, artifacts, addresses, processes, receipts
            )
            if continuation is None:
                raise RuntimeError(
                    "scenario did not exercise a multi-page journal cursor"
                )
            verify_journal_process_recovery(
                state, artifacts, configs, addresses, processes, raw
            )
            _, receipts = verify_journal_copies(state, dependencies)
            verify_journal_pages(
                state, artifacts, addresses, processes, receipts, continuation
            )
        except BaseException:
            failure_diagnostics(state, dependencies)
            raise
        processes.close()
        emit("implemented_user_scenarios_passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres-image", required=True)
    parser.add_argument("--codec-tools-image", required=True)
    parser.add_argument(
        "--cities-archive",
        type=Path,
        required=True,
        help="Complete GeoNames cities500.zip; imported by the actual production CLI",
    )
    parser.add_argument(
        "--browser",
        action="store_true",
        help="Also exercise the actual SPA in local Chromium with signed S3 uploads",
    )
    parser.add_argument(
        "--poolers",
        action="store_true",
        help="Route every runtime SQL endpoint through actual verified-TLS PgBouncer; migrations stay direct",
    )
    parser.add_argument(
        "--defer-result-callbacks",
        action="store_true",
        help="Defer ASSET_RESULT jobs in fresh fixture databases to require real file_ready consumption",
    )
    parser.add_argument(
        "--journeys",
        action="store_true",
        help="Check the actual prober public HTTP client, 5 MiB S3 upload and quota cleanup",
    )
    parser.add_argument(
        "--journeys-only",
        action="store_true",
        help="Only the six real journey actions and restart/cleanup; omit unrelated legacy scenarios",
    )
    parser.add_argument(
        "--purge-only",
        action="store_true",
        help="Exercise trash expiry, journal acknowledgement and object deletion on the local stand",
    )
    parser.add_argument(
        "--revocation-only",
        action="store_true",
        help="Exercise album access revocation with a stale index and one journal copy down",
    )
    args = parser.parse_args()
    if args.journeys_only and (args.browser or args.defer_result_callbacks):
        parser.error(
            "--journeys-only cannot be combined with --browser or --defer-result-callbacks"
        )
    try:
        run(
            args.postgres_image,
            args.codec_tools_image,
            args.cities_archive,
            browser=args.browser,
            poolers=args.poolers,
            defer_callbacks=args.defer_result_callbacks,
            journeys=args.journeys,
            journeys_only=args.journeys_only,
            purge_only=args.purge_only,
            revocation_only=args.revocation_only,
        )
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(str(error), flush=True)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
