#!/usr/bin/env python3
"""Verify SQL bucket routing on two fresh, TLS-only PostgreSQL primaries."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
import tempfile
import time
import uuid
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import urlencode, urlsplit, urlunsplit

from check import (
    NATS_IMAGE,
    bootstrap_database,
    broker_configuration,
    published_port,
    start_redis,
)
from pki import certificates, private_write
from object_store import start_object_store
from redis_cluster import local_docker_only

ROOT = Path(__file__).resolve().parents[2]
LABEL = "memoryplanet.test.sql-shards"

# Each feature group has its own existing 90-second test deadline. A deadline
# shared by every unrelated feature measures their cumulative runtime rather
# than whether one scenario is stuck. Application/request limits stay separate.
MEMORIES_CASE_GROUPS = {
    "reads": (
        "TestRoutedMemoryReads",
        "TestRoutedLibraryReads",
        "TestStageLegacyLibraryPreservesAuthorshipAndAccess",
        "TestLegacyCardReadParityAfterSharding",
        "TestRoutedSocialReads",
        "TestRoutedMapReads",
        "TestRoutedProjectionPages",
        "TestRoutedMapIndex",
        "TestRoutedOwnerServices",
    ),
    "content": (
        "TestRoutedMemoryCommands",
        "TestRoutedLibraryCommands",
        "TestRoutedAttachments",
        "TestRoutedUploads",
        "TestRoutedMaterialCommands",
        "TestRoutedEconomy",
        "TestRoutedAttachmentActions",
        "TestRoutedArchives",
    ),
    "workflows": (
        "TestRoutedPrivacyOperations",
        "TestRoutedRelations",
        "TestRoutedPublicReplays",
        "TestRoutedJobs",
        "TestRoutedOwnerDeletion",
        "TestRoutedRequestRepository",
        "TestRoutedPublicHTTPRequests",
    ),
}
MEMORIES_CASES = tuple(case for group in MEMORIES_CASE_GROUPS.values() for case in group)

MEMORIES_PAUSED_CASES = (
    "TestPublicReplayWithUnrelatedPausedPrimary",
    "TestMemoryReadsWithUnrelatedPausedPrimary",
    "TestMemoryCommandsWithUnrelatedPausedPrimary",
    "TestLibraryCommandsWithUnrelatedPausedPrimary",
    "TestPrivacyOperationWithUnrelatedPausedPrimary",
    "TestLibraryReadsWithUnrelatedPausedPrimary",
    "TestRelationsWithUnrelatedPausedPrimary",
    "TestSocialReadsWithUnrelatedPausedPrimary",
    "TestMapReadsWithUnrelatedPausedPrimary",
    "TestProjectionPagesWithUnrelatedPausedPrimary",
    "TestMapIndexWithUnrelatedPausedPrimary",
    "TestAttachmentsWithUnrelatedPausedPrimary",
    "TestUploadsWithUnrelatedPausedPrimary",
    "TestMaterialCommandsWithUnrelatedPausedPrimary",
    "TestEconomyWithUnrelatedPausedPrimary",
    "TestActionsWithUnrelatedPausedPrimary",
    "TestArchivesWithUnrelatedPausedPrimary",
    "TestOwnerServicesWithUnrelatedPausedPrimary",
    "TestJobsWithUnrelatedPausedPrimary",
    "TestOwnerDeletionWithUnrelatedPausedPrimary",
    "TestRequestRepositoryWithUnrelatedPausedPrimary",
    "TestPublicHTTPWithUnrelatedPausedPrimary",
)

# Each fresh primary holds many isolated test databases. Recycle WAL within the
# fixed tmpfs budget; PostgreSQL defaults allow more WAL than this fixture disk.
START = """set -eu
cp /run/input/cert.pem /run/pg/cert.pem
cp /run/input/key.pem /run/pg/key.pem
cp /run/input/ca.pem /run/pg/ca.pem
cp /run/input/admin-password /run/pg/admin-password
chmod 600 /run/pg/key.pem /run/pg/admin-password
chown -R 26:26 /run/pg
runuser -u postgres -- initdb -D /var/lib/postgresql/data --no-locale --encoding=UTF8 --auth-local=trust --auth-host=scram-sha-256 --pwfile=/run/pg/admin-password >/dev/null
printf '%s\n' 'local all all trust' 'hostssl all all 0.0.0.0/0 scram-sha-256' 'hostnossl all all 0.0.0.0/0 reject' | runuser -u postgres -- tee /var/lib/postgresql/data/pg_hba.conf >/dev/null
exec runuser -u postgres -- postgres -D /var/lib/postgresql/data \
 -c listen_addresses=0.0.0.0 -c unix_socket_directories=/tmp \
 -c ssl=on -c ssl_cert_file=/run/pg/cert.pem -c ssl_key_file=/run/pg/key.pem \
 -c ssl_ca_file=/run/pg/ca.pem -c ssl_min_protocol_version=TLSv1.3 \
 -c ssl_max_protocol_version=TLSv1.3 -c max_connections={max_connections} \
 -c max_prepared_transactions=16 -c shared_buffers=32MB \
 -c max_wal_size=64MB -c min_wal_size=32MB -c checkpoint_timeout=30s \
 -c checkpoint_completion_target=0.5 \
 -c log_min_messages=error -c log_min_error_statement=panic
"""


def command(*args: str, **kwargs) -> str:
    result = subprocess.run(
        args,
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=kwargs.pop("timeout", 30),
        **kwargs,
    )
    if result.returncode:
        # SQL, DSNs and private certificate paths never reach the test transcript.
        if args[:3] == ("go", "test", "-c") or args[:2] == ("go", "build"):
            # Compilation precedes private fixture creation; retain useful source diagnostics.
            raise RuntimeError(
                "integration test compilation failed:\n" + result.stderr[-4000:]
            )
        raise RuntimeError(f"{args[0]} failed in the isolated shard fixture")
    return result.stdout.strip()


def owned(name: str, token: str) -> dict:
    state = json.loads(command("docker", "inspect", name))[0]
    if state["Config"].get("Labels", {}).get(LABEL) != token:
        raise RuntimeError("refusing to alter a container outside this fixture")
    return state


def cleanup(name: str, token: str) -> None:
    try:
        state = owned(name, token)
        if state["State"].get("Paused"):
            command("docker", "unpause", name)
        command("docker", "rm", "-f", "-v", name)
    except (RuntimeError, subprocess.TimeoutExpired):
        print(
            "Could not clean a fixture container; inspect its test label.", flush=True
        )


def sql(container: str, source: str) -> None:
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
        input=source,
    )


def start(
    stack: ExitStack,
    state: Path,
    image: str,
    token: str,
    index: int,
    *,
    cohorts: bool = True,
    max_connections: int = 30,
    cpus: int = 1,
) -> dict:
    if not isinstance(max_connections, int) or max_connections < 6:
        raise ValueError("PostgreSQL requires runtime and reserved fixture connections")
    if not isinstance(cpus, int) or cpus < 1:
        raise ValueError("positive PostgreSQL CPU allocation required")
    directory = state / f"input-{index}"
    directory.mkdir(mode=0o755)
    # The caller may use umask 077. Only this read-only mounted leaf must be
    # traversable by the capability-restricted container; its parent stays 0700.
    directory.chmod(0o755)
    for filename in ("cert.pem", "key.pem", "ca.pem"):
        shutil.copyfile(state / "pki/postgres" / filename, directory / filename)
        (directory / filename).chmod(0o644)
    # The outer temporary directory is 0700. Only this leaf is mounted; the
    # entrypoint immediately copies its key to a private, postgres-owned tmpfs.
    password = secrets.token_urlsafe(32)
    (directory / "admin-password").write_text(password)
    (directory / "admin-password").chmod(0o644)
    name = f"mp-sql-shards-{token}-{index}"
    stack.callback(cleanup, name, token)
    command(
        "docker",
        "run",
        "-d",
        "--name",
        name,
        "--label",
        f"{LABEL}={token}",
        "--user",
        "0:0",
        "--read-only",
        "--cap-drop=ALL",
        "--cap-add=CHOWN",
        "--cap-add=SETUID",
        "--cap-add=SETGID",
        "--security-opt=no-new-privileges",
        "--memory=1g",
        "--cpus=" + str(cpus),
        "--tmpfs",
        "/var/lib/postgresql/data:rw,mode=0700,uid=26,gid=26,size=768m",
        "--tmpfs",
        "/run/pg:rw,mode=0755,size=1m",
        "--tmpfs",
        "/tmp:rw,mode=1777,size=16m",
        "-e",
        "PGHOST=/tmp",
        "-p",
        "127.0.0.1::5432",
        "-v",
        f"{directory}:/run/input:ro",
        "--entrypoint",
        "sh",
        image,
        "-c",
        START.format(max_connections=max_connections),
    )
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        status = owned(name, token)
        if not status["State"]["Running"]:
            # This phase precedes role creation; initialization logs contain no SQL or DSNs.
            output = subprocess.run(
                ["docker", "logs", name], capture_output=True, text=True, timeout=10
            )
            raise RuntimeError(
                "PostgreSQL initialization failed: " + output.stderr[-1800:]
            )
        ready = subprocess.run(
            ["docker", "exec", name, "pg_isready", "-U", "postgres"],
            capture_output=True,
            timeout=5,
        )
        if ready.returncode == 0:
            break
        time.sleep(0.1)
    else:
        raise RuntimeError("isolated PostgreSQL did not become ready")
    runtime, migration = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    identity_runtime, identity_migration = (
        secrets.token_urlsafe(32),
        secrets.token_urlsafe(32),
    )
    memories_runtime, memories_migration = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    media_runtime, media_migration = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    archives_runtime, archives_migration = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    bootstrap_database(
        name,
        {
            "postgres_password": password,
            "owners": {
                "discovery": {
                    "runtime_password": runtime,
                    "migration_password": migration,
                },
                "identity": {
                    "runtime_password": identity_runtime,
                    "migration_password": identity_migration,
                },
                "memories": {
                    "runtime_password": memories_runtime,
                    "migration_password": memories_migration,
                },
                "media": {
                    "runtime_password": media_runtime,
                    "migration_password": media_migration,
                },
                "archives": {
                    "runtime_password": archives_runtime,
                    "migration_password": archives_migration,
                },
            },
        },
    )
    cohort_schema = r"""
\connect postgres
CREATE DATABASE mp_archives_runtime OWNER mp_archives_owner;
REVOKE ALL ON DATABASE mp_archives_runtime FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_archives_runtime TO mp_archives_runtime,mp_archives_migration;
\connect mp_archives_runtime
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_archives_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_archives_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_archives_runtime;
\connect postgres
CREATE DATABASE mp_archives_process OWNER mp_archives_owner;
REVOKE ALL ON DATABASE mp_archives_process FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_archives_process TO mp_archives_runtime,mp_archives_migration;
\connect mp_archives_process
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_archives_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_archives_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_archives_runtime;
\connect postgres
CREATE DATABASE mp_media_policy OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_policy FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_policy TO mp_media_runtime,mp_media_migration;
\connect mp_media_policy
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_workflows OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_workflows FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_workflows TO mp_media_runtime,mp_media_migration;
\connect mp_media_workflows
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_runtime OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_runtime FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_runtime TO mp_media_runtime,mp_media_migration;
\connect mp_media_runtime
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_process OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_process FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_process TO mp_media_runtime,mp_media_migration;
\connect mp_media_process
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_codec_image OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_codec_image FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_codec_image TO mp_media_runtime,mp_media_migration;
\connect mp_media_codec_image
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_codec_video OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_codec_video FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_codec_video TO mp_media_runtime,mp_media_migration;
\connect mp_media_codec_video
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_quota_pressure OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_quota_pressure FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_quota_pressure TO mp_media_runtime,mp_media_migration;
\connect mp_media_quota_pressure
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_inventory OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_inventory FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_inventory TO mp_media_runtime,mp_media_migration;
\connect mp_media_inventory
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_repairs OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_repairs FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_repairs TO mp_media_runtime,mp_media_migration;
\connect mp_media_repairs
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_quotas OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_quotas FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_quotas TO mp_media_runtime,mp_media_migration;
\connect mp_media_quotas
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_capacity OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_capacity FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_capacity TO mp_media_runtime,mp_media_migration;
\connect mp_media_capacity
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect postgres
CREATE DATABASE mp_media_jobs OWNER mp_media_owner;
REVOKE ALL ON DATABASE mp_media_jobs FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_media_jobs TO mp_media_runtime,mp_media_migration;
\connect mp_media_jobs
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_media_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_media_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_media_runtime;
\connect mp_memories
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_commands OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_commands FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_commands TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_commands
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_library OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_library FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_library TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_library
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_operations OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_operations FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_operations TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_operations
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_requests OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_requests FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_requests TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_requests
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_http OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_http FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_http TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_http
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_replays OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_replays FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_replays TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_replays
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_process OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_process FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_process TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_process
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_deletions OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_deletions FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_deletions TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_deletions
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_jobs OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_jobs FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_jobs TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_jobs
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_owner_services OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_owner_services FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_owner_services TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_owner_services
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_archives OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_archives FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_archives TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_archives
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_actions OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_actions FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_actions TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_actions
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_economy OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_economy FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_economy TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_economy
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_materials OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_materials FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_materials TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_materials
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_uploads OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_uploads FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_uploads TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_uploads
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_attachments OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_attachments FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_attachments TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_attachments
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_map_index OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_map_index FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_map_index TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_map_index
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_projection_pages OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_projection_pages FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_projection_pages TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_projection_pages
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_map OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_map FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_map TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_map
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_social OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_social FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_social TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_social
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_relations OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_relations FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_relations TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_relations
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_memories_library_reads OWNER mp_memories_owner;
REVOKE ALL ON DATABASE mp_memories_library_reads FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_memories_library_reads TO mp_memories_runtime,mp_memories_migration;
\connect mp_memories_library_reads
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_memories_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_memories_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_memories_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_identity_registration OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_registration FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_registration TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_registration
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_background OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_background FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_background TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_background
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_outbox OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_outbox FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_outbox TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_outbox
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_admin OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_admin FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_admin TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_admin
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_api OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_api FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_api TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_api
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_genesis OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_genesis FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_genesis TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_genesis
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_genesis_reject OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_genesis_reject FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_genesis_reject TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_genesis_reject
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_genesis_resume OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_genesis_resume FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_genesis_resume TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_genesis_resume
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_operator OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_operator FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_operator TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_operator
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_directory OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_directory FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_directory TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_directory
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE mp_identity_worker OWNER mp_identity_owner;
REVOKE ALL ON DATABASE mp_identity_worker FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_identity_worker TO mp_identity_runtime,mp_identity_migration;
\connect mp_identity_worker
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_identity_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_identity_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_identity_runtime;
\connect postgres
CREATE DATABASE routing_control OWNER mp_discovery_owner;
REVOKE ALL ON DATABASE routing_control FROM PUBLIC;
GRANT CONNECT ON DATABASE routing_control TO mp_discovery_runtime,mp_discovery_migration;
\connect routing_control
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_discovery_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_discovery_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_discovery_runtime;
\connect postgres
CREATE DATABASE routing_prepared OWNER mp_discovery_owner;
REVOKE ALL ON DATABASE routing_prepared FROM PUBLIC;
GRANT CONNECT ON DATABASE routing_prepared TO mp_discovery_runtime,mp_discovery_migration;
\connect routing_prepared
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_discovery_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_discovery_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_discovery_runtime;
\connect postgres
CREATE DATABASE routing_core OWNER mp_discovery_owner;
REVOKE ALL ON DATABASE routing_core FROM PUBLIC;
GRANT CONNECT ON DATABASE routing_core TO mp_discovery_runtime,mp_discovery_migration;
\connect routing_core
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_discovery_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_discovery_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_discovery_runtime;
\connect mp_discovery
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_discovery_events OWNER mp_discovery_owner;
REVOKE ALL ON DATABASE mp_discovery_events FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_discovery_events TO mp_discovery_runtime,mp_discovery_migration;
\connect mp_discovery_events
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_discovery_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_discovery_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_discovery_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_discovery_api OWNER mp_discovery_owner;
REVOKE ALL ON DATABASE mp_discovery_api FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_discovery_api TO mp_discovery_runtime,mp_discovery_migration;
\connect mp_discovery_api
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_discovery_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_discovery_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_discovery_runtime;
CREATE EXTENSION postgis;
\connect postgres
CREATE DATABASE mp_discovery_jobs OWNER mp_discovery_owner;
REVOKE ALL ON DATABASE mp_discovery_jobs FROM PUBLIC;
GRANT CONNECT ON DATABASE mp_discovery_jobs TO mp_discovery_runtime,mp_discovery_migration;
\connect mp_discovery_jobs
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA app AUTHORIZATION mp_discovery_owner;
CREATE SCHEMA runtime AUTHORIZATION mp_discovery_owner;
GRANT USAGE ON SCHEMA app,runtime TO mp_discovery_runtime;
CREATE EXTENSION postgis;
"""
    if cohorts:
        sql(name, cohort_schema)
    else:
        # Whole-application checks use only the five service databases. Empty
        # feature cohorts would consume most of the fixed PostgreSQL tmpfs.
        sql(name, r"""
\connect mp_memories
CREATE EXTENSION postgis;
\connect mp_discovery
CREATE EXTENSION postgis;
""")
    port = published_port(name, 5432)
    query = urlencode(
        {
            "sslmode": "verify-full",
            "sslrootcert": str(state / "pki/postgres/ca.pem"),
            "target_session_attrs": "read-write",
            "channel_binding": "require",
        }
    )
    for kind, user, secret in (
        ("admin", "fixture_operator", password),
        ("migration", "mp_discovery_migration", migration),
        ("runtime", "mp_discovery_runtime", runtime),
    ):
        private_write(
            state / f"node-{index}.{kind}.dsn",
            f"postgresql://{user}:{secret}@127.0.0.1:{port}/mp_discovery?{query}",
        )
    for kind, user, secret in (
        ("admin", "fixture_operator", password),
        ("migration", "mp_identity_migration", identity_migration),
        ("runtime", "mp_identity_runtime", identity_runtime),
    ):
        private_write(
            state / f"node-{index}.identity.{kind}.dsn",
            f"postgresql://{user}:{secret}@127.0.0.1:{port}/mp_identity?{query}",
        )
    for kind, user, secret in (
        ("admin", "fixture_operator", password),
        ("migration", "mp_memories_migration", memories_migration),
        ("runtime", "mp_memories_runtime", memories_runtime),
    ):
        private_write(
            state / f"node-{index}.memories.{kind}.dsn",
            f"postgresql://{user}:{secret}@127.0.0.1:{port}/mp_memories?{query}",
        )
    for kind, user, secret in (
        ("admin", "fixture_operator", password),
        ("migration", "mp_media_migration", media_migration),
        ("runtime", "mp_media_runtime", media_runtime),
    ):
        private_write(
            state / f"node-{index}.media.{kind}.dsn",
            f"postgresql://{user}:{secret}@127.0.0.1:{port}/mp_media?{query}",
        )
    for kind, user, secret in (
        ("admin", "fixture_operator", password),
        ("migration", "mp_archives_migration", archives_migration),
        ("runtime", "mp_archives_runtime", archives_runtime),
    ):
        private_write(
            state / f"node-{index}.archives.{kind}.dsn",
            f"postgresql://{user}:{secret}@127.0.0.1:{port}/mp_archives?{query}",
        )
    return {"id": f"shard-{'a' if index == 0 else 'b'}", "container": name}



def verify_media_control_cli(state: Path, application: Path, epoch: str, nodes: list[dict], token: str) -> None:
    """Run the actual migration CLI without HTTP/S3/application credentials."""
    endpoints = []
    dsns = []
    for index, node in enumerate(nodes):
        source = urlsplit((state / f"node-{index}.media.migration.dsn").read_text())
        dsn = urlunsplit(source._replace(path="/mp_media_capacity"))
        name = f"archive-control-{index}.dsn"
        private_write(state / name, dsn)
        endpoints.append({"id": node["id"], "dsn_file": name})
        dsns.append(dsn)
    catalogue = state / "media-control.json"
    private_write(catalogue, json.dumps({
        "format": 1, "map_version": 1, "service": "media", "recovery_epoch": epoch,
        "control_shard": "shard-a", "shards": endpoints,
        "placements": [
            {"first": 0, "last": 2047, "shard_id": "shard-a", "generation": 1},
            {"first": 2048, "last": 4095, "shard_id": "shard-b", "generation": 1},
        ],
    }))
    env = os.environ | {
        "MP_RECOVERY_EPOCH": epoch, "MP_SHARD_CATALOG_FILE": str(catalogue),
        "MP_MIGRATION_SHARD_CATALOG_FILE": str(catalogue),
    }
    for node, dsn in zip(nodes, dsns, strict=True):
        command(str(application), "migrate", env=env | {"MP_DATABASE_URL": dsn}, timeout=70)
        command(str(application), "initialize-shard", node["id"], env=env | {"MP_DATABASE_URL": dsn}, timeout=70)
    for _ in range(2):
        command(str(application), "initialize-archive-capacity", str(256 << 30), env=env, timeout=70)
    for _ in range(2):
        command(str(application), "initialize-quota-policy", env=env, timeout=70)
    for _ in range(2):
        command(str(application), "initialize-quota-coordinator", env=env, timeout=70)
    for node in nodes:
        owned(node["container"], token)
        sql(node["container"], r"""
\connect mp_media_capacity
DO $$BEGIN
    IF NOT EXISTS(SELECT FROM app.quota_policy_genesis AS seed
        JOIN runtime.shard_identity AS identity ON identity.singleton AND identity.shard_id=seed.shard_id
        WHERE seed.singleton AND seed.control_shard='shard-a'
          AND seed.recovery_epoch=identity.recovery_epoch
          AND seed.ready=(identity.shard_id='shard-a'))
       OR EXISTS(SELECT FROM app.storage_accounts WHERE policy_applied_version IS NOT NULL)
       OR EXISTS(SELECT FROM app.quota_policy_revisions)
       OR ((SELECT shard_id='shard-a' FROM runtime.shard_identity WHERE singleton)
           IS DISTINCT FROM EXISTS(SELECT FROM app.quota_coordinator_genesis WHERE singleton))
       OR EXISTS(SELECT FROM app.quota_workflows) THEN
        RAISE EXCEPTION 'quota CLI reset data or skipped feature genesis';
    END IF;
END;$$;
""")
    owned(nodes[0]["container"], token)
    sql(nodes[0]["container"], r"""
\connect mp_media_capacity
DO $$BEGIN
    IF NOT EXISTS(SELECT FROM app.archive_global_capacity
        WHERE singleton AND limit_bytes=274877906944 AND reserved_bytes=128)
       OR (SELECT sum(charged_bytes) FROM app.archive_global_reservations)<>128
       OR (SELECT count(*) FROM app.archive_global_reservations WHERE state<>'RELEASED')<>1 THEN
        RAISE EXCEPTION 'archive CLI reset durable capacity';
    END IF;
END;$$;
""")
    print("Actual Media migration/archive/quota CLI repeated without resetting retained data.", flush=True)


def release_completed_discovery(nodes: list[dict], token: str) -> None:
    """Release Discovery cohorts only after both normal and paused assertions."""
    # Later SDK, Identity, Media and Memories cases have their own databases.
    # Their controlled peer fixtures do not use these completed projections.
    for node in nodes:
        name = node["container"]
        owned(name, token)
        sql(name, "DROP DATABASE mp_discovery;\nDROP DATABASE mp_discovery_events;\nDROP DATABASE mp_discovery_api;\nDROP DATABASE mp_discovery_jobs;")
    print("Released completed Discovery databases; later service cohorts retained.", flush=True)


def release_completed_genesis(nodes: list[dict], token: str) -> None:
    """Release verified genesis-only cohorts before the runtime process phase."""
    # These three databases are used only by the preceding normal genesis
    # tests. Paused-primary and real API/worker cases have separate databases.
    for node in nodes:
        name = node["container"]
        owned(name, token)
        sql(name, "DROP DATABASE mp_identity_genesis;\nDROP DATABASE mp_identity_genesis_reject;\nDROP DATABASE mp_identity_genesis_resume;")
    print("Released completed genesis-only fixture databases; runtime and paused-primary cohorts retained.", flush=True)


def release_completed_runtime_cohorts(nodes: list[dict], token: str) -> None:
    """Keep the next process rehearsal isolated from completed data cohorts."""
    # All normal and paused-primary assertions for these databases have already
    # finished. Memories process tests use only mp_memories_process and controlled
    # HTTP peers; no state from these completed cohorts is an input to that rehearsal.
    for node in nodes:
        name = node["container"]
        owned(name, token)
        sql(name, "DROP DATABASE mp_media_capacity;\nDROP DATABASE mp_media;\nDROP DATABASE mp_media_jobs;\nDROP DATABASE mp_media_quotas;\nDROP DATABASE mp_identity_worker;\nDROP DATABASE mp_identity_api;")
    print("Released completed Media/Identity runtime cohorts; Memories process data retained.", flush=True)


def checkpoint_fixture(nodes: list[dict], token: str) -> None:
    """Recycle fixture WAL between schema-heavy phases within the fixed tmpfs."""
    for node in nodes:
        name = node["container"]
        owned(name, token)
        before = command("docker", "exec", "--user", "26:26", name, "du", "-sk", "/var/lib/postgresql/data/base", "/var/lib/postgresql/data/pg_wal")
        sql(name, "CHECKPOINT;")
        after = command("docker", "exec", "--user", "26:26", name, "du", "-sk", "/var/lib/postgresql/data/base", "/var/lib/postgresql/data/pg_wal")
        print(f"Fixture checkpoint {node['id']} (KiB base/WAL): before={before.splitlines()} after={after.splitlines()}", flush=True)


def run(image: str) -> None:
    local_docker_only()
    command("docker", "image", "inspect", image)
    with tempfile.TemporaryDirectory(
        prefix="mp-sql-shards-"
    ) as temporary, ExitStack() as stack:
        state = Path(temporary)
        state.chmod(0o700)
        binaries = []
        for package, filename in (
            ("./pkg/platform/shards", "routing.test"),
            ("./services/discovery/internal/postgres", "discovery.test"),
            ("./services/identity/internal/postgres", "identity.test"),
            ("./services/memories/internal/postgres", "memories.test"),
            ("./services/media/internal/postgres", "media.test"),
            ("./services/archives/internal/postgres", "archives.test"),
        ):
            output = state / filename
            command(
                "go",
                "test",
                "-c",
                "-race",
                "-tags=integration",
                "-o",
                str(output),
                package,
                env=os.environ | {"GOMAXPROCS": "2"},
                timeout=180,
            )
            binaries.append(output)
        application = state / "discovery"
        command(
            "go",
            "build",
            "-race",
            "-o",
            str(application),
            "./services/discovery/cmd/discovery",
            env=os.environ | {"GOMAXPROCS": "2"},
            timeout=180,
        )
        archives_application = state / "archives"
        command("go", "build", "-race", "-o", str(archives_application), "./services/archives/cmd/archives", env=os.environ | {"GOMAXPROCS": "2"}, timeout=180)
        archive_parser = state / "archive-inspect"
        command("go", "build", "-o", str(archive_parser), "./services/archives/cmd/archive-inspect", env=os.environ | {"GOMAXPROCS": "2", "CGO_ENABLED": "0"}, timeout=180)
        certificates(state, key_algorithm="ec-p256")
        token = secrets.token_hex(8)
        nodes = [start(stack, state, image, token, index) for index in range(2)]
        epoch = str(uuid.uuid4())
        broker = f"mp-sql-shards-{token}-nats"
        private_write(
            state / "nats.conf",
            json.dumps(broker_configuration({"recovery_epoch": epoch})),
        )
        command(
            "docker",
            "run",
            "-d",
            "--name",
            broker,
            "--label",
            f"{LABEL}={token}",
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
        stack.callback(cleanup, broker, token)
        private_write(
            state / "shards.json",
            json.dumps(
                {
                    "format": 1,
                    "epoch": epoch,
                    "nodes": nodes,
                }
            ),
        )
        env = os.environ | {
            "MP_TEST_SQL_SHARDS": str(state / "shards.json"),
            "MP_TEST_ARCHIVES_BINARY": str(archives_application),
            "MP_TEST_ARCHIVE_INSPECTOR": str(archive_parser),
            "GOMAXPROCS": "2",
            "MP_TEST_NATS_URL": f"tls://127.0.0.1:{published_port(broker,4222)}",
            "MP_FIXTURE_DIR": str(state),
        }

        start_redis(stack, state, env, token)
        env["MP_TEST_DISCOVERY_BINARY"] = str(application)
        identity_application = state / "identity"
        command("go", "build", "-race", "-o", str(identity_application), "./services/identity/cmd/identity", env=os.environ | {"GOMAXPROCS": "2"}, timeout=180)
        env["MP_TEST_IDENTITY_BINARY"] = str(identity_application)
        memories_application = state / "memories"
        command("go", "build", "-race", "-o", str(memories_application), "./services/memories/cmd/memories", env=os.environ | {"GOMAXPROCS": "2"}, timeout=180)
        env["MP_TEST_MEMORIES_BINARY"] = str(memories_application)
        media_application = state / "media"
        command("go", "build", "-race", "-o", str(media_application), "./services/media/cmd/media", env=os.environ | {"GOMAXPROCS": "2"}, timeout=180)
        env["MP_TEST_MEDIA_BINARY"] = str(media_application)

        def verify(binary: Path, test: str) -> None:
            listed = command(str(binary), f"-test.list=^({test})$", env=env)
            selected = {name for name in listed.splitlines() if name.startswith("Test")}
            if selected != set(test.split("|")):
                raise RuntimeError("Required native test selection is incomplete")
            result = subprocess.run(
                [str(binary), "-test.v", f"-test.run=^({test})$", "-test.timeout=90s"],
                env=env,
                cwd=ROOT,
                timeout=100,
            )
            if result.returncode:
                raise RuntimeError("SQL shard routing verification failed")

        print(
            "Two fresh TLS 1.3 PostgreSQL primaries ready; checking routing and fences.",
            flush=True,
        )
        verify(
            binaries[1],
            "TestRoutedCandidateProjection|TestRoutedProjectionConsumer|TestRoutedDiscoveryAPI|TestRoutedProjectionJobs",
        )
        name = nodes[0]["container"]
        owned(name, token)
        command("docker", "pause", name)
        try:
            verify(binaries[1], "TestRoutedConsumerWithUnrelatedPausedPrimary")
        finally:
            owned(name, token)
            command("docker", "unpause", name)
        release_completed_discovery(nodes, token)
        checkpoint_fixture(nodes, token)
        verify(binaries[0], "TestSQLShardRouting|TestSQLPreparedParticipants|TestSQLControlPlacement")
        verify(binaries[5], "TestRoutedArchiveRepository|TestArchivesRuntimeActivation|TestArchivesRuntimeProcesses")
        owned(nodes[0]["container"], token)
        command("docker", "pause", nodes[0]["container"])
        try:
            verify(binaries[5], "TestArchivesWithUnavailablePrimary|TestArchivesRuntimeWithUnavailablePrimary|TestArchivesProcessesWithUnavailablePrimary")
        finally:
            command("docker", "unpause", nodes[0]["container"])
        for node in nodes:
            owned(node["container"], token)
            sql(node["container"], "DROP DATABASE mp_archives;\nDROP DATABASE mp_archives_runtime;\nDROP DATABASE mp_archives_process;")
        verify(binaries[4], "TestMediaRuntimeActivation")
        owned(name, token)
        command("docker", "pause", name)
        try:
            verify(binaries[4], "TestMediaRuntimeWithUnavailableControl")
        finally:
            owned(name, token)
            command("docker", "unpause", name)
        for node in nodes:
            owned(node["container"], token)
            sql(node["container"], "DROP DATABASE mp_media_runtime;")
        verify(binaries[4], "TestRoutedMediaObjectInventory")
        owned(name, token)
        command("docker", "pause", name)
        try:
            verify(binaries[4], "TestMediaObjectInventoryWithUnavailablePrimary")
        finally:
            owned(name, token)
            command("docker", "unpause", name)
        with ExitStack() as object_stack:
            env["MP_TEST_OBJECT_STORE"] = str(start_object_store(object_stack, state / "objects"))
            try:
                verify(binaries[4], "TestRoutedMediaInventoryWithObjectStore")
                verify(binaries[4], "TestPartURLDeadlineAppliedByObjectStore")
                verify(binaries[4], "TestMediaRuntimeProcesses")
                owned(name, token)
                command("docker", "pause", name)
                try:
                    verify(binaries[4], "TestMediaAPIWithUnavailableControl")
                finally:
                    owned(name, token)
                    command("docker", "unpause", name)
            finally:
                env.pop("MP_TEST_OBJECT_STORE", None)
        for node in nodes:
            owned(node["container"], token)
            sql(node["container"], "DROP DATABASE mp_media_inventory;\nDROP DATABASE mp_media_process;")
        # Policy genesis/projection has its own nonempty cohort. Finish its
        # physical-failure phase before releasing this database: retaining all
        # completed schemas would exceed the fixed PostgreSQL tmpfs budget.
        verify(
            binaries[4], "TestRoutedMediaRepairs|TestMediaInventoryCommitResponseLoss"
        )
        owned(name, token)
        command("docker", "pause", name)
        try:
            verify(
                binaries[4],
                "TestMediaRepairsWithUnavailablePrimary|TestMediaInventoryControlWithUnavailablePrimary",
            )
        finally:
            owned(name, token)
            command("docker", "unpause", name)
        for node in nodes:
            owned(node["container"], token)
            sql(node["container"], "DROP DATABASE mp_media_repairs;")
        verify(binaries[4], "TestRoutedQuotaWorkflows|TestQuotaBackgroundAdmission")
        for node in nodes:
            sql(node["container"], "DROP DATABASE mp_media_quota_pressure;")
        owned(name, token)
        command("docker", "pause", name)
        try:
            verify(binaries[4], "TestQuotaWorkflowWithUnavailableControl")
        finally:
            owned(name, token)
            command("docker", "unpause", name)
        for node in nodes:
            owned(node["container"], token)
            sql(node["container"], "DROP DATABASE mp_media_workflows;")
        verify(binaries[4], "TestRoutedMediaPolicy")
        owned(name, token)
        command("docker", "pause", name)
        try:
            verify(binaries[4], "TestMediaPolicyWithUnavailableControl")
        finally:
            owned(name, token)
            command("docker", "unpause", name)
        for node in nodes:
            owned(node["container"], token)
            sql(node["container"], "DROP DATABASE mp_media_policy;")
        print("Released completed quota-policy cohort after its physical-failure checks.", flush=True)
        checkpoint_fixture(nodes, token)
        for group, cases in MEMORIES_CASE_GROUPS.items():
            print(f"Checking Memories {group} cases.", flush=True)
            verify(binaries[3], "|".join(cases))
        checkpoint_fixture(nodes, token)
        verify(binaries[4], "TestRoutedMediaArchiveCapacity|TestRoutedMediaArchives|TestRoutedMediaErasure|TestRoutedMediaUploads|TestRoutedMediaJobs|TestRoutedMediaLifecycle|TestRoutedMediaQuotas|TestStageLegacyMediaPreservesPhysicalAndQuotaLedgers|TestStageLegacyMediaPreservesOnlySettledOriginalRemoval")
        verify_media_control_cli(state, media_application, epoch, nodes, token)
        verify(binaries[2], "TestIdentityRoutedLookup|TestVerifyLegacyIdentityPlacement|TestStageLegacyIdentityBeforeReadiness|TestRoutedRegistration|TestRoutedRegistrationMailVisibility|TestRoutedAccountDeletion|TestIdentityOwnedBackground|TestIdentityOwnedOutbox|TestRoutedAccountAdministration|TestRoutedAdminDirectory|TestRoutedOperatorRoles|TestIdentityGenesis|TestIdentityGenesisRejectsExistingData|TestIdentityGenesisResumesPartialReadiness")
        release_completed_genesis(nodes, token)
        checkpoint_fixture(nodes, token)
        verify(binaries[2], "TestIdentityRoutedWorkerRuntime|TestIdentityRoutedAPIProcess")
        name = nodes[0]["container"]
        owned(name, token)
        command("docker", "pause", name)
        try:
            print(
                "One fixture primary paused; checking the independent healthy shard.",
                flush=True,
            )
            verify(binaries[0], "TestRouterIsolatesPausedPrimary|TestPreparedWithUnrelatedPausedPrimary|TestControlWithUnavailablePrimary")
            verify(binaries[3], "|".join(MEMORIES_PAUSED_CASES))
            verify(binaries[4], "TestArchiveCapacityWithUnavailableControl|TestMediaArchivesWithUnrelatedPausedPrimary|TestMediaErasureWithUnrelatedPausedPrimary|TestMediaUploadsWithUnrelatedPausedPrimary|TestMediaJobsWithUnrelatedPausedPrimary|TestMediaLifecycleWithUnrelatedPausedPrimary|TestMediaQuotasWithUnavailablePrimary")
            verify(
                binaries[2],
                "TestIdentityLookupWithUnrelatedPausedPrimary|TestRoutedRegistrationWithUnrelatedPausedPrimary|TestRoutedAccountDeletionWithUnrelatedPausedPrimary|TestIdentityBackgroundWithUnrelatedPausedPrimary|TestIdentityOutboxWithUnrelatedPausedPrimary|TestAccountAdministrationWithUnrelatedPausedPrimary|TestAdminDirectoryRejectsIncompletePageWithPausedPrimary|TestOperatorRoleWithUnrelatedPausedPrimary|TestIdentityAPIProcessWithUnrelatedPausedPrimary",
            )
        finally:
            owned(name, token)
            command("docker", "unpause", name)
        release_completed_runtime_cohorts(nodes, token)
        checkpoint_fixture(nodes, token)
        # These processes publish genuine Memories events. Run them after the
        # projection consumer's isolated message cohort so events from distinct
        # test databases cannot be mistaken for that cohort's single delivery.
        verify(binaries[3], "TestMemoriesShardBootstrapProcess")
        verify(binaries[3], "TestMemoriesRoutedAPIWorkerProcess")
        owned(name, token)
        command("docker", "pause", name)
        try:
            verify(binaries[3], "TestMemoriesProcessWithUnrelatedPausedPrimary")
        finally:
            owned(name, token)
            command("docker", "unpause", name)
        print(
            "SQL routing, bucket fencing, role isolation and primary failure checks passed.",
            flush=True,
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--postgres-image",
        required=True,
        help="Locally built deploy/images/postgresql.Dockerfile image",
    )
    args = parser.parse_args()
    try:
        run(args.postgres_image)
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(str(error), flush=True)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
