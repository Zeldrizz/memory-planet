"""Container-side case for postgres_backup.py; stdin carries disposable S3 keys."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path

WORK = Path("/work")
SOURCE = WORK / "source"
RESTORED = WORK / "restored"
SOCKET = WORK / "socket"
SERVER = "pg-fixture"


def command(*args: str, timeout: int = 60, expected: int = 0, env=None) -> str:
    result = subprocess.run(
        args, check=False, capture_output=True, text=True, timeout=timeout, env=env
    )
    if result.returncode != expected:
        # All data is generated in this fixture; never include stdin/env keys.
        detail = result.stderr[-2500:]
        if args[0] == "/database-cut.test":
            detail = (result.stdout + result.stderr)[-2500:]
        raise RuntimeError(f"{args[0]} returned {result.returncode}: {detail}")
    return result.stdout.strip()


def sql(statement: str, *, database: str = "postgres") -> str:
    return command(
        "psql",
        "-X",
        "-A",
        "-t",
        "-h",
        str(SOCKET),
        "-U",
        "postgres",
        "-d",
        database,
        "-v",
        "ON_ERROR_STOP=1",
        "-c",
        statement,
    )


def start(directory: Path, *, recovery: bool = False) -> None:
    options = (
        f"-c listen_addresses='' -c unix_socket_directories={SOCKET} "
        "-c shared_buffers=32MB -c max_connections=12 "
        "-c min_wal_size=32MB -c max_wal_size=64MB "
        "-c log_min_messages=warning -c archive_timeout=60s "
    )
    if recovery:
        options += "-c archive_mode=off "
    else:
        options += "-c archive_mode=on "
    command(
        "pg_ctl",
        "-D",
        str(directory),
        "-l",
        str(WORK / "postgres.log"),
        "-w",
        "-t",
        "30",
        "-o",
        options,
        "start",
    )


def stop(directory: Path) -> None:
    command("pg_ctl", "-D", str(directory), "-w", "-t", "30", "-m", "fast", "stop")


def main() -> None:
    config = json.load(sys.stdin)
    os.umask(0o077)
    ca = WORK / "s3-ca.pem"
    ca.write_text(config["ca_pem"])
    os.environ.update(
        AWS_ACCESS_KEY_ID=config["access_key"],
        AWS_SECRET_ACCESS_KEY=config["secret_key"],
        AWS_DEFAULT_REGION=config["region"],
        AWS_REGION=config["region"],
        AWS_CA_BUNDLE=str(ca),
        AWS_EC2_METADATA_DISABLED="true",
    )
    destination = f"s3://{config['bucket']}/postgres/{SERVER}"
    common = [
        "--cloud-provider",
        "aws-s3",
        "--endpoint-url",
        config["endpoint"],
        "--read-timeout",
        "5",
        "--addressing-style",
        "path",
    ]
    archive = shlex.join(
        ["barman-cloud-wal-archive", *common, "--gzip", destination, SERVER]
    )
    restore = shlex.join(["barman-cloud-wal-restore", *common, destination, SERVER])
    SOCKET.mkdir(mode=0o700)
    command(
        "initdb",
        "-D",
        str(SOURCE),
        "--no-locale",
        "--encoding=UTF8",
        "--data-checksums",
        "--auth-local=trust",
        "--auth-host=reject",
        "-U",
        "postgres",
    )
    with (SOURCE / "postgresql.conf").open("a") as output:
        value = (archive + " %p").replace("'", "''")
        output.write(f"\narchive_command = '{value}'\n")
    active = SOURCE
    try:
        start(SOURCE)
        sql(
            "CREATE TABLE durable_marker(id integer PRIMARY KEY, label text NOT NULL); "
            "INSERT INTO durable_marker VALUES (1, 'before-base');"
        )
        command(
            "barman-cloud-backup",
            *common,
            "--gzip",
            "--jobs",
            "1",
            "--immediate-checkpoint",
            "-h",
            str(SOCKET),
            "-U",
            "postgres",
            destination,
            SERVER,
            timeout=120,
        )
        backups = json.loads(
            command(
                "barman-cloud-backup-list",
                *common,
                "--format",
                "json",
                destination,
                SERVER,
            )
        )["backups_list"]
        if len(backups) != 1 or backups[0]["status"] != "DONE":
            raise RuntimeError("one completed base backup was not found")
        backup_id = backups[0]["backup_id"]
        sql("INSERT INTO durable_marker VALUES (2, 'after-base-from-wal');")
        (WORK / "evidence").mkdir(mode=0o700)
        command(
            "/database-cut.test",
            "-test.run=^TestDatabaseCutForPITR$",
            "-test.timeout=45s",
            timeout=50,
            env=os.environ | {"MP_TEST_POSTGRES_BACKUP": "1"},
        )
        cut = json.loads((WORK / "evidence" / "cut-point.json").read_text())
        sql("INSERT INTO durable_marker VALUES (3, 'after-consistent-cut');")
        # Also archive the later write. Recovery still stops before it.
        switched_lsn = sql("SELECT pg_switch_wal();")
        last_wal = sql(f"SELECT pg_walfile_name('{switched_lsn}'::pg_lsn);")
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            archived = sql(
                "SELECT COALESCE(last_archived_wal, '') FROM pg_stat_archiver;"
            )
            if archived >= last_wal:
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("WAL did not reach independent S3")
        failed_archives = sql("SELECT failed_count FROM pg_stat_archiver;")
        if failed_archives != "0":
            raise RuntimeError("archiver reported a failed WAL upload")
        stop(SOURCE)
        active = None
        shutil.rmtree(SOURCE)
        if SOURCE.exists():
            raise RuntimeError("original data directory still exists")
        wal_file = WORK / "cut-wal"
        command(
            "barman-cloud-wal-restore",
            *common,
            destination,
            SERVER,
            cut["segment"],
            str(wal_file),
            timeout=30,
        )
        if wal_file.stat().st_size != 16 << 20:
            raise RuntimeError(
                "archived cut WAL size differs from PostgreSQL segment size"
            )
        wal_file.unlink()
        command(
            "barman-cloud-restore",
            *common,
            destination,
            SERVER,
            backup_id,
            str(RESTORED),
            timeout=120,
        )
        missing = subprocess.run(
            [
                "barman-cloud-wal-restore",
                *common,
                destination,
                SERVER,
                "000000010000000000FFFFFF",
                str(WORK / "missing-wal"),
            ],
            capture_output=True,
            timeout=20,
        )
        if missing.returncode == 0:
            raise RuntimeError("missing WAL was incorrectly accepted")
        # A trust bundle that lacks the S3 issuer must fail, not disable TLS checks.
        bad_ca = WORK / "wrong-ca.pem"
        shutil.copyfile("/etc/ssl/certs/ca-certificates.crt", bad_ca)
        bad_env = os.environ | {"AWS_CA_BUNDLE": str(bad_ca)}
        untrusted = subprocess.run(
            ["barman-cloud-backup-list", *common, "--test", destination, SERVER],
            env=bad_env,
            capture_output=True,
            timeout=30,
        )
        if untrusted.returncode == 0:
            raise RuntimeError("untrusted S3 certificate was accepted")
        auto = RESTORED / "postgresql.auto.conf"
        with auto.open("a") as output:
            restore_value = (restore + " %f %p").replace("'", "''")
            output.write(f"\nrestore_command = '{restore_value}'\n")
            output.write(f"recovery_target_name = '{cut['name']}'\n")
            output.write("recovery_target_action = 'promote'\n")
        (RESTORED / "recovery.signal").touch(mode=0o600)
        active = RESTORED
        start(RESTORED, recovery=True)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if sql("SELECT pg_is_in_recovery();") == "f":
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("restored PostgreSQL did not reach the named cut")
        rows = sql("SELECT id::text || ':' || label FROM durable_marker ORDER BY id;")
        if rows != "1:before-base\n2:after-base-from-wal":
            raise RuntimeError(
                "PITR did not retain precisely the agreed consistency cut"
            )
        barrier = sql(
            "SELECT phase || ':' || epoch || ':' || recovery_set_id "
            "FROM runtime.recovery_barrier WHERE singleton;",
            database="mp_media",
        )
        if barrier != f"FROZEN:2:{cut['scope']['set_id']}":
            raise RuntimeError(
                "restored database did not retain the selected SQL barrier"
            )
        if (
            sql("SELECT id FROM app.writer_probe ORDER BY id;", database="mp_media")
            != "2"
        ):
            raise RuntimeError(
                "restored application writes differ from the frozen source"
            )
        test_prepare = (
            "/database-cut.test",
            "-test.run=^TestPrepareRestoredPrimaryAfterPITR$",
            "-test.timeout=35s",
        )
        test_env = os.environ | {"MP_TEST_POSTGRES_BACKUP": "1"}
        command(*test_prepare, timeout=40, env=test_env)
        stop(RESTORED)
        start(RESTORED, recovery=True)
        command(
            *test_prepare,
            timeout=40,
            env=test_env | {"MP_TEST_RESTORE_RESTARTED": "1"},
        )
        stop(RESTORED)
        active = None
        command("pg_checksums", "--check", "-D", str(RESTORED))
        print(
            json.dumps(
                {
                    "result": "pass",
                    "postgres": command("postgres", "--version"),
                    "barman": command("barman-cloud-backup", "--version"),
                    "base_backups": 1,
                    "archiver_failures": int(failed_archives),
                    "source_directory_deleted_before_restore": True,
                    "restored_marker_ids": [1, 2],
                    "later_marker_excluded": 3,
                    "target_lsn": cut["lsn"],
                    "recorded_point": cut["name"],
                    "exact_wal_segment_read_back": cut["segment"],
                    "restored_barrier": barrier,
                    "different_primary_and_open_mark_rejected": True,
                    "uncertain_ack_name_not_reused": True,
                    "archived_through_lsn": switched_lsn,
                    "closed_primary_renamed": True,
                    "exact_point_and_primary_checked_before_rename": True,
                    "busy_rename_kept_original_grants": True,
                    "runtime_denied_after_rename": True,
                    "retry_after_restart_preserved_preparation": True,
                    "missing_wal_rejected": True,
                    "untrusted_s3_ca_rejected": True,
                    "data_checksums_valid": True,
                    "scope": "actual local base backup + archived WAL + named-point restore; not regional RTO or cloud IAM",
                }
            )
        )
    finally:
        if active is not None and (active / "postmaster.pid").exists():
            stop(active)


if __name__ == "__main__":
    main()
