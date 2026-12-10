"""Check real journey code with ordinary accounts and actual saved records."""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

from pki import private_write
from system_scenarios import emit, register_account


def run_check(
    binary, config, environment, test, *, variable="MP_JOURNEY_HTTP_INTEGRATION"
):
    checked = subprocess.run(
        [str(binary), f"-test.run=^{test}$"],
        env=environment | {variable: str(config)},
        timeout=180,
        capture_output=True,
        text=True,
        check=False,
    )
    if checked.returncode:
        emit(
            "journey_check_exit",
            test=test,
            code=checked.returncode,
            panic="panic:" in checked.stderr or "panic:" in checked.stdout,
            race="WARNING: DATA RACE" in checked.stderr,
        )
        # Only bounded static test diagnostics are printable. The actual HTTP
        # client error type never includes cookies, credentials or signed URLs.
        for line in (checked.stdout + checked.stderr).splitlines():
            match = re.search(
                r"native_(?:mutations_integration|integration|runtime)_test\.go:(\d+): (.{1,512})$",
                line,
            )
            if match:
                emit(
                    "journey_check_diagnostic",
                    test=test,
                    line=int(match[1]),
                    reason=match[2],
                )
        raise RuntimeError("actual public journey integration failed")
    proofs = []
    for line in checked.stdout.splitlines():
        if line.startswith("{"):
            try:
                proofs.append(json.loads(line))
            except ValueError:
                pass
    if len(proofs) != 1 or not isinstance(proofs[0], dict):
        raise RuntimeError("actual journey did not produce its runtime proof")
    return proofs[0]


def verify_http_client(
    binary: Path,
    read_binary: Path,
    state: Path,
    environment,
    origin,
    smtp,
    object_origin,
):
    _, credentials = register_account(origin, smtp)
    config = state / "journey-http.json"
    private_write(
        config,
        json.dumps(
            {
                "origin": origin,
                "object_origins": [object_origin],
                "credentials": credentials,
            }
        ),
    )
    expected = {
        "native_upload_bytes": 5 << 20,
        "private_read": True,
        "upload_stored": True,
        "cleanup_complete": True,
    }
    result = run_check(binary, config, environment, "TestNativePublicHTTPClient")
    unavailable = result.pop("cleanup_unavailable_reads", None)
    if result != expected or type(unavailable) is not int or unavailable < 0:
        raise RuntimeError(
            "actual public HTTP client returned an invalid runtime proof"
        )
    emit(
        "actual_prober_public_client", **expected, cleanup_unavailable_reads=unavailable
    )
    result = run_check(read_binary, config, environment, "TestNativeReadJourneys")
    expected_reads = {
        "baseline_records": 50,
        "read_journeys": 3,
        "baseline_loss_detected": 3,
    }
    if result != expected_reads or any(
        type(value) is not int for value in result.values()
    ):
        raise RuntimeError("actual read journeys returned an invalid runtime proof")
    emit("actual_read_journeys", **expected_reads)


def verify_mutations(binary, state, environment, origin, smtp, object_origin):
    from system_sharing import primary

    owner, credentials = register_account(origin, smtp)
    for _ in range(32):
        reader, reader_credentials = register_account(origin, smtp)
        if primary(owner) != primary(reader):
            break
    else:
        raise RuntimeError("cannot prepare ordinary accounts on both fixture primaries")
    config = state / "journey-mutations.json"
    private_write(
        config,
        json.dumps(
            {
                "origin": origin,
                "object_origins": [object_origin],
                "credentials": credentials,
                "reader_credentials": reader_credentials,
            }
        ),
    )
    result = run_check(
        binary,
        config,
        environment,
        "TestNativeMutationJourneys",
        variable="MP_JOURNEY_MUTATION_INTEGRATION",
    )
    expected = {
        "read_journeys": 3,
        "mutation_journeys": 3,
        "reopened_cycles": 3,
        "file_bytes": 5 << 20,
        "quota_restored": True,
        "access_revoked": True,
        "daemon_slots_observed": 2,
        "annual_history_reopened": True,
        "daemon_restarted": True,
        "preparation_resumed": True,
        "existing_fixture_unchanged": True,
    }
    polls = result.pop("status_polls", None)
    unavailable = result.pop("cleanup_unavailable_reads", None)
    if (
        result != expected
        or any(
            type(result.get(key)) is not type(value) for key, value in expected.items()
        )
        or type(polls) is not int
        or polls < 0
        or type(unavailable) is not int
        or unavailable < 0
    ):
        raise RuntimeError("actual mutation journeys returned invalid runtime evidence")
    emit(
        "actual_mutation_journeys",
        **expected,
        status_polls=polls,
        cleanup_unavailable_reads=unavailable,
        distinct_account_primaries=True,
    )
