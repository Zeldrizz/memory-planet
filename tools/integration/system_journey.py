"""Check the real prober HTTP client without injecting a session or owner data."""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

from pki import private_write
from system_scenarios import emit, register_account


def verify_http_client(
    binary: Path, state: Path, environment, origin, smtp, object_origin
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
    checked = subprocess.run(
        [str(binary), "-test.run=^TestNativePublicHTTPClient$"],
        env=environment | {"MP_JOURNEY_HTTP_INTEGRATION": str(config)},
        timeout=120,
        capture_output=True,
        text=True,
        check=False,
    )
    if checked.returncode:
        emit(
            "prober_client_exit",
            code=checked.returncode,
            panic="panic:" in checked.stderr or "panic:" in checked.stdout,
            race="WARNING: DATA RACE" in checked.stderr,
        )
        # Only this owned test's bounded static diagnostics are printable. The
        # client error type never includes cookies, credentials or signed URLs.
        for line in (checked.stdout + checked.stderr).splitlines():
            match = re.search(r"native_integration_test\.go:(\d+): (.{1,512})$", line)
            if match:
                emit("prober_client_diagnostic", line=int(match[1]), reason=match[2])
        raise RuntimeError("actual prober HTTP client integration failed")
    output = checked.stdout
    expected = {
        "native_upload_bytes": 5 << 20,
        "private_read": True,
        "upload_stored": True,
        "cleanup_complete": True,
    }
    proofs = []
    for line in output.splitlines():
        if line.startswith("{"):
            try:
                proofs.append(json.loads(line))
            except ValueError:
                pass
    if len(proofs) != 1 or not isinstance(proofs[0], dict):
        raise RuntimeError(
            "actual prober HTTP client did not produce its runtime proof"
        )
    result = proofs[0]
    unavailable = result.pop("cleanup_unavailable_reads", None)
    if result != expected or type(unavailable) is not int or unavailable < 0:
        raise RuntimeError(
            "actual prober HTTP client returned an invalid runtime proof"
        )
    emit(
        "actual_prober_public_client", **expected, cleanup_unavailable_reads=unavailable
    )
