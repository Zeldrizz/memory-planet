"""Exercise the closed export with real age/Ed25519 and a fresh authority."""

import json
import os
import base64
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from files import write
from material import generate

HERE = Path(__file__).resolve().parent


@unittest.skipUnless(
    shutil.which("age") and shutil.which("age-keygen"), "age 1.4 tools required"
)
class EscrowTest(unittest.TestCase):
    def test_actual_key_archive_roundtrip_and_refusals(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary)
            authority = path / "authority"
            authority.mkdir(mode=0o700)
            mode = os.umask(0o077)
            try:
                state = generate(authority, "dev", "openssl")
            finally:
                os.umask(mode)

            def tool(*args):
                return subprocess.run(
                    args, check=True, capture_output=True, timeout=30
                ).stdout

            def invocation(*args):
                return subprocess.run(
                    [sys.executable, str(HERE / "key_escrow.py"), *args],
                    capture_output=True,
                    timeout=45,
                )

            secret = path / "operator.agekey"
            tool("age-keygen", "-o", str(secret))
            recipient = tool("age-keygen", "-y", str(secret)).decode().strip()
            self.assertTrue(recipient.startswith("age1pq1"))
            archive = path / "keys.age"
            seal = (
                "seal",
                "--authority",
                str(authority),
                "--environment",
                "dev",
                "--recipient",
                recipient,
                "--output",
                str(archive),
            )
            first = invocation(*seal)
            self.assertEqual(first.returncode, 0, first.stderr)
            evidence = json.loads(first.stdout)
            self.assertEqual(evidence["source_epoch"], state["recovery_epoch"])
            original = archive.read_bytes()
            self.assertTrue(original.startswith(b"age-encryption.org/v1\n"))
            self.assertEqual(archive.stat().st_mode & 0o777, 0o600)
            self.assertNotEqual(invocation(*seal).returncode, 0)
            self.assertEqual(archive.read_bytes(), original)
            topology = path / "topology.json"
            independent = {
                "source_epoch": state["recovery_epoch"],
                "key_ids": sorted(
                    [
                        "identity/csrf/initial",
                        "identity/journal/initial",
                        "identity/mail/initial",
                        "identity/signing/identity-initial",
                        "media/journal/initial",
                        "memories/cursor/initial",
                        "memories/journal/initial",
                        "web-bff/cursor/initial",
                    ]
                ),
            }
            write(topology, json.dumps(independent))
            output = path / "recovered.json"
            recover = (
                "open",
                "--identity",
                str(secret),
                "--input",
                str(archive),
                "--topology",
                str(topology),
                "--output",
                str(output),
            )
            result = invocation(*recover)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout), evidence)
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            bundle = json.loads(output.read_text())
            key = base64.b64decode(bundle["signing"]["pem"])
            self.assertEqual(key, (authority / "identity-signing.pem").read_bytes())
            source = json.loads((authority / "secrets.json").read_text())
            for item in source["items"]:
                service = item["metadata"]["name"].removesuffix("-keys")
                if (
                    service in ("identity", "media", "memories")
                    and "keys.json" in item["data"]
                ):
                    self.assertEqual(
                        bundle["rings"][service],
                        json.loads(base64.b64decode(item["data"]["keys.json"])),
                    )
            self.assertNotIn(key, original)
            self.assertNotIn(bundle["signing"]["pem"].encode(), result.stdout)
            output.unlink()
            missing = path / "wrong-inventory.json"
            write(
                missing,
                json.dumps(independent | {"key_ids": independent["key_ids"][:-1]}),
            )
            self.assertNotEqual(
                invocation(*recover[:6], str(missing), *recover[7:]).returncode, 0
            )
            self.assertFalse(output.exists())
            other = path / "other.agekey"
            tool("age-keygen", "-o", str(other))
            self.assertNotEqual(
                invocation(*recover[:2], str(other), *recover[3:]).returncode, 0
            )
            corrupt = path / "changed.age"
            write(corrupt, original[:-1] + bytes([original[-1] ^ 1]))
            self.assertNotEqual(
                invocation(*recover[:4], str(corrupt), *recover[5:]).returncode, 0
            )
            self.assertFalse(output.exists())
