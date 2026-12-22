"""Exercise real PKI generation and the guards against replacing live keys."""

import base64
import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from files import read
from material import ANNOTATION, inventory, openssl, validate
from prepare import apply, initialize
from rpc import certificates


class BootstrapTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory()
        cls.template = Path(cls.temporary.name) / "template"
        cls.old_mask = os.umask(0o077)
        cls.metadata, cls.resources = initialize(cls.template, "dev", "openssl")

    @classmethod
    def tearDownClass(cls):
        os.umask(cls.old_mask)
        cls.temporary.cleanup()

    def setUp(self):
        self.working = tempfile.TemporaryDirectory()
        self.addCleanup(self.working.cleanup)
        self.state = Path(self.working.name) / "state"
        shutil.copytree(self.template, self.state)

    def test_local_rpc_keys_are_server_only_and_repeatable(self):
        items = certificates(self.state, "openssl", self.metadata)
        self.assertEqual(len(items), 6)
        self.assertEqual(items, certificates(self.state, "openssl", self.metadata))
        validate(self.state, "dev", "openssl")
        for item in items:
            leaf = self.state / "rpc" / item["metadata"]["name"] / "tls.crt"
            with self.assertRaises(ValueError):
                openssl("openssl", "verify", "-CAfile", str(self.state / "authority/ca.crt"),
                        "-purpose", "sslclient", str(leaf))

    def test_repeated_initialization_preserves_every_key_and_identity(self):
        before = {
            p.relative_to(self.state): p.read_bytes()
            for p in self.state.rglob("*")
            if p.is_file()
        }
        metadata, resources = initialize(self.state, "dev", "openssl")
        after = {
            p.relative_to(self.state): p.read_bytes()
            for p in self.state.rglob("*")
            if p.is_file()
        }
        self.assertEqual(before, after)
        self.assertEqual(metadata["bootstrap_id"], self.metadata["bootstrap_id"])
        self.assertEqual(len(resources), len(inventory()))

    def test_ca_key_is_offline_and_jwt_signer_is_not_shared(self):
        root_key = read(self.state / "authority/ca.key")
        signer = read(self.state / "identity-signing.pem")
        found = []
        for item in self.resources:
            for value in item["data"].values():
                raw = base64.b64decode(value, validate=True)
                self.assertNotEqual(raw, root_key)
                if raw == signer:
                    found.append(
                        (item["metadata"]["namespace"], item["metadata"]["name"])
                    )
        self.assertEqual(found, [("memoryplanet-app", "identity-keys")])

    def test_shared_journal_keys_and_separate_purpose_keys(self):
        owners = {item["metadata"]["name"]: item for item in self.resources}

        def keys(owner):
            return json.loads(
                base64.b64decode(owners[owner + "-keys"]["data"]["keys.json"])
            )

        identity, memories, media = keys("identity"), keys("memories"), keys("media")
        self.assertEqual(identity["journal"], memories["journal"])
        self.assertEqual(identity["journal"], media["journal"])
        values = [
            identity["journal"],
            identity["csrf"],
            identity["mail"],
            memories["cursor"],
        ]
        decoded = [
            base64.b64decode(v["Keys"][v["Current"]], validate=True) for v in values
        ]
        self.assertTrue(all(len(v) == 32 for v in decoded))
        self.assertEqual(len(set(decoded)), len(decoded))
        redis = owners["redis-credentials"]["data"]
        discovery = owners["discovery-keys"]["data"]
        self.assertEqual(redis["discovery-password"], discovery["redis-password"])
        self.assertEqual(
            len(bytes.fromhex(base64.b64decode(discovery["redis-cache-key"]).decode())),
            32,
        )

    def test_missing_private_key_does_not_generate_a_new_authority(self):
        cert = read(self.state / "authority/ca.crt")
        (self.state / "authority/ca.key").unlink()
        with self.assertRaises((ValueError, OSError)):
            initialize(self.state, "dev", "openssl")
        self.assertEqual(read(self.state / "authority/ca.crt"), cert)
        self.assertFalse((self.state / "authority/ca.key").exists())

    def test_modified_or_readable_secret_file_is_rejected(self):
        file = self.state / "secrets.json"
        file.write_bytes(file.read_bytes() + b" ")
        with self.assertRaisesRegex(ValueError, "changed or are incomplete"):
            validate(self.state, "dev", "openssl")
        file.write_bytes(read(self.template / "secrets.json"))
        file.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "private regular file"):
            validate(self.state, "dev", "openssl")

    def test_other_environment_and_incomplete_inventory_are_rejected(self):
        with self.assertRaisesRegex(ValueError, "environment"):
            validate(self.state, "prod", "openssl")
        file = self.state / "state.json"
        data = json.loads(read(file))
        data["files"] = {}
        file.write_text(json.dumps(data))
        with self.assertRaisesRegex(ValueError, "inventory is incomplete"):
            validate(self.state, "dev", "openssl")

    def test_symbolic_link_is_not_followed(self):
        file = self.state / "secrets.json"
        file.unlink()
        file.symlink_to(self.template / "secrets.json")
        with self.assertRaises((ValueError, OSError)):
            validate(self.state, "dev", "openssl")

    def cluster(self, *, existing=None, wrong_environment=False):
        created = []
        existing = {} if existing is None else existing

        def invoke(context, *arguments, body=None):
            self.assertEqual(context, "memoryplanet-dev")
            if arguments[:2] == ("config", "view"):
                return {
                    "clusters": [
                        {"cluster": {"server": "https://api.example.test:6443"}}
                    ]
                }
            if arguments[:2] == ("get", "namespace"):
                return {
                    "metadata": {
                        "labels": {
                            "memoryplanet.io/environment": "prod"
                            if wrong_environment
                            else "dev",
                            "app.kubernetes.io/part-of": "memoryplanet",
                        }
                    }
                }
            if arguments[0] == "-n":
                return existing.get((arguments[1], arguments[4]))
            if arguments[0] == "create":
                self.assertNotIn("apply", arguments)
                self.assertNotIn("--force", arguments)
                created.append(body)
                return body
            self.fail("unexpected Kubernetes operation")

        return invoke, created

    def test_cluster_preflight_refuses_foreign_keys_before_any_creation(self):
        last = self.resources[-1]
        foreign = json.loads(json.dumps(last))
        foreign["metadata"]["annotations"][ANNOTATION] = "another-deployment"
        invoke, created = self.cluster(
            existing={
                (last["metadata"]["namespace"], last["metadata"]["name"]): foreign
            }
        )
        with patch("prepare.kubectl", invoke), self.assertRaisesRegex(
            ValueError, "differs"
        ):
            apply("memoryplanet-dev", self.metadata, self.resources)
        self.assertEqual(created, [])

    def test_apply_only_creates_missing_secrets_and_keeps_identical_ones(self):
        existing = {
            (i["metadata"]["namespace"], i["metadata"]["name"]): i
            for i in self.resources[:4]
        }
        invoke, created = self.cluster(existing=existing)
        with patch("prepare.kubectl", invoke):
            count, unchanged = apply("memoryplanet-dev", self.metadata, self.resources)
        self.assertEqual(unchanged, 4)
        self.assertEqual(count, len(self.resources) - 4)
        self.assertEqual(len(created), count)

    def test_insecure_api_is_rejected_before_secrets_are_read(self):
        calls = []

        def insecure(context, *arguments, body=None):
            calls.append(arguments)
            return {
                "clusters": [
                    {
                        "cluster": {
                            "server": "https://api.example.test",
                            "insecure-skip-tls-verify": True,
                        }
                    }
                ]
            }

        with patch("prepare.kubectl", insecure), self.assertRaisesRegex(
            ValueError, "verified HTTPS"
        ):
            apply("memoryplanet-dev", self.metadata, self.resources)
        self.assertEqual(len(calls), 1)

    def test_wrong_namespace_environment_is_rejected(self):
        invoke, created = self.cluster(wrong_environment=True)
        with patch("prepare.kubectl", invoke), self.assertRaisesRegex(
            ValueError, "environment"
        ):
            apply("memoryplanet-dev", self.metadata, self.resources)
        self.assertEqual(created, [])


if __name__ == "__main__":
    unittest.main()
