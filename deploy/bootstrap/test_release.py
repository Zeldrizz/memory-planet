"""An initial release preserves keys and projects complete, purpose-scoped inputs."""

import base64
import copy
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import yaml

import catalogues
from files import read, write
from material import openssl
from prepare import initialize
from release import assemble, validate, require_peer_region, peer_bundle
from release_config import (
    Inputs,
    load,
    validate_cloud_storage,
    validate_map_style,
)
from release_material import ROOT, public_certificate


def example(certificate: Path, key: Path) -> dict:
    def store(region, bucket, purpose):
        return {
            "region": region,
            "bucket": bucket,
            "endpoint": f"https://s3.{region}.storage.selcloud.ru",
            "accessKey": "test-" + purpose,
            "secretKey": "private-test-" + purpose,
        }

    return {
        "format": 1,
        "placement": "initial",
        "publicHostname": "memories.example.test",
        "publicTLS": {"certificateFile": str(certificate), "keyFile": str(key)},
        "imageRegistry": "registry.example.test/team",
        "imageTag": "2.3.4",
        "registryAuth": {
            "username": "test-builder",
            "password": "private-registry-password",
        },
        "mapStyleURL": "https://tiles.example.test/releases/base-v1/style.json",
        "placeSearchURL": "https://places.example.test/api/",
        "trustedProxyCIDRs": ["10.244.0.0/16", "127.0.0.6/32"],
        "smtp": {
            "hostname": "smtp.example.test",
            "port": 587,
            "username": "test-mail",
            "password": "private-smtp-password",
            "from": "noreply@example.test",
        },
        "storage": {
            "media": store("ru-6", "example-media", "media"),
            "cors": store("ru-6", "example-media", "cors"),
            "backup": store("ru-1", "example-backup", "backup"),
            "witness": store("ru-1", "example-witness", "witness"),
            "witnessControl": store("ru-1", "example-witness", "witness-control"),
            "replica": store("ru-1", "example-media-replica", "replica"),
        },
        "replication": {
            "id": "b06c457b-8f16-43f1-a97f-bcf7854c160c",
            "copyTimeout": "1h",
        },
        "journal": {
            "ledgerID": "f144beaa-f9a2-467d-8daf-9f951423b43a",
            "site": "ru-6",
            "epoch": 1,
            "partitions": 32,
            "replicas": {
                "ru-6": "https://journal-ru6.example.test",
                "ru-1": "https://journal-ru1.example.test",
            },
        },
    }


class ReleaseTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temporary = tempfile.TemporaryDirectory()
        cls.root = Path(cls.temporary.name)
        cls.mask = os.umask(0o077)
        cls.authority = cls.root / "authority"
        cls.metadata, cls.base = initialize(cls.authority, "dev", "openssl")
        cert, key = cls.root / "public.crt", cls.root / "public.key"
        openssl(
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "ec",
            "-pkeyopt",
            "ec_paramgen_curve:prime256v1",
            "-noenc",
            "-days",
            "365",
            "-subj",
            "/CN=memories.example.test",
            "-addext",
            "subjectAltName=DNS:memories.example.test",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        )
        cls.data = example(cert, key)
        cls.input_path = cls.root / "inputs.json"
        write(cls.input_path, json.dumps(cls.data))
        cls.inputs = load(cls.input_path)
        cls.template = cls.root / "release"
        _, cls.resources = assemble(
            cls.template,
            cls.authority,
            cls.inputs,
            "dev",
            "openssl",
            initial_placement=True,
        )

    @classmethod
    def tearDownClass(cls):
        os.umask(cls.mask)
        cls.temporary.cleanup()

    def setUp(self):
        self.working = tempfile.TemporaryDirectory()
        self.addCleanup(self.working.cleanup)
        self.target = Path(self.working.name) / "release"
        shutil.copytree(self.template, self.target)

    def changed_input(self, mutate):
        data = copy.deepcopy(self.data)
        mutate(data)
        path = Path(self.working.name) / "changed.json"
        write(path, json.dumps(data))
        return load(path)

    def test_every_workload_secret_reference_exists(self):
        projected = catalogues.unpack(self.resources)
        profiles = yaml.safe_load(
            (ROOT / "deploy/memoryplanet/values-dev.yaml").read_text()
        )
        for profile in profiles.values():
            if not isinstance(profile, dict) or "image" not in profile:
                continue
            for field in (
                "existingEnvSecret",
                "existingTLSSecret",
                "existingKeysSecret",
                "existingShardSecret",
            ):
                if profile.get(field):
                    self.assertIn(("memoryplanet-app", profile[field]), projected)
        for owner in catalogues.DATABASES:
            self.assertIn(("memoryplanet-app", owner + "-migration"), projected)
        self.assertIn(("memoryplanet-app", "postgres-ca"), projected)
        self.assertIn(("memoryplanet-app", "media-cors-s3"), projected)
        self.assertIn(("memoryplanet-app", "privacy-journal-config"), projected)
        self.assertIn(("memoryplanet-data", "postgres-backup-s3"), projected)

    def test_repeat_is_byte_identical_and_does_not_rotate_any_key(self):
        before = {
            str(p.relative_to(self.target)): p.read_bytes()
            for p in self.target.rglob("*")
            if p.is_file()
        }
        assemble(self.target, self.authority, self.inputs, "dev", "openssl")
        after = {
            str(p.relative_to(self.target)): p.read_bytes()
            for p in self.target.rglob("*")
            if p.is_file()
        }
        self.assertEqual(before, after)

    def test_existing_authority_or_inputs_cannot_be_replaced(self):
        changed = self.changed_input(
            lambda data: data["smtp"].update(password="changed-private-password")
        )
        before = read(self.target / "secrets.json")
        with self.assertRaisesRegex(ValueError, "inputs or authority changed"):
            validate(
                self.target,
                changed,
                self.metadata,
                self.base,
                self.authority,
                "openssl",
            )
        self.assertEqual(read(self.target / "secrets.json"), before)

    def test_full_bucket_maps_and_dedicated_logins(self):
        password = "secret @:/?&='"
        for owner in catalogues.DATABASES:
            for migration in (False, True):
                values = catalogues.catalogue(
                    owner,
                    64,
                    self.metadata["recovery_epoch"],
                    password,
                    migration=migration,
                )
                spec = json.loads(values["catalog.json"])
                self.assertEqual(
                    [
                        bucket
                        for p in spec["placements"]
                        for bucket in range(p["first"], p["last"] + 1)
                    ],
                    list(range(4096)),
                )
                self.assertEqual(len(spec["shards"]), 64)
                self.assertEqual(spec["control_shard"], owner + "-00")
                purpose = "migration" if migration else "runtime"
                for endpoint in spec["shards"]:
                    parsed = urlsplit(values[endpoint["dsn_file"]])
                    self.assertEqual(unquote(parsed.password), password)
                    self.assertEqual(parsed.username, f"mp_{owner}_{purpose}")
                    self.assertEqual(parse_qs(parsed.query)["sslmode"], ["verify-full"])
                    self.assertEqual(
                        parse_qs(parsed.query)["channel_binding"], ["require"]
                    )
                    self.assertEqual(
                        endpoint["connection_mode"],
                        "direct" if migration else "transaction_pool",
                    )
                    self.assertIn("-rw." if migration else "-pooler.", parsed.hostname)

    def test_no_root_ca_or_application_credentials_reach_peer_files(self):
        root = read(self.authority / "authority/ca.key")
        for path in self.target.rglob("*"):
            if path.is_file():
                self.assertNotIn(root, path.read_bytes())
        for values in catalogues.unpack(self.resources).values():
            self.assertNotIn(root, values.values())
        for region in ("ru-6", "ru-1"):
            self.assertEqual(
                {p.name for p in (self.target / "peers" / region).iterdir()},
                {"tls.crt", "tls.key", "ca.crt", "secrets.json"},
            )

    def test_regional_bundles_contain_only_distinct_tls_and_pull_credentials(self):
        leaves = []
        for region in ("ru-6", "ru-1"):
            bundle = json.loads(read(self.target / "peers" / region / "secrets.json"))
            self.assertEqual(bundle["kind"], "List")
            secrets = catalogues.unpack(bundle["items"])
            self.assertEqual(
                set(secrets),
                {
                    ("memoryplanet-journal", "journal-replica-tls"),
                    ("memoryplanet-journal", "registry-credentials"),
                },
            )
            tls = secrets["memoryplanet-journal", "journal-replica-tls"]
            self.assertEqual(
                tls["tls.key"], read(self.target / "peers" / region / "tls.key")
            )
            self.assertEqual(tls["ca.crt"], read(self.authority / "authority/ca.crt"))
            leaves.append(tls["tls.key"])
            for item in bundle["items"]:
                self.assertEqual(
                    item["metadata"]["labels"]["memoryplanet.io/region"], region
                )
        self.assertNotEqual(*leaves)

    def test_rehashed_peer_trust_root_cannot_replace_the_offline_authority(self):
        path = self.target / "peers/ru-1/ca.crt"
        path.write_bytes(self.inputs.certificate)
        (self.target / "peers/ru-1/secrets.json").write_text(
            json.dumps(peer_bundle(self.target, self.metadata, self.resources, "ru-1")),
        )
        state = json.loads(read(self.target / "state.json"))
        for name in ("peers/ru-1/ca.crt", "peers/ru-1/secrets.json"):
            state["files"][name] = hashlib.sha256(read(self.target / name)).hexdigest()
        (self.target / "state.json").write_text(json.dumps(state))
        with self.assertRaisesRegex(ValueError, "trust root"):
            validate(
                self.target,
                self.inputs,
                self.metadata,
                self.base,
                self.authority,
                "openssl",
            )

    def test_peer_apply_requires_the_matching_namespace_region(self):
        with patch(
            "release.kubectl",
            return_value={"metadata": {"labels": {"memoryplanet.io/region": "ru-6"}}},
        ) as api:
            require_peer_region("primary-context", "ru-6")
            with self.assertRaisesRegex(ValueError, "requested journal region"):
                require_peer_region("primary-context", "ru-1")
            self.assertTrue(all(call.args[1] == "get" for call in api.call_args_list))

    def test_witness_runtime_never_receives_authority_control_credentials(self):
        projected = catalogues.unpack(self.resources)
        runtime = projected["memoryplanet-app", "privacy-journal-config"]
        control = projected["memoryplanet-app", "privacy-journal-control"]
        self.assertEqual(set(control), {"witness.json", "witness-credentials.json"})
        self.assertEqual(runtime["witness.json"], control["witness.json"])
        runtime_keys = json.loads(runtime["witness-credentials.json"])
        control_keys = json.loads(control["witness-credentials.json"])
        self.assertEqual(runtime_keys["access_key"], "test-witness")
        self.assertEqual(control_keys["access_key"], "test-witness-control")
        for value in runtime.values():
            self.assertNotIn(control_keys["access_key"].encode(), value)
            self.assertNotIn(control_keys["secret_key"].encode(), value)

    def test_runtime_storage_must_match_public_cloud_outputs(self):
        cloud = {
            "journal_ledger_id": self.data["journal"]["ledgerID"],
            "object_replica_id": self.data["replication"]["id"],
        }
        for name in ("media", "backup", "witness", "replica"):
            cloud[name] = {
                key: self.data["storage"][name][key]
                for key in ("endpoint", "region", "bucket")
            }
        cloud["annual"] = {
            "endpoint": "https://s3.ru-1.storage.selcloud.ru",
            "region": "ru-1",
            "bucket": "example-annual",
        }
        path = Path(self.working.name) / "cloud-storage.json"
        write(path, json.dumps(cloud))
        validate_cloud_storage(self.inputs, path)
        with self.assertRaisesRegex(ValueError, "cloud map origin"):
            validate_cloud_storage(self.inputs, path, require_map_origin=True)
        cloud["map_origin"] = {
            "endpoint": "https://s3.ru-6.storage.selcloud.ru",
            "region": "ru-6",
            "bucket": "example-map-origin",
            "prefix": "releases/",
            "cdn_domain": "tiles.example.test",
        }
        path.write_text(json.dumps(cloud))
        validate_cloud_storage(self.inputs, path, require_map_origin=True)
        changed = copy.deepcopy(cloud)
        changed["map_origin"]["cdn_domain"] = "elsewhere.example.test"
        path.write_text(json.dumps(changed))
        with self.assertRaisesRegex(ValueError, "host differs"):
            validate_cloud_storage(self.inputs, path, require_map_origin=True)
        changed = copy.deepcopy(cloud)
        changed["map_origin"]["bucket"] = cloud["media"]["bucket"]
        path.write_text(json.dumps(changed))
        with self.assertRaisesRegex(ValueError, "dedicated Selectel bucket"):
            validate_cloud_storage(self.inputs, path, require_map_origin=True)
        changed = copy.deepcopy(cloud)
        changed["journal_ledger_id"] = "cf7d5c56-a6f1-4717-9566-ddd44fdcf6ee"
        path.write_text(json.dumps(changed))
        with self.assertRaisesRegex(ValueError, "policy ledger"):
            validate_cloud_storage(self.inputs, path)
        changed = copy.deepcopy(cloud)
        changed["backup"]["bucket"] = "different-database-backups"
        path.write_text(json.dumps(changed))
        with self.assertRaisesRegex(ValueError, "cloud bucket"):
            validate_cloud_storage(self.inputs, path)

    def test_prod_map_uses_a_versioned_release_on_its_own_host(self):
        validate_map_style(self.inputs, "prod")
        for url in [
            "https://tiles.example.test/style.json",
            "https://tiles.example.test/releases/../style.json",
            "https://memories.example.test/releases/base-v1/style.json",
            "https://example-map-origin.s3.ru-6.storage.selcloud.ru/releases/base-v1/style.json",
        ]:
            with self.subTest(url=url):
                inputs = Inputs(self.data | {"mapStyleURL": url}, b"", b"")
                validate_map_style(inputs, "dev")
                with self.assertRaisesRegex(ValueError, "versioned map style"):
                    assemble(self.target, self.authority, inputs, "prod", "openssl")

    def test_browser_csp_contains_media_and_configured_map_origin(self):
        projected = catalogues.unpack(self.resources)
        origins = (
            projected["memoryplanet-app", "web-bff-env"]["MP_CONNECT_ORIGINS"]
            .decode()
            .split()
        )
        self.assertEqual(
            set(origins),
            {"https://s3.ru-6.storage.selcloud.ru", "https://tiles.example.test"},
        )

    def test_public_tfvars_have_no_passwords_or_credential_values(self):
        public = json.loads(read(self.target / "platform.tfvars.json"))
        self.assertEqual(public["recovery_epoch"], self.metadata["recovery_epoch"])
        self.assertEqual(public["backup_s3_bucket"], "example-backup")
        raw = json.dumps(public)
        for token in (
            "private-smtp-password",
            "private-registry-password",
            "private-test-media",
            "private-test-witness",
        ):
            self.assertNotIn(token, raw)
        projected = catalogues.unpack(self.resources)
        self.assertNotIn(
            b"private-test-cors", projected["memoryplanet-app", "media-env"].values()
        )
        self.assertEqual(
            projected["memoryplanet-data", "postgres-backup-s3"]["AWS_REGION"], b"ru-1"
        )

    def test_rehashed_secret_corruption_is_detected(self):
        bundle = json.loads(read(self.target / "secrets.json"))
        item = next(x for x in bundle["items"] if x["metadata"]["name"] == "media-env")
        item["data"]["MP_S3_SECRET_KEY"] = base64.b64encode(b"tampered").decode()
        path = self.target / "secrets.json"
        path.write_text(json.dumps(bundle))
        state = json.loads(read(self.target / "state.json"))
        state["files"]["secrets.json"] = hashlib.sha256(read(path)).hexdigest()
        (self.target / "state.json").write_text(json.dumps(state))
        with self.assertRaisesRegex(ValueError, "projections disagree"):
            validate(
                self.target,
                self.inputs,
                self.metadata,
                self.base,
                self.authority,
                "openssl",
            )

    def test_new_map_needs_explicit_initial_placement(self):
        destination = Path(self.working.name) / "unpublished"
        with self.assertRaisesRegex(ValueError, "initial-placement"):
            assemble(destination, self.authority, self.inputs, "dev", "openssl")
        self.assertFalse(destination.exists())

    def test_invalid_inputs_fail_without_echoing_credentials(self):
        cases = [
            lambda d: d.update(unexpected=True),
            lambda d: d.update(trustedProxyCIDRs=["0.0.0.0/0"]),
            lambda d: d["smtp"].update(port=465),
            lambda d: d["storage"]["backup"].update(
                endpoint="https://s3.ru-6.storage.selcloud.ru"
            ),
            lambda d: d["storage"]["cors"].update(accessKey="test-media"),
            lambda d: d["journal"].update(partitions=3),
            lambda d: d["journal"]["replicas"].update(
                {"ru-1": d["journal"]["replicas"]["ru-6"]}
            ),
        ]
        for index, mutate in enumerate(cases):
            with self.subTest(case=index):
                data = copy.deepcopy(self.data)
                mutate(data)
                path = Path(self.working.name) / f"invalid-{index}.json"
                write(path, json.dumps(data))
                with self.assertRaises(ValueError) as caught:
                    load(path)
                self.assertNotIn("private-", str(caught.exception))

    def test_duplicate_fields_and_nonprivate_inputs_are_rejected(self):
        path = Path(self.working.name) / "duplicate.json"
        write(path, '{"format":1,"format":1}')
        with self.assertRaisesRegex(ValueError, "duplicate"):
            load(path)
        path.chmod(0o644)
        with self.assertRaisesRegex(ValueError, "private regular"):
            load(path)

    def test_wrong_public_name_key_and_untrusted_production_certificate_fail(self):
        changed = Inputs(
            self.data | {"publicHostname": "different.example.test"},
            self.inputs.certificate,
            self.inputs.private_key,
        )
        for name, value, environment in (
            ("name", changed, "dev"),
            ("trust", self.inputs, "prod"),
            (
                "key",
                Inputs(
                    self.data,
                    self.inputs.certificate,
                    read(self.authority / "identity-signing.pem"),
                ),
                "dev",
            ),
        ):
            with self.subTest(
                case=name
            ), tempfile.TemporaryDirectory() as temporary, self.assertRaises(
                ValueError
            ):
                public_certificate(Path(temporary), "openssl", value, environment)

    @unittest.skipUnless(
        os.environ.get("MP_RELEASE_CHECK_GO") == "1", "explicit SDK validation cohort"
    )
    def test_real_go_sdk_accepts_generated_catalogues(self):
        environment = os.environ | {
            "MP_TEST_PRIVATE_RELEASE_BUNDLE": str(self.target / "secrets.json")
        }
        result = subprocess.run(
            [
                "go",
                "test",
                "-json",
                "-count=1",
                "-run",
                "^TestPrivateReleaseCatalogues$",
                "./shards",
            ],
            cwd=ROOT / "pkg/platform",
            env=environment,
            capture_output=True,
            text=True,
            timeout=90,
        )
        self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-10000:])
        events = [json.loads(line) for line in result.stdout.splitlines()]
        self.assertTrue(
            any(
                event.get("Action") == "pass"
                and event.get("Test") == "TestPrivateReleaseCatalogues"
                for event in events
            )
        )


if __name__ == "__main__":
    unittest.main()
