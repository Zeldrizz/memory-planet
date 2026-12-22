"""Regressions for reading actual Helm inputs and recursive operator schemas."""

import json
import tempfile
import unittest
from pathlib import Path

import yaml

from config import Inputs, variables
from schemas import documents, extract, json_schema
from storage_capacity import prod_network
from terraform import backends, local_release_inputs, check_node_groups


class HelmInputsTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        (self.root / "envs").mkdir()
        (self.root / "envs/dev.tfvars").write_text(
            'environment = "dev"\ningress_ip = "192.0.2.20"\n'
        )
        (self.root / "variables.tf").write_text(
            'variable "environment" {type=string}\nvariable "ingress_ip" {type=string}\n'
        )
        (self.root / "values-dev.yaml").write_text("replicas: 1\n")
        (self.root / "main.tf").write_text("""
resource "helm_release" "base" {
  namespace = "istio-system"
}
resource "helm_release" "gateway" {
  name = "gateway"
  repository = "https://example.test/charts"
  chart = "gateway"
  version = "1.2.3"
  namespace = helm_release.base.namespace
  values = [file("${path.module}/values-${var.environment}.yaml"),
            yamlencode({ service = { loadBalancerIP = var.ingress_ip }, enabled = true, count = 2 })]
}
""")

    def test_release_uses_files_inline_values_and_referenced_namespace(self):
        (release,) = Inputs(self.root, "dev").releases()
        self.assertEqual(release.namespace, "istio-system")
        self.assertEqual(yaml.safe_load(release.values[0]), {"replicas": 1})
        self.assertEqual(
            yaml.safe_load(release.values[1]),
            {
                "service": {"loadBalancerIP": "192.0.2.20"},
                "enabled": True,
                "count": 2,
            },
        )

    def test_regional_release_keeps_its_explicit_provider_scope(self):
        path = self.root / "main.tf"
        path.write_text(
            path.read_text().replace(
                'name = "gateway"', 'provider = helm.regional\n  name = "gateway"'
            )
        )
        (release,) = Inputs(self.root, "dev").releases()
        self.assertEqual(release.cluster, "regional")
        path.write_text(path.read_text().replace("helm.regional", "helm.unknown"))
        with self.assertRaisesRegex(ValueError, "unknown Helm cluster binding"):
            Inputs(self.root, "dev").releases()

    def test_disabled_official_release_is_not_in_the_capacity_model(self):
        with (self.root / "variables.tf").open("a") as output:
            output.write('variable "recovery" { type=bool default=false }\n')
        with (self.root / "main.tf").open("a") as output:
            output.write("""
resource "helm_release" "recovery_operator" {
  count = var.recovery ? 1 : 0
  name = "recovery-operator"
  repository = "https://example.test/charts"
  chart = "operator"
  version = "1.2.3"
  namespace = "database-system"
}
""")
        self.assertEqual(
            [r.name for r in Inputs(self.root, "dev").releases()], ["gateway"]
        )
        with (self.root / "envs/dev.tfvars").open("a") as output:
            output.write("recovery = true\n")
        self.assertEqual(
            [r.name for r in Inputs(self.root, "dev").releases()],
            ["gateway", "recovery-operator"],
        )

    def test_unknown_variable_is_not_silently_discarded(self):
        with (self.root / "envs/dev.tfvars").open("a") as output:
            output.write('typo = "unexpected"\n')
        with self.assertRaisesRegex(ValueError, "undeclared variables"):
            variables(self.root, "dev")

    def test_unsupported_expression_and_file_escape_fail(self):
        inputs = Inputs(self.root, "dev")
        for expression in ['${lookup(var.environment, "x")}', '${file("/etc/passwd")}']:
            with self.subTest(expression=expression), self.assertRaises(ValueError):
                inputs.resolve(expression)

    def test_cyclic_resource_reference_fails(self):
        inputs = Inputs(self.root, "dev")
        inputs.resources["helm_release.base"]["namespace"] = (
            "${helm_release.base.namespace}"
        )
        with self.assertRaisesRegex(ValueError, "cyclic"):
            inputs.resolve("${helm_release.base.namespace}")


class OperatorSchemaTest(unittest.TestCase):
    def test_defaults_and_schema_property_names_are_preserved(self):
        default = {"type": "object", "properties": {}, "$ref": "literal user data"}
        original = {
            "type": "object",
            "properties": {
                "$ref": {"type": "string"},
                "nullable": {"type": "boolean"},
                "payload": {"type": "object", "default": default},
            },
        }
        converted = json_schema(original)
        self.assertEqual(converted["properties"]["payload"]["default"], default)
        self.assertIn("$ref", converted["properties"])
        self.assertIn("nullable", converted["properties"])
        self.assertNotIn("additionalProperties", original)

    def test_nullable_free_maps_and_recursive_references(self):
        converted = json_schema(
            {
                "type": "object",
                "properties": {
                    "count": {"type": "integer", "nullable": True},
                    "free": {
                        "type": "object",
                        "properties": {},
                        "x-kubernetes-preserve-unknown-fields": True,
                    },
                    "self": {"$ref": "#/components/schemas/Node"},
                    "targetPort": {"x-kubernetes-int-or-string": True},
                },
            },
            component_refs=True,
        )
        props = converted["properties"]
        self.assertEqual(
            props["count"]["anyOf"], [{"type": "integer"}, {"type": "null"}]
        )
        self.assertNotIn("additionalProperties", props["free"])
        self.assertEqual(props["self"]["$ref"], "#/definitions/Node")
        self.assertEqual(
            props["targetPort"]["anyOf"], [{"type": "integer"}, {"type": "string"}]
        )
        self.assertFalse(converted["additionalProperties"])

    def test_served_schema_conflict_fails_and_yaml_equals_enum_loads(self):
        raw = """apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: samples.example.test}
spec:
  group: example.test
  names: {kind: Sample}
  versions:
    - name: v1
      served: true
      schema:
        openAPIV3Schema:
          type: object
          properties:
            spec: {type: string, enum: [=, other]}
"""
        parsed = documents(raw)
        with tempfile.TemporaryDirectory() as temporary:
            target = Path(temporary)
            self.assertEqual(extract(parsed, target), 1)
            path = target / "example.test/sample_v1.json"
            self.assertEqual(
                json.loads(path.read_text())["properties"]["spec"]["enum"],
                ["=", "other"],
            )
            self.assertEqual(extract(parsed, target), 1)
            with self.assertRaisesRegex(ValueError, "conflicting"):
                extract(documents(raw.replace("[=, other]", "[different]")), target)


class NodeGroupsTest(unittest.TestCase):
    def test_group_chunks_reconcile_with_zone_and_pool_counts(self):
        value = {
            "nodes_per_zone": 28,
            "cpus": 32,
            "memory_mb": 131072,
            "boot_disk_gb": 100,
            "workload": "application",
        }
        supplied = {"zones": ["a", "b"], "node_groups": {"application": value}}
        groups = {
            f"application-{zone}-{index}": value
            | {"pool": "application", "zone": zone, "count": count}
            for zone in supplied["zones"]
            for index, count in enumerate((15, 13))
        }
        self.assertEqual(
            check_node_groups(groups, supplied),
            {"groups": 4, "nodes": 56, "maximum_group_size": 15},
        )
        for count in (0, 16, 14):
            changed = {key: item.copy() for key, item in groups.items()}
            changed["application-a-0"]["count"] = count
            with self.subTest(count=count), self.assertRaises(ValueError):
                check_node_groups(changed, supplied)


class BackendLayoutTest(unittest.TestCase):
    def test_separate_states_and_locking_are_required(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for module in ("terraform", "platform"):
                for stage in ("dev", "prod"):
                    path = root / "infra" / module / "envs" / f"{stage}.backend.hcl"
                    path.parent.mkdir(parents=True, exist_ok=True)
                    path.write_text(f"""bucket = "state"
key = "{stage}/{module}.tfstate"
endpoints = {{s3 = "https://s3.example.test"}}
use_lockfile = true
""")
            self.assertEqual(len(backends(root)), 4)
            path = root / "infra/platform/envs/prod.backend.hcl"
            original = path.read_text()
            for changed in (
                original.replace("true", "false"),
                original.replace("prod/platform", "prod/terraform"),
                original + 'secret_key = "not-allowed"\n',
            ):
                path.write_text(changed)
                with self.assertRaises(ValueError):
                    backends(root)


class PlannedHelmInputsTest(unittest.TestCase):
    def test_computed_overlays_reach_the_renderer_and_unknown_modes_fail(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            module = root / "infra/platform"
            module.mkdir(parents=True)
            chart = root / "deploy/application"
            chart.mkdir(parents=True)
            after = {
                "name": "application",
                "namespace": "app",
                "chart": "../../deploy/application",
                "values": ["image: default", "image: released"],
            }
            resource = {
                "type": "helm_release",
                "mode": "managed",
                "change": {"after": after},
            }
            event = {
                "type": "test_plan",
                "@testrun": "development",
                "test_plan": {"resource_changes": [resource]},
            }
            output = json.dumps(event)
            result = local_release_inputs(output, module)
            self.assertEqual(result[0]["chart"], chart)
            self.assertEqual(result[0]["values"], ["image: default", "image: released"])
            for key, value in (
                ("set", [{"name": "hidden", "value": "override"}]),
                ("postrender", [{"binary_path": "/unknown"}]),
                ("values", [None]),
                ("chart", "../../../outside"),
            ):
                with self.subTest(key=key):
                    changed = dict(after) | {key: value}
                    resource["change"]["after"] = changed
                    with self.assertRaises(ValueError):
                        local_release_inputs(json.dumps(event), module)
            with self.assertRaisesRegex(ValueError, "no local"):
                local_release_inputs(json.dumps({"type": "test_summary"}), module)


class StorageNetworkTest(unittest.TestCase):
    def test_explicit_profile_takes_precedence(self):
        profile = {"primary_gbit": 50}
        self.assertEqual(prod_network(Path("."), profile), (profile, "prod.tfvars"))

    def test_offline_profile_must_be_unambiguous(self):
        with tempfile.TemporaryDirectory() as tmp:
            module = Path(tmp)
            (module / "tests").mkdir()
            path = module / "tests/regional.tftest.hcl"
            case = """
run "private_link" {
  variables {
    environment = "prod"
    storage_network = { primary_gbit = 40 }
  }
}
"""
            path.write_text(case)
            network, source = prod_network(module, None)
            self.assertEqual(source, "tests/regional.tftest.hcl")
            self.assertEqual(network["primary_gbit"], 40)

            path.write_text(case + case.replace("private_link", "another_link"))
            with self.assertRaises(ValueError):
                prod_network(module, None)

            path.write_text(case.replace('"prod"', '"dev"'))
            with self.assertRaises(ValueError):
                prod_network(module, None)


if __name__ == "__main__":
    unittest.main()
