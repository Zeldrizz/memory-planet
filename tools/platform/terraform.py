"""Validate complete roots, then check tfvars against their real declarations."""

from __future__ import annotations

import json
import os
from collections import Counter
from pathlib import Path
from shutil import copyfile

from config import declarations, hcl, variables


def backends(root: Path) -> list[dict]:
    seen = set()
    result = []
    for module in ("terraform", "platform"):
        for stage in ("dev", "prod"):
            path = root / "infra" / module / "envs" / f"{stage}.backend.hcl"
            values = hcl(path.read_text())
            endpoint = values.get("endpoints", {}).get("s3", "")
            key = values.get("key", "")
            identity = (endpoint, values.get("bucket"), key)
            if values.get("use_lockfile") is not True or not endpoint.startswith(
                "https://"
            ):
                raise ValueError(
                    f"backend needs HTTPS and native S3 locking: {path.name}"
                )
            if (
                not key.startswith(stage + "/")
                or not values.get("bucket")
                or identity in seen
            ):
                raise ValueError(
                    f"backend states must be separate for every root and environment: {path}"
                )
            if {"access_key", "secret_key", "token"} & values.keys():
                raise ValueError(
                    "backend credentials must not be stored in its HCL file"
                )
            seen.add(identity)
            result.append(
                {"module": module, "environment": stage, "locking": "configured"}
            )
    return result


def check_node_groups(groups: dict, supplied: dict) -> dict:
    totals = Counter()
    for key, group in groups.items():
        pool, zone, count = group["pool"], group["zone"], group["count"]
        if pool not in supplied["node_groups"] or zone not in supplied["zones"]:
            raise ValueError(f"node group has an unknown workload pool or zone: {key}")
        if not isinstance(count, int) or not 1 <= count <= 15:
            raise ValueError(f"node group must contain 1–15 nodes: {key}")
        expected = supplied["node_groups"][pool]
        if any(group[name] != value for name, value in expected.items()):
            raise ValueError(f"node group configuration differs from tfvars: {key}")
        totals[pool, zone] += count
    expected_totals = {
        (pool, zone): value["nodes_per_zone"]
        for pool, value in supplied["node_groups"].items()
        for zone in supplied["zones"]
    }
    if dict(totals) != expected_totals:
        raise ValueError("evaluated node groups and tfvars node totals differ")
    return {
        "groups": len(groups),
        "nodes": sum(totals.values()),
        "maximum_group_size": max(g["count"] for g in groups.values()),
    }


def local_release_inputs(output: str, module: Path) -> list[dict]:
    """Extract known Helm inputs from Terraform's real mock-provider plans.

    This is value evaluation, not provider execution. Unsupported overrides fail
    rather than letting Helm validate an incomplete approximation of a release.
    """
    releases = []
    allowed = (module / "../../deploy").resolve()
    for line in output.splitlines():
        event = json.loads(line)
        if event.get("type") != "test_plan":
            continue
        scenario = event["@testrun"]
        for change in event["test_plan"]["resource_changes"]:
            if change.get("type") != "helm_release" or change.get("mode") != "managed":
                continue
            after = change.get("change", {}).get("after")
            if not after or after.get("repository"):
                continue
            chart = (module / after["chart"]).resolve()
            if not chart.is_relative_to(allowed) or not chart.is_dir():
                raise ValueError(
                    "planned local Helm chart is outside the deployment sources"
                )
            if any(
                after.get(key)
                for key in ("set", "set_list", "set_sensitive", "set_wo", "postrender")
            ):
                raise ValueError(
                    "planned local Helm override is not covered by the renderer"
                )
            values = after.get("values", [])
            if not isinstance(values, list) or not all(
                isinstance(value, str) for value in values
            ):
                raise ValueError("planned local Helm values must be known YAML strings")
            releases.append(
                {
                    "scenario": scenario,
                    "resource": change.get("name", after["name"]),
                    "name": after["name"],
                    "namespace": after["namespace"],
                    "chart": chart,
                    "values": values,
                }
            )
    if not releases:
        raise ValueError("Terraform tests produced no local Helm release inputs")
    return releases


def check(root: Path, work: Path, command) -> tuple[list[dict], list[dict]]:
    cache = (
        Path(
            os.environ.get("TF_PLUGIN_CACHE_DIR")
            or work.parent / "terraform-plugin-cache"
        )
        .expanduser()
        .resolve()
    )
    cache.mkdir(mode=0o700, parents=True, exist_ok=True)
    results = []
    releases = []
    for relative in ("infra/terraform", "infra/platform"):
        module = root / relative
        data = work / relative / "provider-data"
        data.mkdir(parents=True)
        environment = os.environ | {
            "TF_DATA_DIR": str(data),
            "TF_IN_AUTOMATION": "1",
            "TF_PLUGIN_CACHE_DIR": str(cache),
        }
        command("terraform", "fmt", "-check", "-recursive", str(module))
        command(
            "terraform",
            f"-chdir={module}",
            "init",
            "-backend=false",
            "-input=false",
            "-lockfile=readonly",
            environment=environment,
        )
        raw = command(
            "terraform",
            f"-chdir={module}",
            "validate",
            "-json",
            environment=environment,
        )
        report = json.loads(raw)
        if not report.get("valid") or report.get("warning_count"):
            raise ValueError(
                f"Terraform validation failed or returned warnings: {relative}\n{raw}"
            )
        results.append({"module": relative, "validate": "passed"})

        if relative == "infra/terraform":
            output = command(
                "terraform",
                f"-chdir={module}",
                "test",
                "-filter=tests/regional.tftest.hcl",
                "-filter=tests/storage.tftest.hcl",
                "-json",
                environment=environment,
            )
            plan_log = work / "cloud-component-inputs.jsonl"
            plan_log.write_text(output)
            plan_log.chmod(0o600)
            results.append(
                {
                    "module": relative,
                    "cloud_input_tests": "passed",
                    "scope": "mock-provider cluster/network graphs and S3 policy JSON; not cloud API behavior",
                }
            )

        if relative == "infra/platform":
            output = command(
                "terraform",
                f"-chdir={module}",
                "test",
                "-filter=tests/releases.tftest.hcl",
                "-verbose",
                "-json",
                environment=environment,
            )
            plan_log = work / "platform-release-inputs.jsonl"
            plan_log.write_text(output)
            plan_log.chmod(0o600)
            releases.extend(local_release_inputs(output, module))
            results.append(
                {
                    "module": relative,
                    "release_input_tests": "passed",
                    "scope": "mock-provider HCL evaluation only",
                }
            )

        # A provider-free copy of ONLY variable blocks evaluates their actual
        # Terraform type constraints and validation clauses. This is not a cloud
        # plan: it contains no providers, resources, data sources or backends.
        definitions = declarations(module, "variable")
        sandbox = work / relative / "variables-only"
        sandbox.mkdir()
        variable_files = []
        for path in module.glob("*.tf"):
            content = hcl(path.read_text())
            if "variable" not in content:
                continue
            if content.keys() != {"variable"}:
                raise ValueError(
                    f"variable declarations must be in dedicated files: {path.name}"
                )
            copyfile(path, sandbox / path.name)
            variable_files.append(path.name)
        if not variable_files:
            raise ValueError(f"no variable declarations in {relative}")
        layout = module / "node-groups.tf"
        if relative == "infra/terraform":
            if hcl(layout.read_text()).keys() != {"locals"}:
                raise ValueError(
                    "node-groups.tf must contain only provider-free placement expressions"
                )
            copyfile(layout, sandbox / layout.name)
            (sandbox / "outputs.tf").write_text(
                'output "group_layout" { value = local.groups }\n'
            )
        command(
            "terraform", f"-chdir={sandbox}", "init", "-backend=false", "-input=false"
        )
        for stage in ("dev", "prod"):
            supplied = variables(module, stage)
            for name, attributes in definitions.items():
                if attributes.get("sensitive") and name not in supplied:
                    supplied[name] = "offline-validation-only"
            variable_file = sandbox / f"{stage}.tfvars.json"
            variable_file.write_text(json.dumps(supplied))
            variable_file.chmod(0o600)
            output = command(
                "terraform",
                f"-chdir={sandbox}",
                "plan",
                "-input=false",
                "-refresh=false",
                "-lock=false",
                f"-var-file={variable_file}",
                f"-out={sandbox / (stage + '.tfplan')}",
            )
            (sandbox / f"{stage}-validation.txt").write_text(output)
            if relative == "infra/terraform":
                plan_json = json.loads(
                    command(
                        "terraform",
                        f"-chdir={sandbox}",
                        "show",
                        "-json",
                        str(sandbox / (stage + ".tfplan")),
                    )
                )
                groups = plan_json["planned_values"]["outputs"]["group_layout"]["value"]
                results.append(
                    {
                        "module": relative,
                        "environment": stage,
                        "node_groups": check_node_groups(groups, supplied),
                    }
                )
            results.append(
                {"module": relative, "environment": stage, "variables": "passed"}
            )
    return results, releases
