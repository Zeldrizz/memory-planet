"""Validate complete roots, then check tfvars against their real declarations."""

from __future__ import annotations

import json
import os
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


def check(root: Path, work: Path, command) -> list[dict]:
    results = []
    for relative in ("infra/terraform", "infra/platform"):
        module = root / relative
        data = work / relative / "provider-data"
        data.mkdir(parents=True)
        environment = os.environ | {"TF_DATA_DIR": str(data), "TF_IN_AUTOMATION": "1"}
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
            results.append(
                {"module": relative, "environment": stage, "variables": "passed"}
            )
    return results
