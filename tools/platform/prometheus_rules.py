"""Проверка правил из манифестов Prometheus Operator без подключения к кластеру."""

import json
import shutil
from pathlib import Path


TESTS = {
    "memoryplanet-postgresql": "postgres",
    "journey-prober": "journey",
    "memoryplanet-s2c": "s2c",
}


def check_rules(rendered: list, work: Path, command) -> int:
    # Несколько планов Terraform могут давать совершенно одинаковые группы.
    specs = {}
    tested = set()
    for _, objects in rendered:
        for obj in objects:
            if obj["kind"] != "PrometheusRule":
                continue
            name = obj["metadata"]["name"]
            spec = json.dumps(obj["spec"], ensure_ascii=False, sort_keys=True)
            if spec not in specs:
                folder = work / "rules" / str(len(specs))
                folder.mkdir(parents=True)
                rules = folder / "rules.yaml"
                rules.write_text(spec)
                specs[spec] = rules
            if name in TESTS:
                tested.add(name)
                tests = specs[spec].with_name("tests.yaml")
                shutil.copyfile(
                    Path(__file__).with_name(f"{TESTS[name]}-prometheus-tests.yaml"),
                    tests,
                )

    if tested != TESTS.keys():
        raise ValueError(f"В манифестах отсутствуют правила {TESTS.keys() - tested}")
    upstream = [
        str(r) for r in specs.values() if not r.with_name("tests.yaml").exists()
    ]
    project = [str(r) for r in specs.values() if r.with_name("tests.yaml").exists()]
    if upstream:
        command("promtool", "check", "rules", *upstream)
    command("promtool", "check", "rules", "--lint-fatal", *project)
    for rules in specs.values():
        tests = rules.with_name("tests.yaml")
        if tests.exists():
            command("promtool", "test", "rules", str(tests))
    return len(specs)
