"""Validate explicitly selected Go test results before accepting a light fixture."""

from __future__ import annotations

import json


class GoResults:
    def __init__(self):
        self.started: set[tuple[str, str]] = set()
        self.passed: set[tuple[str, str]] = set()
        self.invalid = False
        self.skipped = False

    def consume(self, line: str) -> None:
        try:
            event = json.loads(line)
        except ValueError:
            self.invalid = True
            return
        if not isinstance(event, dict):
            self.invalid = True
            return
        if isinstance(output := event.get("Output"), str):
            print(output, end="", flush=True)
        action, package, test = (
            event.get("Action"),
            event.get("Package"),
            event.get("Test"),
        )
        if action == "skip":
            self.skipped = True
        if isinstance(package, str) and isinstance(test, str):
            identity = (package, test)
            if action == "run":
                self.started.add(identity)
            elif action == "pass":
                self.passed.add(identity)

    def exit_code(self, child_code: int) -> int:
        if child_code:
            return child_code
        return int(
            self.invalid
            or self.skipped
            or not self.started
            or self.started != self.passed
        )
