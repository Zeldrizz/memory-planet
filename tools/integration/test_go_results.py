"""A smaller dependency profile must not turn missing coverage into green tests."""

import contextlib
import io
import json
import unittest

from go_results import GoResults


class ResultsTest(unittest.TestCase):
    def result(self, actions):
        result = GoResults()
        with contextlib.redirect_stdout(io.StringIO()):
            for action, test in actions:
                result.consume(
                    json.dumps({"Action": action, "Package": "p", "Test": test})
                )
        return result

    def test_complete_real_selection_passes(self):
        self.assertEqual(
            self.result([("run", "TestSQL"), ("pass", "TestSQL")]).exit_code(0), 0
        )

    def test_skipped_empty_and_incomplete_selection_fail(self):
        for actions in (
            [],
            [("run", "TestSQL")],
            [("run", "TestSQL"), ("skip", "TestSQL")],
        ):
            self.assertEqual(self.result(actions).exit_code(0), 1)

    def test_process_failure_is_preserved(self):
        self.assertEqual(
            self.result([("run", "TestSQL"), ("pass", "TestSQL")]).exit_code(2), 2
        )

    def test_invalid_json_does_not_pass(self):
        result = self.result([("run", "TestSQL"), ("pass", "TestSQL")])
        result.consume("invalid")
        self.assertEqual(result.exit_code(0), 1)
