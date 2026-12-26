import os
import sys
import unittest
from contextlib import redirect_stderr, redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import main

TOKEN = "secret-test-token"


def response(status, body=b"[]"):
    result = requests.Response()
    result.status_code = status
    result._content = body
    return result


class CheckAccessTests(unittest.TestCase):
    def check(self, runs, deployments, token=TOKEN):
        """Run --check-access against two mocked endpoints. Fail if it touches Kafka or SQLite."""
        self.requests = []

        def get(url, **kwargs):
            self.requests.append((url, kwargs["params"]))
            answer = runs if url.endswith("/actions/runs") else deployments
            if isinstance(answer, Exception):
                raise answer
            return answer

        output = StringIO()
        with (
            patch.dict(os.environ, {"GITHUB_TOKEN": token}),
            patch.object(main.github.SESSION, "get", side_effect=get),
            patch.object(main.github.time, "sleep"),
            patch.object(main.state, "polling_lock") as lock,
            patch.object(main.state, "open_state") as database,
            patch.object(main.producer, "publish_messages") as send,
            redirect_stdout(output),
            redirect_stderr(output),
        ):
            code = main.main(["--check-access"])
        for untouched in (lock, database, send):
            untouched.assert_not_called()
        self.assertNotIn(TOKEN, output.getvalue())
        return code, output.getvalue()

    def test_both_endpoints_readable(self):
        code, output = self.check(response(200, b'{"total_count": 0, "workflow_runs": []}'), response(200))
        self.assertEqual(code, 0)
        self.assertEqual(output, "Workflow runs: OK\nDeployments: OK\n")
        self.assertEqual([params for _, params in self.requests], [{"per_page": 1, "page": 1}] * 2)

    def test_one_endpoint_denied(self):
        code, output = self.check(response(200, b"{}"), response(403, b"Resource not accessible"))
        self.assertEqual(code, 1)
        self.assertIn("Workflow runs: OK", output)
        self.assertIn("Deployments: access denied (HTTP 403)", output)

    def test_failures_are_told_apart(self):
        for answer, message in (
            (response(401), "access denied (HTTP 401)"),
            (response(404), "repository unavailable (HTTP 404)"),
            (response(500), "GitHub returned HTTP 500"),
            (response(200, b"<html>"), "unexpected response"),
            (requests.exceptions.ConnectionError(f"Bearer {TOKEN}"), "network error (ConnectionError)"),
        ):
            with self.subTest(message=message):
                code, output = self.check(answer, response(200))
                self.assertEqual(code, 1)
                self.assertIn(f"Workflow runs: {message}", output)
                self.assertIn("Deployments: OK", output)

    def test_missing_token_makes_no_request(self):
        code, output = self.check(response(200), response(200), token=" ")
        self.assertEqual(code, 1)
        self.assertIn("GITHUB_TOKEN is missing", output)
        self.assertEqual(self.requests, [])

    def test_cannot_be_combined_with_a_collection_mode(self):
        for mode in ("--once", "--live", "--backfill"):
            with self.subTest(mode=mode), redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                main.parse_args(["--check-access", mode])


if __name__ == "__main__":
    unittest.main()
