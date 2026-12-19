"""Offline checks for repositories with different naming and activity patterns."""

import os
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import github_client as github
from transformer import transform_build


class RepositoryTests(unittest.TestCase):
    def test_repository_and_endpoints(self):
        with patch.dict(os.environ, GITHUB_OWNER="pallets", GITHUB_REPO="flask",
                        GITHUB_TOKEN="offline"):
            owner, repo = github.repository()
            with (patch.object(github, "OWNER", owner),
                  patch.object(github, "REPO", repo),
                  patch.object(github, "github_get") as get):
                github.list_workflow_runs()
                github.list_workflow_run_jobs(1, 2)
                github.list_deployments()
                github.list_deployment_statuses(3)
                prefix = "https://api.github.com/repos/pallets/flask/"
                self.assertEqual([call.args[0] for call in get.call_args_list], [
                    prefix + "actions/runs",
                    prefix + "actions/runs/1/attempts/2/jobs",
                    prefix + "deployments",
                    prefix + "deployments/3/statuses",
                ])

    def test_invalid_repository(self):
        for name in ["", "..", "org/project", "project?token=x"]:
            with patch.dict(os.environ, GITHUB_REPO=name), self.assertRaises(ValueError):
                github.repository()

    def test_unnamed_workflow(self):
        path = ".github/workflows/check.yml"
        self.assertEqual(transform_build({"id": 1, "name": None, "path": path})["workflow"], path)

    def test_repeated_job_is_rejected_before_it_is_yielded(self):
        pages = [
            ({"jobs": [{"id": 1}, {"id": 2}]}, {"has_next": True}),
            ({"jobs": [{"id": 2}, {"id": 3}]}, {"has_next": False}),
        ]
        with patch.object(github, "list_workflow_run_jobs", side_effect=pages):
            jobs = github.iter_jobs(42, 7)
            self.assertEqual(next(jobs), {"id": 1})
            self.assertEqual(next(jobs), {"id": 2})
            with self.assertRaisesRegex(RuntimeError, "run 42, attempt 7: duplicate job ID 2"):
                next(jobs)

    def test_empty_job_page_is_only_valid_at_the_end(self):
        pages = [
            ({"jobs": []}, {"has_next": False}),
            ({"jobs": []}, {"has_next": True}),
            ({"jobs": [{"id": 1}]}, {"has_next": False}),
        ]
        with patch.object(github, "list_workflow_run_jobs", side_effect=pages) as fetch:
            self.assertEqual(list(github.iter_jobs(42, 7)), [])
            with self.assertRaisesRegex(RuntimeError, "empty job page"):
                list(github.iter_jobs(42, 7))
            self.assertEqual(fetch.call_count, 2)

    def test_job_order_and_seen_ids_are_local_to_each_call(self):
        pages = [
            ({"jobs": [{"id": 3}, {"id": 1}]}, {"has_next": True}),
            ({"jobs": [{"id": 2}]}, {"has_next": False}),
        ]
        with patch.object(github, "list_workflow_run_jobs", side_effect=pages * 2) as fetch:
            for _ in range(2):
                self.assertEqual([job["id"] for job in github.iter_jobs(42, 7)], [3, 1, 2])
            self.assertEqual([call.kwargs["page"] for call in fetch.call_args_list], [1, 2, 1, 2])

    def test_busy_day_has_no_gap_at_noon(self):
        start = datetime(2026, 1, 1, tzinfo=timezone.utc)
        runs = [{"id": i, "created_at": f"2026-01-01T{stamp}Z"}
                for i, stamp in enumerate(["11:59:59", "12:00:00"])]
        pages = [({"total_count": 1000}, {"has_next": True})]
        pages.extend(({"total_count": 1, "workflow_runs": [run]}, {"has_next": False})
                     for run in runs)
        with patch.object(github, "list_workflow_runs", side_effect=pages) as fetch:
            self.assertEqual(github.collect_runs_between(start, start.replace(hour=12)), runs)
        self.assertEqual(fetch.call_args_list[1].kwargs["created"],
                         "2026-01-01T00:00:00Z..2026-01-01T11:59:59Z")
        self.assertEqual(fetch.call_args_list[2].kwargs["created"],
                         "2026-01-01T12:00:00Z..2026-01-01T23:59:59Z")
