"""Local Spark SQL checks: PYTHONPATH=analytics/src:lakehouse/src python -m unittest discover -s analytics/tests."""

import unittest

from pyspark.sql import SparkSession

from gold_metrics import SUCCESS_DAILY_SQL, WORKFLOW_SUMMARY_SQL


class GoldSuccessMetrics(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("gold-success-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sql("""
            CREATE OR REPLACE TEMP VIEW silver_builds AS
            SELECT workflow, conclusion, TIMESTAMP '2026-01-01 10:00:00' AS created_at,
                   CAST(NULL AS TIMESTAMP) AS started_at, CAST(NULL AS BIGINT) AS duration_s
            FROM VALUES
                ('mixed', 'success'), ('mixed', 'failure'), ('mixed', 'cancelled'),
                ('mixed', NULL), ('pending', NULL)
            AS runs(workflow, conclusion)
        """)

    def test_outcomes_account_for_every_run(self):
        for name, sql in [("daily", SUCCESS_DAILY_SQL), ("summary", WORKFLOW_SUMMARY_SQL)]:
            with self.subTest(query=name):
                rows = self.spark.sql(sql).select(
                    "workflow", "total_runs", "successes", "failures", "excluded_runs", "success_rate"
                ).collect()
                self.assertEqual(
                    {row.workflow: tuple(row[1:]) for row in rows},
                    {"mixed": (4, 1, 1, 2, 0.5), "pending": (1, 0, 0, 1, None)},
                )
