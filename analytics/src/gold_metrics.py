"""Gold layer: build stability, duration and flaky-job indicators.

Reads the Silver Hudi tables and writes three Gold Hudi tables with Spark SQL:

- gold_build_success_daily   : success rate per day and workflow
- gold_build_workflow_summary: global success rate / duration per workflow
- gold_build_duration_daily  : duration percentiles per day and workflow
- gold_flaky_jobs            : instability score per GitHub Actions job

Rules from the cahier des charges and Mohamed's handover notes:
- A build is a success/failure only when `conclusion IN ('success','failure')`.
  Other conclusions, including NULL for pending runs, are counted as excluded.
- A finished run's duration is the span of its jobs (first job start -> last
  job end, from silver_tests); `updated_at - started_at` is only a fallback
  because GitHub touches `updated_at` long after a run ends. Outliers above
  24h are still excluded from the averages and percentiles.
- `silver_tests` rows are GitHub Actions jobs, not unit tests, so a job-name
  classifier marks test-like jobs for the flaky dashboard.
- A job is flaky when it failed and then succeeded on the same commit (a
  retry without code change). Over the last 30 days,
  `flaky_score = failures followed by a success / executions`; it is flagged
  only with at least 20 executions and a score above 0.05.
"""

import sys

from pyspark.sql import functions as F

from gold_common import builds_with_job_durations, load_silver, write_gold
from gold_config import (
    DURATION_CAP_SECONDS,
    FLAKY_MIN_EXECUTIONS,
    FLAKY_SCORE_THRESHOLD,
    FLAKY_WINDOW_DAYS,
    TEST_JOB_NEGATIVE_REGEX,
    TEST_JOB_POSITIVE_REGEX,
)
from spark_session import get_spark

SUCCESS_DAILY_SQL = f"""
SELECT
    to_date(coalesce(started_at, created_at)) AS run_date,
    workflow,
    COUNT(*) AS total_runs,
    SUM(CASE WHEN conclusion = 'success' THEN 1 ELSE 0 END) AS successes,
    SUM(CASE WHEN conclusion = 'failure' THEN 1 ELSE 0 END) AS failures,
    SUM(CASE WHEN conclusion IN ('success', 'failure') THEN 1 ELSE 0 END) AS total_completed,
    SUM(CASE WHEN conclusion IN ('success', 'failure') THEN 0 ELSE 1 END) AS excluded_runs,
    ROUND(
        SUM(CASE WHEN conclusion = 'success' THEN 1 ELSE 0 END) /
        NULLIF(SUM(CASE WHEN conclusion IN ('success', 'failure') THEN 1 ELSE 0 END), 0),
        4
    ) AS success_rate
FROM silver_builds
GROUP BY to_date(coalesce(started_at, created_at)), workflow
"""

WORKFLOW_SUMMARY_SQL = f"""
SELECT
    workflow,
    COUNT(*) AS total_runs,
    SUM(CASE WHEN conclusion = 'success' THEN 1 ELSE 0 END) AS successes,
    SUM(CASE WHEN conclusion = 'failure' THEN 1 ELSE 0 END) AS failures,
    SUM(CASE WHEN conclusion IN ('success', 'failure') THEN 0 ELSE 1 END) AS excluded_runs,
    ROUND(
        SUM(CASE WHEN conclusion = 'success' THEN 1 ELSE 0 END) /
        NULLIF(SUM(CASE WHEN conclusion IN ('success', 'failure') THEN 1 ELSE 0 END), 0),
        4
    ) AS success_rate,
    ROUND(
        SUM(CASE WHEN conclusion = 'failure' THEN 1 ELSE 0 END) /
        NULLIF(SUM(CASE WHEN conclusion IN ('success', 'failure') THEN 1 ELSE 0 END), 0),
        4
    ) AS failure_rate,
    ROUND(percentile_approx(
        CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS}
             THEN duration_s END, 0.5), 1) AS median_duration_s,
    ROUND(percentile_approx(
        CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS}
             THEN duration_s END, 0.9), 1) AS p90_duration_s,
    ROUND(avg(
        CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS}
             THEN duration_s END), 1) AS avg_duration_s,
    SUM(CASE WHEN duration_s > {DURATION_CAP_SECONDS} THEN 1 ELSE 0 END) AS duration_outlier_count,
    MIN(coalesce(started_at, created_at)) AS first_run_at,
    MAX(coalesce(started_at, created_at)) AS last_run_at
FROM silver_builds
GROUP BY workflow
"""

DURATION_DAILY_SQL = f"""
SELECT
    to_date(coalesce(started_at, created_at)) AS run_date,
    workflow,
    COUNT(CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS}
               THEN 1 END) AS sampled_runs,
    ROUND(percentile_approx(
        CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS}
             THEN duration_s END, 0.5), 1) AS median_duration_s,
    ROUND(percentile_approx(
        CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS}
             THEN duration_s END, 0.9), 1) AS p90_duration_s,
    ROUND(percentile_approx(
        CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS}
             THEN duration_s END, 0.95), 1) AS p95_duration_s,
    ROUND(avg(
        CASE WHEN duration_s IS NOT NULL AND duration_s <= {DURATION_CAP_SECONDS}
             THEN duration_s END), 1) AS avg_duration_s,
    SUM(CASE WHEN duration_s > {DURATION_CAP_SECONDS} THEN 1 ELSE 0 END) AS duration_outlier_count
FROM silver_builds
GROUP BY to_date(coalesce(started_at, created_at)), workflow
"""

# Flaky detection at job_name level (cahier des charges, section 8):
#  "nombre de fois ou le job a echoue puis reussi sur le meme commit /
#   nombre d'executions du job, sur 30 jours".
#  - window: the 30 days up to the most recent job in the data
#  - considered: only success/failure executions (skipped/cancelled excluded)
#  - flaky failure: a failure FOLLOWED by a later success of the same job on the
#    same commit (head_sha), i.e. a retry that passed without a code change
#  - every job_name seen in Silver keeps a row (zeros if it did not run in the
#    window), so Gold upserts never leave stale scores behind
FLAKY_SQL = """
WITH windowed AS (
    SELECT job_name, head_sha, conclusion,
           coalesce(completed_at, started_at) AS ts
    FROM silver_tests
    WHERE coalesce(completed_at, started_at) >
          (SELECT MAX(coalesce(completed_at, started_at)) FROM silver_tests)
          - INTERVAL {window_days} DAYS
),
considered AS (
    SELECT * FROM windowed WHERE conclusion IN ('success', 'failure')
),
per_job AS (
    SELECT
        job_name,
        COUNT(*) AS executions_considered,
        SUM(CASE WHEN conclusion = 'success' THEN 1 ELSE 0 END) AS successes,
        SUM(CASE WHEN conclusion = 'failure' THEN 1 ELSE 0 END) AS failures,
        COUNT(DISTINCT head_sha) AS distinct_commits
    FROM considered
    GROUP BY job_name
),
last_success AS (
    SELECT job_name, head_sha, MAX(ts) AS last_success_ts
    FROM considered
    WHERE conclusion = 'success'
    GROUP BY job_name, head_sha
),
flaky_events AS (
    SELECT c.job_name, c.head_sha
    FROM considered c
    JOIN last_success s
      ON c.job_name = s.job_name AND c.head_sha = s.head_sha
    WHERE c.conclusion = 'failure' AND c.ts < s.last_success_ts
),
flaky_fail AS (
    SELECT job_name,
           COUNT(*) AS flaky_failures,
           COUNT(DISTINCT head_sha) AS mixed_commits
    FROM flaky_events
    GROUP BY job_name
),
window_counts AS (
    SELECT
        job_name,
        COUNT(*) AS total_executions,
        SUM(CASE WHEN conclusion = 'skipped' THEN 1 ELSE 0 END) AS skipped,
        SUM(CASE WHEN conclusion = 'cancelled' THEN 1 ELSE 0 END) AS cancelled
    FROM windowed
    GROUP BY job_name
),
all_jobs AS (
    SELECT
        job_name,
        MIN(coalesce(started_at, completed_at)) AS first_seen_at,
        MAX(coalesce(completed_at, started_at)) AS last_seen_at
    FROM silver_tests
    GROUP BY job_name
)
SELECT
    j.job_name,
    COALESCE(w.total_executions, 0) AS total_executions,
    COALESCE(p.executions_considered, 0) AS executions_considered,
    COALESCE(p.successes, 0) AS successes,
    COALESCE(p.failures, 0) AS failures,
    COALESCE(w.skipped, 0) AS skipped,
    COALESCE(w.cancelled, 0) AS cancelled,
    COALESCE(p.distinct_commits, 0) AS distinct_commits,
    COALESCE(ff.mixed_commits, 0) AS mixed_commits,
    COALESCE(ff.flaky_failures, 0) AS flaky_failures,
    ROUND(COALESCE(p.failures, 0) / NULLIF(COALESCE(p.executions_considered, 0), 0), 4) AS failure_rate,
    ROUND(COALESCE(ff.flaky_failures, 0) / NULLIF(COALESCE(p.executions_considered, 0), 0), 4) AS flaky_score,
    CASE
        WHEN COALESCE(p.executions_considered, 0) >= {min_exec}
         AND COALESCE(ff.flaky_failures, 0) / NULLIF(COALESCE(p.executions_considered, 0), 0) > {threshold}
        THEN true ELSE false
    END AS is_flaky,
    j.first_seen_at,
    j.last_seen_at
FROM all_jobs j
LEFT JOIN window_counts w ON j.job_name = w.job_name
LEFT JOIN per_job p ON j.job_name = p.job_name
LEFT JOIN flaky_fail ff ON j.job_name = ff.job_name
""".format(
    min_exec=FLAKY_MIN_EXECUTIONS,
    threshold=FLAKY_SCORE_THRESHOLD,
    window_days=FLAKY_WINDOW_DAYS,
)


def main() -> None:
    print("=" * 60)
    print("GOLD ANALYTICS: build stability, duration and flaky jobs")
    print("=" * 60)

    spark = get_spark("gold-metrics")
    spark.sparkContext.setLogLevel("WARN")

    try:
        tests = load_silver(spark, "silver_tests")
        builds = builds_with_job_durations(load_silver(spark, "silver_builds"), tests)
        builds.createOrReplaceTempView("silver_builds")
        tests.createOrReplaceTempView("silver_tests")
        builds.cache()
        tests.cache()

        print(f"[INFO] silver_builds rows={builds.count()}, silver_tests rows={tests.count()}")

        success_daily = spark.sql(SUCCESS_DAILY_SQL)
        workflow_summary = spark.sql(WORKFLOW_SUMMARY_SQL)
        duration_daily = spark.sql(DURATION_DAILY_SQL)
        flaky = spark.sql(FLAKY_SQL).withColumn(
            "is_test_job",
            F.col("job_name").rlike(TEST_JOB_POSITIVE_REGEX)
            & ~F.col("job_name").rlike(TEST_JOB_NEGATIVE_REGEX),
        )

        write_gold(spark, success_daily, "gold_build_success_daily", "run_date,workflow")
        write_gold(
            spark,
            workflow_summary,
            "gold_build_workflow_summary",
            "workflow",
        )
        write_gold(spark, duration_daily, "gold_build_duration_daily", "run_date,workflow")
        write_gold(spark, flaky, "gold_flaky_jobs", "job_name")

        print("\n[INFO] Global build success rate per workflow:")
        for row in (
            workflow_summary.select(
                "workflow",
                "successes",
                "failures",
                "success_rate",
                "median_duration_s",
                "p90_duration_s",
                "duration_outlier_count",
            )
            .orderBy(F.desc("total_runs") if "total_runs" in workflow_summary.columns else F.desc("successes"))
            .collect()
        ):
            print(
                f"  {row['workflow']!r}: success={row['successes']}, failure={row['failures']}, "
                f"success_rate={row['success_rate']}, median={row['median_duration_s']}s, "
                f"p90={row['p90_duration_s']}s, outliers={row['duration_outlier_count']}"
            )

        print(
            f"\n[INFO] Flaky jobs (executions >= {FLAKY_MIN_EXECUTIONS} and "
            f"score > {FLAKY_SCORE_THRESHOLD}):"
        )
        flagged = flaky.filter(F.col("is_flaky"))
        print(f"  flagged flaky jobs: {flagged.count()} (test-like: {flagged.filter('is_test_job').count()})")
        for row in flagged.orderBy(F.desc("flaky_score")).collect():
            kind = "test" if row["is_test_job"] else "non-test"
            print(
                f"  [{kind}] {row['job_name']!r}: "
                f"executions={row['executions_considered']}, failures={row['failures']}, "
                f"flaky_failures={row['flaky_failures']}, mixed_commits={row['mixed_commits']}, "
                f"flaky_score={row['flaky_score']}"
            )

        print("\n[INFO] Top test-like jobs by flaky score (below threshold included):")
        top_test = (
            flaky.filter(F.col("is_test_job"))
            .orderBy(F.desc("flaky_score"), F.desc("mixed_commits"))
            .limit(10)
        )
        for row in top_test.collect():
            print(
                f"  {row['job_name']!r}: executions={row['executions_considered']}, "
                f"failures={row['failures']}, flaky_failures={row['flaky_failures']}, "
                f"mixed_commits={row['mixed_commits']}, flaky_score={row['flaky_score']}, "
                f"is_flaky={row['is_flaky']}"
            )

        builds.unpersist()
        tests.unpersist()

    except Exception as exc:
        print(f"[ERROR] gold_metrics job failed: {exc}")
        spark.stop()
        sys.exit(1)

    spark.stop()
    print("GOLD_METRICS COMPLETED SUCCESSFULLY")
    sys.exit(0)


if __name__ == "__main__":
    main()
