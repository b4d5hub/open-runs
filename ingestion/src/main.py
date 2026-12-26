"""Run the GitHub Actions collector from the command line or notebook."""

import argparse
import calendar
import logging
import os
import sys
import time
from contextlib import closing, redirect_stdout
from datetime import date, datetime, timedelta, timezone

import github_client as github
import producer
import requests
import state
from transformer import parse_time, transform_build, transform_deployment, transform_job

logger = logging.getLogger(__name__)
UTC = timezone.utc
OVERLAP = timedelta(minutes=15)
TERMINAL = {"success", "failure", "error", "inactive"}


def workflow_messages(run):
    """Keep every attempt and the original Kafka keys used by Spark."""
    run_id = run["id"]
    latest = run.get("run_attempt") or 1
    messages = []
    for attempt in range(1, latest + 1):
        source = run
        if attempt != latest:
            source, _ = github.get_workflow_run_attempt(run_id, attempt)
        build = transform_build(source)
        build["run_attempt"] = attempt
        messages.append(("builds", f"{run_id}:{attempt}", build))
    for attempt in range(1, latest + 1):
        for job in github.iter_jobs(run_id, attempt):
            messages.append(("tests", str(job["id"]), transform_job(job, run, attempt)))
    return messages


def deployment_message(deployment):
    statuses = github.get_all_statuses(deployment["id"])
    return (
        "deployments",
        str(deployment["id"]),
        transform_deployment(deployment, statuses),
    )


def publish_changes(db, messages):
    pending = [msg for msg in messages if state.needs_publishing(db, *msg)]
    if pending:
        producer.publish_messages(pending)
        # Only checkpoint after Kafka acknowledges the entire batch.
        state.remember_published(db, pending)
    return len(pending)


def scan_window(db, stream, now, lookback):
    previous = state.get_last_poll(db, stream)
    if previous and previous >= now:
        raise RuntimeError(f"{stream}: system clock did not advance")
    baseline = now - lookback
    cutoff = previous - OVERLAP if previous else baseline
    return min(baseline, cutoff), cutoff


def poll_workflows(db, now, history_start=None):
    state.ensure_unfinished_table(db)
    if history_start is not None:
        catch_up_workflows(db, now, history_start)
    start, cutoff = scan_window(db, "workflows", now, timedelta(hours=48))
    tracked = state.list_unfinished_run_ids(db)
    runs = github.collect_runs_between(start, now)
    candidates = {}
    with db:
        for run in runs:
            if run["status"] != "completed":
                state.remember_unfinished(db, run)
            elif (
                max(parse_time(run["created_at"]), parse_time(run["updated_at"]))
                < cutoff
            ):
                continue
            candidates[run["id"]] = run
    for run_id in tracked:
        candidates[run_id] = github.fetch_run_by_id(run_id)

    return publish_runs(db, candidates.values())


def publish_runs(db, runs):
    delivered = 0
    for run in sorted(runs, key=lambda r: (r["created_at"], r["id"])):
        delivered += publish_changes(db, workflow_messages(run))
        with db:
            if run["status"] == "completed":
                state.forget_unfinished(db, run["id"])
            else:
                state.remember_unfinished(db, run)
    return delivered


def poll_deployments(db, now, history_start=None):
    state.ensure_watch_table(db)
    lookback = timedelta(days=7)
    start, _ = scan_window(db, "deployments", now, lookback)
    if history_start is not None and state.get_last_poll(db, "deployments") is None:
        start = history_start
    print(f"Scanning deployments from {start.isoformat()}")
    candidates = state.load_watched_deployments(db)
    candidates.update(github.discover_deployments(start, now))
    delivered = 0
    for item in sorted(candidates.values(), key=lambda d: (d["created_at"], d["id"])):
        message = deployment_message(item)
        delivered += publish_changes(db, [message])
        latest = message[2]["latest_status"]
        with db:
            if (
                parse_time(item["created_at"]) >= now - lookback
                or latest not in TERMINAL
            ):
                state.remember_watched(db, item, latest, now)
            else:
                state.forget_watched(db, item["id"])
        time.sleep(0.2)
    return delivered


def catch_up_workflows(db, now, history_start):
    """Commit completed UTC days independently so a restart resumes mid-history."""
    previous = state.get_last_poll(db, "workflows")
    if previous and previous >= now - timedelta(hours=48):
        return
    start = (
        history_start
        if not previous
        else max(midnight(previous.date()), previous - OVERLAP)
    )
    while start.date() < now.date():
        boundary = midnight(start.date() + timedelta(days=1))
        print(f"Scanning workflows from {start.isoformat()} to {boundary.isoformat()}")
        runs = github.collect_runs_between(start, boundary - timedelta(microseconds=1))
        count = publish_runs(db, runs)
        with db:
            state.record_successful_poll(db, "workflows", boundary)
        print(f"Workflows through {start.date()}: {count} delivered")
        start = boundary


def poll_once(history_start=None):
    """Handle each stream independently, including its failure and recovery."""
    success = True
    for stream, collect in (
        ("workflows", poll_workflows),
        ("deployments", poll_deployments),
    ):
        try:
            now = datetime.now(UTC)
            with closing(state.open_state()) as db:
                state.ensure_polling_table(db)
                count = collect(db, now, history_start)
                with db:
                    state.record_successful_poll(db, stream, now)
            print(
                f"{stream}: {count} delivered, checkpoint {now.isoformat()}", flush=True
            )
        except Exception:
            logger.exception(
                "%s failed. Will resume at the last successful checkpoint.", stream
            )
            success = False
    return success


def subtract_months(today, months):
    year, month = divmod(today.year * 12 + today.month - 1 - months, 12)
    return date(
        year, month + 1, min(today.day, calendar.monthrange(year, month + 1)[1])
    )


def midnight(day):
    return datetime.combine(day, datetime.min.time(), tzinfo=UTC)


def backfill(args):
    """Process complete UTC days in resumable batches without moving live checkpoints."""
    start = args.start
    batch = 0
    with closing(state.open_state()) as db:
        while start <= args.end:
            if args.max_batches and batch >= args.max_batches:
                print(f"Batch limit reached. Resume with --start {start}")
                return
            end = min(args.end, start + timedelta(days=args.batch_days - 1))
            log = state.DB_PATH.parent / f"backfill_{start}_{end}.log"
            print(f"Processing {start} through {end}. Log: {log}", flush=True)
            count = 0
            with log.open("a", encoding="utf-8") as output, redirect_stdout(output):
                day = start
                while day <= end:
                    first = midnight(day)
                    last = first + timedelta(days=1) - timedelta(microseconds=1)
                    for run in github.collect_runs_between(first, last):
                        count += publish_changes(db, workflow_messages(run))
                    day += timedelta(days=1)
                deployments = github.discover_deployments(midnight(start), last)
                for item in deployments.values():
                    count += publish_changes(db, [deployment_message(item)])
                    time.sleep(0.5)
            print(f"Messages delivered: {count}")
            start = end + timedelta(days=1)
            batch += 1


def describe_access_error(error):
    """Explain a failed check without repeating the request, its headers or the token."""
    if isinstance(error, requests.exceptions.HTTPError):
        status = error.response.status_code
        if status == 401:
            return "access denied (HTTP 401). GITHUB_TOKEN is invalid or expired."
        if status == 403:
            return "access denied (HTTP 403). GITHUB_TOKEN lacks the permission or is rate limited."
        if status == 404:
            return (
                "repository unavailable (HTTP 404). Check GITHUB_OWNER and GITHUB_REPO, "
                "and that GITHUB_TOKEN can read this repository."
            )
        return f"GitHub returned HTTP {status}."
    # A body that is not JSON raises a ValueError that is also a RequestException.
    if isinstance(error, ValueError):
        return "unexpected response, not JSON."
    return f"network error ({type(error).__name__})."


def check_access():
    """Request one result per endpoint, so a missing permission shows up before a backfill."""
    if not os.getenv("GITHUB_TOKEN", "").strip():
        print("GITHUB_TOKEN is missing. Check your .env file.", file=sys.stderr)
        return False
    success = True
    for name, request in (
        ("Workflow runs", github.list_workflow_runs),
        ("Deployments", github.list_deployments),
    ):
        try:
            request(per_page=1)
        except (requests.exceptions.RequestException, ValueError) as error:
            print(f"{name}: {describe_access_error(error)}", file=sys.stderr)
            success = False
        else:
            print(f"{name}: OK")
    return success


def parse_args(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--once", action="store_true", help="Run one incremental scan")
    mode.add_argument("--live", action="store_true", help="Repeat scans until Ctrl+C")
    mode.add_argument(
        "--backfill", action="store_true", help="Collect completed UTC days"
    )
    mode.add_argument(
        "--check-access",
        action="store_true",
        help="Check that GITHUB_TOKEN can read workflow runs and deployments",
    )
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--batch-days", type=int)
    parser.add_argument("--max-batches", type=int)
    args = parser.parse_args(argv)
    if not args.backfill and any(
        v is not None for v in (args.start, args.end, args.batch_days, args.max_batches)
    ):
        parser.error("Date and batch options require --backfill")
    if args.backfill or args.live:
        today = datetime.now(UTC).date()
        if not args.start:
            months = os.getenv("BACKFILL_MONTHS", "2")
            if not months.isdecimal() or not 1 <= int(months) < today.year * 12 - 12:
                parser.error("Invalid BACKFILL_MONTHS")
            args.start = subtract_months(today, int(months))
    if args.backfill:
        args.end = args.end or today - timedelta(days=1)
        if not args.start <= args.end < today:
            parser.error("Use ordered, completed UTC dates")
        if args.batch_days is None:
            args.batch_days = 3
        if args.batch_days < 1 or (
            args.max_batches is not None and args.max_batches < 1
        ):
            parser.error("Batch sizes and limits must be positive")
    if args.live:
        interval = os.getenv("POLL_INTERVAL_SECONDS", "300")
        if not interval.isdecimal() or int(interval) < 1:
            parser.error("POLL_INTERVAL_SECONDS must be positive")
        args.interval = int(interval)
    return args


def main(argv=None):
    args = parse_args(argv)
    if args.check_access:
        return 0 if check_access() else 1
    try:
        with state.polling_lock():
            if args.backfill:
                backfill(args)
                return 0
            history_start = midnight(args.start) if args.live else None
            if args.live:
                print(
                    f"Collecting {github.OWNER}/{github.REPO} every {args.interval}s. "
                    f"Initial history starts {args.start} UTC unless checkpoints exist."
                )
            while True:
                started = time.monotonic()
                success = poll_once(history_start)
                if args.once:
                    return 0 if success else 1
                time.sleep(max(0, args.interval - (time.monotonic() - started)))
    except BlockingIOError:
        print("Another collector is running.", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
