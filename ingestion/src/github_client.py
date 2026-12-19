import os
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from transformer import parse_time
from urllib3.util.retry import Retry

# Find the repository root directory
PROJECT_ROOT = Path(__file__).resolve().parents[2]

# Load variables from the root .env file
load_dotenv(PROJECT_ROOT / ".env")


API_BASE_URL = "https://api.github.com"


def repository():
    owner = os.getenv("GITHUB_OWNER", "freeCodeCamp")
    repo = os.getenv("GITHUB_REPO", "freeCodeCamp")
    if not re.fullmatch(r"[A-Za-z0-9_-]+", owner):
        raise ValueError("GITHUB_OWNER must be a GitHub account name")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", repo) or repo in {".", ".."}:
        raise ValueError("GITHUB_REPO must be a repository name without owner or URL")
    return owner, repo


OWNER, REPO = repository()


# Retry temporary GitHub API failures.
retry_policy = Retry(
    total=3,
    backoff_factor=2,
    status_forcelist=[500, 502, 503, 504],
    allowed_methods={"GET"},
    respect_retry_after_header=True,
    raise_on_status=False,
)
SESSION = requests.Session()
SESSION.mount("https://api.github.com/", HTTPAdapter(max_retries=retry_policy))


def github_get(url, **kwargs):

    max_retries = 3

    for attempt in range(max_retries + 1):
        try:
            response = SESSION.get(url, **kwargs)

        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
        ) as error:
            if attempt == max_retries:
                raise

            wait_seconds = 5 * (2**attempt)

            print(
                f"Network error: {type(error).__name__}. "
                f"Retrying in {wait_seconds}s "
                f"({attempt + 1}/{max_retries})."
            )

            time.sleep(wait_seconds)
            continue

        if response.status_code not in (403, 429):
            return response

        remaining = response.headers.get("X-RateLimit-Remaining")

        reset = response.headers.get("X-RateLimit-Reset")

        retry_after = response.headers.get("Retry-After")

        error_message = response.text.lower()

        is_rate_limited = (
            response.status_code == 429
            or remaining == "0"
            or "rate limit" in error_message
        )

        if not is_rate_limited:
            return response

        if attempt == max_retries:
            return response

        # COMPUTE WAIT TIME: HONOR Retry-After FIRST
        if retry_after is not None:
            try:
                wait_seconds = max(1, float(retry_after))
            except ValueError:
                wait_seconds = 60 * (2**attempt)

        elif remaining == "0" and reset:
            wait_seconds = max(1, int(reset) - time.time() + 2)

        else:
            wait_seconds = 60 * (2**attempt)

        print(
            f"GitHub rate limit reached. "
            f"Waiting {wait_seconds:.0f}s "
            f"before retry {attempt + 1}/{max_retries}."
        )

        time.sleep(wait_seconds)

    return response


def get_headers():

    token = os.getenv("GITHUB_TOKEN", "").strip()
    if not token:
        raise RuntimeError("GITHUB_TOKEN is missing. Check your .env file.")

    return {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2026-03-10",
        "User-Agent": "open-runs",
    }


def get_rate_limit(response):

    return {
        "limit": response.headers.get("X-RateLimit-Limit"),
        "remaining": response.headers.get("X-RateLimit-Remaining"),
        "reset": response.headers.get("X-RateLimit-Reset"),
        "has_next": "next" in response.links,
    }


def list_workflow_runs(per_page=5, page=1, created=None):

    url = f"{API_BASE_URL}/repos/{OWNER}/{REPO}/actions/runs"

    params = {"per_page": per_page, "page": page}

    if created is not None:
        params["created"] = created

    response = github_get(url, headers=get_headers(), params=params, timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def list_workflow_run_jobs(run_id, attempt_number, per_page=100, page=1):

    url = (
        f"{API_BASE_URL}/repos/{OWNER}/{REPO}/actions/"
        f"runs/{run_id}/attempts/{attempt_number}/jobs"
    )

    params = {"per_page": per_page, "page": page}

    response = github_get(url, headers=get_headers(), params=params, timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def list_deployments(per_page=5, page=1):

    url = f"{API_BASE_URL}/repos/{OWNER}/{REPO}/deployments"

    params = {"per_page": per_page, "page": page}

    response = github_get(url, headers=get_headers(), params=params, timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def list_deployment_statuses(deployment_id, per_page=10, page=1):

    url = f"{API_BASE_URL}/repos/{OWNER}/{REPO}/deployments/{deployment_id}/statuses"

    params = {"per_page": per_page, "page": page}

    response = github_get(url, headers=get_headers(), params=params, timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def get_workflow_run_attempt(run_id, attempt_number):

    url = (
        f"{API_BASE_URL}/repos/{OWNER}/{REPO}/actions/"
        f"runs/{run_id}/attempts/{attempt_number}"
    )

    response = github_get(url, headers=get_headers(), timeout=30)
    response.raise_for_status()

    return response.json(), get_rate_limit(response)


def fetch_run_by_id(run_id):
    owner = OWNER
    repo = REPO

    url = f"https://api.github.com/repos/{owner}/{repo}/actions/runs/{run_id}"

    response = github_get(
        url,
        headers=get_headers(),
        timeout=30,
    )
    response.raise_for_status()

    run = response.json()

    if run["id"] != run_id:
        raise RuntimeError("Wrong GitHub run ID")

    return run


def _runs_in_window(first, last):
    """Split inclusive UTC windows at GitHub's 1,000-result search limit."""
    window = f"{first:%Y-%m-%dT%H:%M:%SZ}..{last:%Y-%m-%dT%H:%M:%SZ}"
    runs = {}
    expected = None
    for page in range(1, 11):
        data, metadata = list_workflow_runs(per_page=100, page=page, created=window)
        count = data.get("total_count")
        if not isinstance(count, int) or count < 0:
            raise RuntimeError(f"{window}: invalid total_count")
        if expected is None:
            expected = count
            if count >= 1000:
                if first == last:
                    raise RuntimeError(f"{window}: too many runs in one second")
                middle = first + timedelta(seconds=(last - first).seconds // 2)
                return _runs_in_window(first, middle) + _runs_in_window(
                    middle + timedelta(seconds=1), last
                )
        elif count != expected:
            raise RuntimeError(f"{window}: total_count changed during pagination")

        batch = data.get("workflow_runs")
        if not isinstance(batch, list):
            raise TypeError(f"{window}: invalid workflow_runs")
        for run in batch:
            if not first <= parse_time(run["created_at"]) <= last:
                raise RuntimeError(f"{window}: run outside requested window")
            if run["id"] in runs:
                raise RuntimeError(f"{window}: overlapping workflow pages")
            runs[run["id"]] = run
        if not metadata["has_next"]:
            if len(runs) != expected:
                raise RuntimeError(f"{window}: expected {expected}, received {len(runs)}")
            return list(runs.values())
    raise RuntimeError(f"{window}: unexpected pagination")


def collect_runs_between(start, end):
    """Collect UTC days and retain only runs inside the requested interval."""
    day = datetime.combine(start.astimezone(timezone.utc).date(), datetime.min.time(), timezone.utc)
    runs = []
    while day <= end:
        next_day = day + timedelta(days=1)
        batch = _runs_in_window(day, next_day - timedelta(seconds=1))
        print(f"{day.date()}: {len(batch)} runs collected", flush=True)
        runs.extend(run for run in batch if start <= parse_time(run["created_at"]) <= end)
        day = next_day
    return runs


MAX_PAGES = 100


def get_all_statuses(deployment_id):

    statuses = []
    page = 1

    while True:
        batch, metadata = list_deployment_statuses(
            deployment_id=deployment_id,
            per_page=100,
            page=page,
        )

        statuses.extend(batch)

        if not metadata["has_next"]:
            break

        page += 1

    return statuses


def discover_deployments(start, scan_start):
    """
    Scan deployment pages until records are older
    than the requested cutoff.

    Fail if the observed newest-first ordering changes.
    """
    discovered = {}
    seen_ids = set()
    previous_created = None

    for page in range(1, MAX_PAGES + 1):
        batch, metadata = list_deployments(
            per_page=100,
            page=page,
        )

        if not isinstance(batch, list):
            raise TypeError("Invalid GitHub deployments response")

        if not batch and metadata["has_next"]:
            raise RuntimeError("Empty page with additional pages reported")

        reached_cutoff = False

        for deployment in batch:
            deployment_id = deployment["id"]
            created_at = parse_time(deployment["created_at"])

            # Prevent unnoticed pagination overlap.
            if deployment_id in seen_ids:
                raise RuntimeError(f"Duplicate deployment ID: {deployment_id}")

            seen_ids.add(deployment_id)

            # We observed newest-first API ordering.
            # Abort rather than silently skip records
            # if the ordering is different.
            if previous_created is not None and created_at > previous_created:
                raise RuntimeError(
                    "Deployment ordering changed. Cannot safely stop at cutoff."
                )

            previous_created = created_at

            if created_at < start:
                reached_cutoff = True

            if start <= created_at <= scan_start:
                discovered[deployment_id] = deployment

        print(f"Page {page}: {len(batch)} deployments")

        if reached_cutoff or not metadata["has_next"]:
            return discovered

    raise RuntimeError(
        "Deployment page safety limit reached. Watermark was not advanced."
    )


def iter_jobs(run_id, attempt):
    seen_ids = set()
    page = 1
    while True:
        data, metadata = list_workflow_run_jobs(
            run_id, attempt, per_page=100, page=page
        )
        jobs = data["jobs"]
        if not jobs and metadata["has_next"]:
            raise RuntimeError(
                f"run {run_id}, attempt {attempt}: empty job page {page} with more pages reported"
            )
        for job in jobs:
            job_id = job["id"]
            if job_id in seen_ids:
                raise RuntimeError(f"run {run_id}, attempt {attempt}: duplicate job ID {job_id}")
            seen_ids.add(job_id)
            yield job
        if not metadata["has_next"]:
            return
        page += 1
