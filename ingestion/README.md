# GitHub Actions ingestion into Kafka

The Python collector reads workflow runs, jobs and deployments from the GitHub REST API for the repository configured in the root `.env`. The default example is [freeCodeCamp/freeCodeCamp](https://github.com/freeCodeCamp/freeCodeCamp).

| Kafka topic | Message key | Payload |
| --- | --- | --- |
| `builds` | `run_id:attempt_number` | One workflow attempt and its status |
| `tests` | GitHub job ID | Job execution and result, at job level rather than individual test level |
| `deployments` | Deployment ID | Deployment details and available status history |

## Start with Docker

Follow the [root setup guide](../README.md#quick-start) to configure `GITHUB_OWNER`, `GITHUB_REPO`, `GITHUB_TOKEN` and service credentials. Run all commands from the repository root. To start just the collector and Kafka services, run:

```sh
docker compose up -d --build kafka-topics-init github-collector kafka-ui
docker compose logs -f github-collector
```

Check the topics in [Kafka UI](http://localhost:8085). Repositories without deployments can have an empty deployment topic. Press Ctrl+C to leave the logs. Stop the collector with `docker compose stop github-collector`.

On a fresh database, live mode scans two calendar months of workflow history by default, saving progress after each complete UTC day. It then processes deployments. GitHub rate limits can extend the initial scan to several hours. Each stream resumes independently. Set `BACKFILL_MONTHS` and `POLL_INTERVAL_SECONDS` to change the initial window and the default 300-second interval.

## Run the collector locally

Use Python 3.10 or later. The following commands use PowerShell. On Linux or macOS, activate the environment with `source .venv/bin/activate`.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r ingestion/requirements.txt
python ingestion/src/main.py --help
```

Set `KAFKA_BOOTSTRAP_SERVERS=localhost:9092` in the root `.env`. The container uses `kafka:19092` internally. Stop the containerized collector before running Python. Use the root Compose file so Kafka uses the same repository-specific data as the full platform.

```sh
docker compose stop github-collector
docker compose up -d kafka kafka-topics-init kafka-ui
```

Check first that `GITHUB_TOKEN` can read workflow runs and deployments. This makes one small request per endpoint and needs no Kafka or SQLite. It returns exit code 0 only when both checks succeed.

```sh
python ingestion/src/main.py --check-access
```

Choose one command. Each mode publishes to Kafka and writes local SQLite state.

```sh
# One incremental scan, suitable for an external scheduler
python ingestion/src/main.py --once

# Initial history followed by periodic scans until Ctrl+C
python ingestion/src/main.py --live

# Historical data through yesterday UTC
python ingestion/src/main.py --backfill

# One three-day batch with a local log
python ingestion/src/main.py --backfill --start 2026-11-01 --end 2026-11-03 --batch-days 3 --max-batches 1
```

On an empty database, `--once` scans 48 hours of workflows and seven days of deployments. It creates checkpoints, so start with `--live` if you want the full initial history. Later scans overlap the previous checkpoint by 15 minutes and revisit unfinished workflows and watched deployments. A failed one-shot scan returns exit code 1. A lock conflict returns 2. Live mode retries failed streams on the next cycle.

## Checkpoints and replay

Both modes share `ingestion/state/owner-<owner>/repo-<repo>/collector.db`. SQLite stores payload hashes after Kafka acknowledges delivery. A crash between acknowledgement and checkpointing can cause duplicate delivery. Consumers should deduplicate by message key. Keep Kafka data and SQLite state together. An existing checkpoint will not automatically refill an empty broker.

Use [kafka_history.py](history/kafka_history.py) to share snapshots. The team's optional archive contains 30,494 messages across 7,441 builds, 22,747 jobs and 306 deployments. It is distributed separately. For replay, follow the [archive setup](../README.md#reference-dataset) and keep the collector stopped.

```sh
# Replay only into an empty broker for the matching repository
python ingestion/history/kafka_history.py replay ingestion/history/github-actions-history.zip

# Export retained messages to a new archive
python ingestion/history/kafka_history.py export ingestion/history/snapshot.zip
```

Replay does not reconstruct the collector database. Keep the database, logs and lock files local.

## Explore the code

The [demo notebook](notebooks/ingestion_demo.ipynb) illustrates all three message types without publishing to Kafka. Install `ipykernel` in the virtual environment and select it as the notebook kernel. The offline demo uses in-memory examples and reads the archive if available. It also accepts the older `ingestion/state/handoff/` location. Enable `LIVE_GITHUB` for API calls.

| File | Responsibility |
| --- | --- |
| [main.py](src/main.py) | Collection modes, event selection and publishing |
| [github_client.py](src/github_client.py) | API requests, pagination, retries and rate limits |
| [transformer.py](src/transformer.py) | JSON payloads, job durations and status history |
| [producer.py](src/producer.py) | UTF-8 serialization and Kafka acknowledgements |
| [state.py](src/state.py) | Hashes, checkpoints, watched records and locking |

## Historical coverage and limitations

The November 2026 freeCodeCamp backfill tests recorded 30,485 distinct SQLite keys across 7,438 builds, 22,744 jobs and 303 deployments. These counts measure checkpointed keys, not Kafka retention.

The team verified **57 of 61 days** from September 17 through November 16, 2026. October 5, 6, 7 and 15 remain unverified. Earlier GitHub responses indicated activity, but subsequent filtered requests returned no runs. The collector rejected an inconsistent response on October 5 (`expected 12, received 0`). Treat those dates as gaps in coverage.

Long-running workflows, interruptions that outlast API data availability and changes to older deployments outside the watch window need further validation.
