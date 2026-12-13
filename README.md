# Wikipedia Kafka Streaming Lab

A local learning project for collecting Wikipedia Recent Changes with Python, publishing selected events to Kafka, and later processing them with Spark and Delta Lake.

## Current state

**POC status: Complete.** The repository includes Kafka, the Wikimedia producer, deterministic demo fixtures, checkpointed Bronze, Silver, and Gold processing, a Bronze replay command, atomic Spark progress snapshots, and a Streamlit dashboard available through Docker Compose at `http://localhost:8501`. Its four pages are Activity, Page explorer, Pipeline health, and Lifecycle. Activity and Page explorer offer page-scope, wiki, and event-time filters, including all available dates. The active dashboard page refreshes every 10 seconds; Gold and Silver reads are cached for up to 10 seconds. The edit and lifecycle Spark streams independently check for new records on a 15-second processing-time trigger. Live-mode ingestion and dashboard output, demo recovery, replay equivalence, and automated tests have been demonstrated. This completion is for the local learning POC; it is not a sustained throughput or production-readiness guarantee. Further work is optional extension work.

See [PROJECT_OUTLINE.md](PROJECT_OUTLINE.md) for the architecture, data model, POC completion evidence, limitations, and recommended optional extension order.

For a hands-on explanation of the Spark and Delta processing sequence—from Kafka microbatches through Bronze, Silver, Gold, checkpoint recovery, and replay—see the [Spark and Delta walkthrough](SPARK_DELTA_WALKTHROUGH.md).

The implementation plan is kept in the intentionally Git-ignored `notes/` folder for local development.

## Use the Task shortcuts

The repository includes a `Taskfile.yml` with shortcuts for setup, tests, Kafka, demo fixtures, Spark processing, replay, dashboard, and progress inspection. Task 3.53.1 is installed on the Windows host and in the Dev Container image. See the [Task installation guide](https://taskfile.dev/docs/installation) if setting up another machine.

Run Task commands from **host PowerShell** in the project root. Several tasks use `docker compose` to run Spark or demo commands inside the `dev` service; the Dev Container has no Docker CLI. The live producer task also runs on the host and prompts for your Wikimedia contact to construct `WIKI_USER_AGENT` for that run.

Spark tasks explicitly use `/opt/venv/bin/python`, the interpreter with Spark and Delta installed in the Dev Container. When launching commands through a login shell such as `sh -lc`, use that full path too: the container's `/etc/profile` resets `PATH` and may otherwise select the system Python. Direct Compose commands and a normal interactive Bash shell inherit the image's virtual environment path.

```powershell
task --list
task kafka:up
task topic:create:live
task topic:create:lifecycle:live
task dev:up
```

Use separate host PowerShell terminals for the foreground live processes:

```powershell
task producer:live:host
```

```powershell
task spark:live
```

```powershell
task spark:lifecycle:live
```

The producer sends edits and selected lifecycle actions to separate Kafka topics. The edit processor writes Bronze, Silver, and Gold; the lifecycle processor writes its own Bronze and Silver. Each foreground task displays its logs in its own terminal. The producer task prompts for a real email address or project page and does not save it in the Taskfile. Start the dashboard in live mode with `task dashboard:live`.

Before starting a processor, use `docker compose top dev` to check for existing `process.py` and `lifecycle_process.py` processes. Run only one writer for each pipeline and mode. Stop a foreground writer with `Ctrl+C` in its terminal before running another writer or a lifecycle Silver backfill for that mode. A process started in the background has no terminal to interrupt; identify it before stopping it. For the background lifecycle process previously started with its log redirected to `/tmp/lifecycle-process-live.log`, inspect its log with `docker compose exec dev sh -c 'tail -f /tmp/lifecycle-process-live.log'` and stop log viewing with `Ctrl+C`.

Inspect lifecycle progress with `task progress:lifecycle:live` or `task progress:lifecycle:demo`. These commands require the relevant processor to have written its first progress file. `task stack:stop` stops Compose services without deleting volumes.

To try the lifecycle demo, first ensure no demo lifecycle writer is running, then run:

```powershell
task kafka:up
task dev:up
task topic:create:lifecycle:demo
task seed:lifecycle:demo
task spark:lifecycle:demo:once
task progress:lifecycle:demo
```

The seed task publishes a fixture each time it runs. The one-time processor uses the demo lifecycle checkpoint and exits after processing available records.

## Explore the dashboard

The dashboard's **Page scope** choices are **Articles** (namespace 0), **Talk pages** (odd-numbered discussion namespaces), **Other pages** (other known even-numbered namespaces), and **All captured pages** (including events with an unknown namespace). Namespace labels are shown in the top-pages table; custom IDs are displayed numerically when no wiki-specific label is configured. The **Wiki** filter can show one captured wiki or all of them.

The **Event time range** filter offers the last hour, 6 hours, 24 hours, 7 days, or **All available dates**. The all-dates view includes the events currently retained in Gold, not a guarantee of complete history. The dashboard reports the observed Gold time span and warns that it may contain capture gaps. Chart times use UTC; zero-valued minutes mean no captured changes and can also reflect a source or pipeline gap. The displayed Kafka backlog is an estimate from retained Kafka offsets and Spark's saved next offsets, not consumer-group lag.

The **Lifecycle** page displays captured actions alongside edit activity for an article. Filter actions and UTC dates, or search the original title and move destination. In live mode it reads lifecycle Kafka Silver; demo mode also offers a bounded Action API sample. The lifecycle health indicators use the complete lifecycle Silver snapshot and progress, independently of the selected filters.

For a demo, run `task seed:demo:first` and then `task spark:demo:once`. Other useful shortcuts include `task seed:demo:second`, `task spark:demo:once`, `task spark:demo:replay:recovery-check`, `task topic:offsets:live`, `task progress:live`, and `task test`.

The edit and lifecycle processors share Spark setup and Kafka input in
[`spark_runtime.py`](spark_runtime.py). The
[Spark and Delta walkthrough](SPARK_DELTA_WALKTHROUGH.md#code-map) maps the edit
workflow to its transformation and progress modules.

## Run the tests

`task test` invokes pytest for the configured test suite using the producer dependency group and the environment's installed packages. Spark tests can skip when Spark or Java is unavailable. The Spark transformation and replay tests use local Spark and temporary Delta tables; run them from a terminal in the Dev Container, which has Java, Spark, Delta, and pytest installed:

```bash
python -m pytest -v tests/test_process.py
```

These tests use synthetic records and do not connect to Kafka or Wikimedia. They cover event parsing and deduplication, Gold counts for an affected minute, and repeatable replay output. The first Spark run may take longer while the local JVM starts.

An earlier producer and Spark test run reported 31 passing tests. Later focused checks cover additional dashboard, lifecycle, and recovery behavior; see the project outline for recorded evidence.

## Set up the Python development environment

The dependency groups keep service packages separate. For editor imports and local producer, Spark, and test development, sync the groups you need:

```powershell
uv sync --group producer --group spark --group test
```

In VS Code, select `.venv\Scripts\python.exe` as the Python interpreter. This resolves the `pyspark` and `delta` editor imports. To run Spark directly on Windows, install a Java 17 runtime and make sure `java -version` works in the terminal. The project's current Docker Spark target already includes Java 17, so a Dev Container is another option for a consistent Spark runtime.

## Start Kafka

Requirements: Docker Desktop with Compose, Python 3.13, [uv](https://docs.astral.sh/uv/), and [Task 3.53.1](https://taskfile.dev/docs/installation).

From the project directory, start Kafka and wait for its health check:

```powershell
docker compose up -d --wait kafka
docker compose ps
```

Create the live topic if it does not exist:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic wikipedia.recentchange.live --partitions 1 --replication-factor 1 --config retention.ms=259200000 --config retention.bytes=536870912 --config segment.bytes=16777216 --config segment.ms=3600000
```

## Run the producer on the host

Install the producer dependency group:

```powershell
uv sync --group producer
```

The Task shortcut prompts for contact details and starts the producer:

```powershell
task producer:live:host
```

The producer writes selected `enwiki` and `nlwiki` edits to `wikipedia.recentchange.live`. Press `Ctrl+C` to stop it. Its resume cursor and local data stay under the ignored `data/` directory.

To inspect a small sample in another PowerShell window:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:19092 --topic wikipedia.recentchange.live --from-beginning --max-messages 3 --property print.key=true --property print.partition=true --property print.offset=true
```

Stop Kafka when finished:

```powershell
docker compose stop kafka
```
