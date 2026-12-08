# Wikipedia Kafka Streaming Lab

A local learning project for collecting Wikipedia Recent Changes with Python, publishing selected events to Kafka, and later processing them with Spark and Delta Lake.

## Current state

The repository includes Kafka, the Wikimedia producer, deterministic demo fixtures, checkpointed Bronze, Silver, and Gold processing, a Bronze replay command, and atomic Spark progress snapshots. An isolated run in the Zed Dev Container produced 8 Bronze records, 5 unique Silver events, and 4 Gold groups totaling 5 changes and 1 bot change. The replay matched streaming Silver and Gold exactly and produced the same results when run again. Valid-event and invalid-only batches also confirmed progress-offset updates. A dashboard remains to be implemented.

See [PROJECT_OUTLINE.md](PROJECT_OUTLINE.md) for the architecture, data model, current implementation status, validation evidence, and remaining milestones.

The implementation plan is kept in the intentionally Git-ignored `notes/` folder for local development.

## Set up the Python development environment

The dependency groups keep service packages separate. For editor imports and local producer, Spark, and test development, sync the groups you need:

```powershell
uv sync --group producer --group spark --group test
```

In VS Code, select `.venv\Scripts\python.exe` as the Python interpreter. This resolves the `pyspark` and `delta` editor imports. To run Spark directly on Windows, install a Java 17 runtime and make sure `java -version` works in the terminal. The project's current Docker Spark target already includes Java 17, so a Dev Container is another option for a consistent Spark runtime.

## Start Kafka

Requirements: Docker Desktop with Compose, Python 3.13, and [uv](https://docs.astral.sh/uv/).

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

Set a descriptive Wikimedia user agent with your own contact address, then run the producer:

```powershell
$env:LAB_MODE = "live"
$env:BOOTSTRAP_SERVERS = "localhost:9092"
$env:WIKI_USER_AGENT = "WikipediaKafkaLab/0.1 (contact: your-email@example.com)"
uv run --group producer python producer.py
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
