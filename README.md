# Wikipedia Kafka Streaming Lab

A local learning project for collecting Wikipedia Recent Changes with Python, publishing selected events to Kafka, and later processing them with Spark and Delta Lake.

## Current state

The repository currently includes the Kafka service and the Python Wikimedia producer. The producer can filter events, publish them to Kafka, and resume with a saved source cursor. Spark processing, the fixture producer, the dashboard, and their Docker services are still planned work; the Dockerfile refers to files that have not been created yet.

The implementation plan is kept in the intentionally Git-ignored `notes/` folder for local development.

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
