# Wikipedia Kafka Streaming Lab — Project Outline

- **Status date:** 2026-12-08
- **Project type:** Local, hands-on data engineering learning project
- **Cloud cost target:** €0. Docker, Python packages, Spark connector artifacts, and the optional live Wikimedia feed require internet access.

## 1. Purpose

This project demonstrates how to collect public Wikipedia Recent Changes, move events through a local streaming pipeline, and turn the raw messages into useful activity metrics.

The pipeline uses a Python producer to read Wikimedia EventStreams and publish selected events to Apache Kafka. Spark Structured Streaming consumes Kafka records and writes them to Delta Lake in three layers:

1. **Bronze** preserves each Kafka record, including its raw JSON payload.
2. **Silver** parses valid events, applies the lab's filters, and keeps one canonical row per event ID.
3. **Gold** stores event counts by UTC minute, wiki, page title, and change type.

The completed learning path will also include an isolated replay from Bronze, a dashboard for activity and pipeline health, and demonstrations of restart and recovery behavior.

## 2. Learning objectives

The lab is designed to make these concepts concrete:

- Kafka topics, keys, partitions, offsets, retention, and broker connectivity.
- Streaming ingestion from an HTTP Server-Sent Events source.
- Resume cursors, transient retries, message delivery acknowledgements, and duplicate delivery.
- Spark Structured Streaming microbatches and durable checkpoints.
- Delta Lake append and `MERGE` operations.
- Bronze/Silver/Gold data modeling and raw-data preservation.
- Event time versus processing/receipt time, late events, and UTC aggregation.
- Idempotency and recovery when a process fails between independent table writes.
- Reproducible fixtures, isolated replay, and evidence-based validation.
- Local container-based development with Python, Java, Kafka, and Spark.

## 3. Scope and boundaries

### Included

- A local Apache Kafka broker managed with Docker Compose.
- A live producer for the public Wikimedia Recent Changes stream.
- Deterministic synthetic events for repeatable exercises without depending on live traffic.
- A local Spark and Delta processing pipeline.
- A future dashboard and a separate Bronze replay workflow.
- A Dev Container that provides a consistent Linux-based Python/Spark development environment.

### Not included

- A highly available or production Kafka cluster. The current broker is a single local broker with replication factor 1.
- Cloud deployment, cloud storage, or cloud-managed Kafka.
- A guarantee of exactly-once delivery across Wikimedia, Kafka, Spark, and separate Delta tables. The design instead uses acknowledgements, checkpoints, stable transaction identities, event IDs, and repeat-safe upserts to converge after retries.
- A promise that Wikimedia can replay events indefinitely. Recovery from an old source cursor depends on upstream retention; Kafka retention and the local Bronze archive have separate limits.

## 4. Architecture

```mermaid
flowchart LR
    W[Wikimedia EventStreams] --> P[Python SSE producer]
    F[Deterministic fixture publisher] --> K[Kafka demo topic]
    P --> KL[Kafka live topic]
    K --> S[Spark Structured Streaming]
    KL --> S
    S --> B[Bronze Delta: raw Kafka records]
    S --> L[Silver Delta: valid unique events]
    L --> G[Gold Delta: minute-level counts]
    B -. planned isolated rebuild .-> R[Replay output]
    G -. planned read-only source .-> D[Streamlit dashboard]
    K -. planned backlog view .-> D
    KL -. planned backlog view .-> D
```

The demo and live modes use separate Kafka topics and local data roots. The streaming job writes each nonempty Kafka batch to Bronze first, then updates Silver and Gold when that batch contains valid events. Replay is planned to read Bronze directly and write to a separate destination so it cannot overwrite streaming tables or checkpoints.

## 5. Technology choices

| Area | Current choice | Role |
| --- | --- | --- |
| Python | Python 3.13 | Producer, fixtures, and Spark application code |
| Dependency management | uv with a committed lockfile | Reproducible, separately grouped dependencies |
| Source | Wikimedia Recent Changes EventStreams over HTTPS SSE | Live public event stream |
| Producer | HTTPX, `httpx-sse`, `confluent-kafka`, Tenacity | Read, filter, publish, resume, and retry transient failures |
| Broker | Apache Kafka 4.1.1 in single-node KRaft mode | Local durable log and offset management |
| Processing | PySpark 4.0.1 and Java 17 | Checkpointed stream processing and transformations |
| Kafka connector | Spark Kafka connector 4.0.1 for Scala 2.13 | Spark's Kafka source integration |
| Storage | Delta Lake 4.0.0 on local disk | Bronze, Silver, and Gold tables |
| Planned dashboard | Streamlit, pandas, and `deltalake` | Read Gold and display Kafka/pipeline health |
| Local runtime | Docker Compose and Dev Containers | Run Kafka and develop in a consistent environment |
| Tests | pytest | Producer retry, event-handling, and cursor behavior |

Dependency groups keep producer, Spark, dashboard, and test packages separate. The dashboard dependencies and Docker target are present, but the dashboard application itself is not implemented yet.

## 6. Event and table contracts

### Kafka

- Topic names are `wikipedia.recentchange.demo` and `wikipedia.recentchange.live`.
- The producer uses `wiki:title` as the Kafka message key, for example `enwiki:Kafka`.
- The message value is the event JSON received from Wikimedia, or the fixture JSON in demo mode.
- The producer adds a `received_at` header for the time the selected event was published by the local producer.
- The current topics use one partition. Kafka's partition offset identifies a local delivery; it is not the Wikimedia resume cursor or the event's business identity.

### Bronze

One row represents one Kafka record. Bronze retains the raw JSON even if it is malformed or later filtered out. The current schema includes:

`topic`, `partition`, `offset`, `message_key`, `kafka_ts`, `received_at`, `raw_json`, and `bronze_at`.

Repeated deliveries can therefore appear as separate Bronze rows at separate Kafka offsets.

### Silver

One row represents one accepted canonical event. The current columns include:

`event_id`, `event_time`, `wiki`, `title`, `change_type`, `is_bot`, `received_at`, `topic`, `partition`, and `offset`.

The normalizer:

- Parses JSON using an explicit schema.
- Prefers `meta.dt` for event time and falls back to a valid Unix `timestamp`.
- Prefers `meta.id` for the event ID; when absent, it constructs an ID such as `rc:nlwiki:3004` from the wiki and numeric event ID.
- Keeps the configured wikis (`enwiki`, `nlwiki`) and change types (`edit`, `new`), excludes canary events, and requires an ID, time, and nonblank title.
- Defaults a missing `bot` value to `false`.
- Resolves duplicate IDs in a batch deterministically by keeping the lowest partition and then lowest offset.
- Uses a Delta merge keyed by `event_id` so a previously stored event is not inserted again.

### Gold

One row represents one UTC minute and one combination of wiki, title, and change type:

`minute_utc`, `wiki`, `title`, `change_type`, `changes`, and `bot_changes`.

For each group affected by a new batch, the application recomputes counts from all matching Silver rows and merges the resulting absolute totals into Gold. This supports late events and avoids incrementing totals again when a batch is retried.

## 7. Delivery, retry, and recovery behavior

### Producer behavior

- Live mode requires a descriptive `WIKI_USER_AGENT`.
- Selected events are published to Kafka, and the producer waits for the delivery callback before moving the in-memory Wikimedia cursor past that event.
- The cursor is periodically written to `data/live/source_cursor.json` using an atomic JSON write. A process crash can cause a small overlap because the file is saved periodically; Silver deduplication handles repeated event IDs.
- Malformed messages and events intentionally excluded by the producer filters are treated as handled so the source cursor can advance. SSE error events interrupt the stream.
- Tenacity retries connection/SSE interruptions and HTTP 408, 429, and 5xx responses with exponential jitter. A numeric `Retry-After` can lengthen the wait. Other HTTP failures and Kafka delivery failures terminate the producer.

### Spark and Delta behavior

- On the first run for a mode, Spark starts from the earliest retained Kafka offsets. Later runs resume from the checkpoint under that mode's data root.
- Bronze appends use a stable transaction application ID and Spark's batch ID as the Delta transaction version. If intentionally starting from a fresh checkpoint while reusing the same Bronze table, the transaction namespace must also be considered; the code supports `BRONZE_TXN_APP_ID` for a deliberate new namespace.
- Silver is keyed by event ID. Gold is merged by its four grouping keys.
- Bronze, Silver, and Gold commit independently; there is no single transaction spanning all three tables. If a failure occurs between writes, a retried batch is expected to converge through the Bronze transaction identity, Silver event-ID merge, and absolute Gold recomputation.
- Keep one Spark writer per mode/checkpoint at a time. The continuous job and `--once` share the same checkpoint and output paths.
- Do not delete only a checkpoint and restart against the same output state without understanding reused batch IDs and Delta transaction identities. Use an isolated output/checkpoint for a rebuild.

## 8. Runtime configuration and local data

| Setting | Default/current behavior |
| --- | --- |
| `LAB_MODE` | `live`; choose `demo` for fixtures |
| `BOOTSTRAP_SERVERS` | `localhost:9092` on the host; Compose's dev service sets `kafka:19092` |
| `DATA_DIR` | `data`; mode-specific state is stored below `data/<mode>/` |
| `WIKI_USER_AGENT` | Required for live producer mode; include a real contact address in your own local value |
| `SPARK_IVY_DIR` | Optional override for Spark's local Maven artifact cache; Compose uses `/ivy` |
| `BRONZE_TXN_APP_ID` | Optional override for the stable per-topic Bronze transaction namespace |

Local event data, cursor files, checkpoints, Delta tables, and local implementation notes are excluded from Git. Raw Wikimedia payloads can contain usernames, edit comments, and other metadata; keep the topic and Bronze data local and use synthetic fixtures or aggregate results for public examples.

## 9. Repository layout

| Path | Purpose and status |
| --- | --- |
| `config.py` | Mode, topic, connection, filter, data-root, and JSON helper configuration |
| `producer.py` | Live Wikimedia SSE producer and Kafka publisher |
| `seed.py` | Deterministic demo fixture publisher, including a `crash` fixture option |
| `process.py` | Kafka-to-Bronze/Silver/Gold Spark Structured Streaming job; supports continuous mode and `--once` |
| `tests/test_producer.py` | pytest checks for retry rules, SSE event handling, and cursor recovery behavior |
| `pyproject.toml`, `uv.lock` | Python constraints, dependency groups, and locked dependencies |
| `Dockerfile` | Producer, Spark, Dev Container, and planned dashboard build targets |
| `compose.yaml` | Kafka and development services; producer/Spark/dashboard service orchestration is not yet configured here |
| `.devcontainer/devcontainer.json` | Dev Container configuration; confirmed working with Zed |
| `README.md` | Short introduction and current Windows/PowerShell setup instructions |
| `notes/Wikipedia_Kafka_Streaming_Lab.md` | Detailed local implementation guide; intentionally ignored by Git |
| `PROJECT_OUTLINE.md` | Shareable summary of the project's purpose, architecture, state, and completion goals |

## 10. Current implementation status

### Implemented and exercised

- Python 3.13, uv dependency groups, and a lockfile.
- Single-node Kafka in Docker Compose, with distinct host and container listeners, a persistent volume, and a health check.
- A Zed Dev Container with Python 3.13, uv, Java 17, PySpark, Delta, and access to Kafka at `kafka:19092`.
- Live producer publishing, producer-side filtering, retry classification, cursor persistence, and a bounded live restart/resume demonstration.
- Deterministic `first` and `second` demo fixtures, including a repeated event, a late event, an event without `meta.id`, and invalid JSON.
- Checkpointed Spark ingestion to Bronze, Silver normalization/deduplication, and Gold aggregation/upserts.
- A bounded producer pytest suite: 26 cases have been reported passing. It does not test a real live reconnect or full Spark pipeline as an automated test suite.
- An isolated Spark run over the demo stream: 8 Bronze rows, 5 unique Silver events, and 4 Gold groups with 5 total changes and 1 bot change.
- A late-event check that updated the affected Gold bucket in its original UTC minute.
- Repeated Silver and Gold writes that preserved the same final counts.

These are recorded results from user-run commands in the local development environment. The full checks were not rerun as part of writing this outline.

### Not implemented or not yet demonstrated

- `process.py --replay <name>` to rebuild Silver and Gold from Bronze into a separate named output directory. Manual isolated processing has been exercised, but the repeatable replay command and formal output comparison are not implemented.
- `dashboard.py` and dashboard behavior. The dashboard dependency group and Docker target exist, but the target cannot build until the application file exists.
- A persisted Spark progress snapshot for the dashboard to compare processed offsets with Kafka's available offsets. The dashboard's planned backlog display depends on this progress information.
- A controlled failure after a Bronze commit followed by a checkpoint-preserving restart. The `seed.py crash` fixture exists; the full crash/recovery exercise remains to be demonstrated.
- A full build and run of the producer/Spark/dashboard application images. The current Compose file defines Kafka and the dev service, not separate producer, Spark, or dashboard services.
- A complete live showcase with a deliberately stopped Spark consumer, observed Kafka backlog growth, and catch-up after restart.
- Automated Spark transformation/integration tests and a formal comparison proving that a named Bronze replay matches streaming Silver and Gold.

## 11. Recorded validation evidence

The following observations have been recorded during incremental development:

| Check | Observed result | Limit |
| --- | --- | --- |
| Kafka broker and topics | Broker became healthy; demo, live, and smoke-test topics were inspected. | Local single-broker setup only. |
| Kafka console round trip | A console message and a Python-produced message were read back with expected keys, payloads, partition, and offset. | Does not establish app image builds. |
| Live producer | A bounded Wikimedia capture published a RecentChange event. After restart the producer logged `resuming=True` and received HTTP 200. | Bounded restart demonstration, not a long outage or source-gap reconciliation test. |
| Dev Container | Python/uv versions, PySpark and Delta imports, Java runtime, and Kafka metadata were checked in Zed. | Does not establish a clean rebuild on another computer. |
| Producer tests | 26 pytest cases passed for retry classification, `Retry-After`, selected/skipped SSE events, and simulated cursor resume. | No full live-network retry test; no automated Spark pipeline suite. |
| Demo fixture | `first` produced two records; `second` produced four, including duplicate, late, new-page, and malformed-JSON examples. | The `crash` fixture has not yet been used for a recovery acceptance run. |
| Spark/Delta demo | Bronze 8, Silver 5, Gold 4 groups, totals 5 changes and 1 bot change. | Local demo evidence; the named Bronze replay comparison remains unimplemented. |
| Late-event correction | The affected `enwiki / Kafka / edit` group changed from one to two events in the original 21:19 UTC minute. | Demonstrated with local fixtures, not a long-running production feed. |

## 12. Remaining implementation plan

### Milestone 1 — Isolated Bronze replay

Add `process.py --replay <name>` that reads the existing Bronze Delta table, applies the same normalization and deduplication, and writes Silver and Gold below a replay-specific directory. Replay must not use or overwrite the streaming checkpoint or streaming Silver/Gold paths.

**Acceptance criteria:**

- A `baseline` replay produces the same Silver event IDs and Gold grouping keys/counts as the streaming output for the captured demo input.
- Repeating the same replay name is safe and leaves the same results.
- The replay does not change the streaming checkpoint, Bronze, Silver, or Gold.

### Milestone 2 — Pipeline progress and dashboard

Write a small atomic progress snapshot only after the full batch has successfully updated Bronze, Silver, and Gold. Include enough information to identify each partition's last fully processed offset, batch completion time, latest source event time, and useful batch counts. Then implement `dashboard.py` to read committed Gold data and this progress snapshot, and to query Kafka's retained offset bounds without joining Spark's consumer group.

**Acceptance criteria:**

- Dashboard charts show recent changes and most-edited pages from Gold.
- A zero-activity period is distinguishable from a stopped Spark job using freshness/progress information.
- Kafka backlog is presented as an approximation based on retained Kafka offsets and the last fully processed Spark offsets; its assumptions are documented.
- Dashboard reads do not modify Spark's consumer offsets or join its consumer group.
- Dashboard image builds and the app opens in a browser.

### Milestone 3 — Deterministic recovery demonstration

Run the demo on isolated or resettable state. Publish fixtures, process them, inject a failure after Bronze commits, then restart Spark with its existing checkpoint and verify convergence. Run the named Bronze replay and compare its output with the streaming tables.

**Acceptance criteria:**

- The crash case does not create duplicate Silver event IDs or inflate Gold counts after recovery.
- Bronze preserves each Kafka delivery that was actually published.
- Replay and streaming outputs agree on event IDs, Gold keys, and totals.
- Results and exact commands are recorded without relying on expected counts alone.

### Milestone 4 — End-to-end live showcase

Run the producer, Kafka, Spark, and dashboard together for a bounded period. Stop Spark while producer and Kafka continue, observe backlog growth, then restart Spark and observe catch-up from the checkpoint. Stop services cleanly and verify that the documented local state can resume as intended.

**Acceptance criteria:**

- The live producer connects with an appropriate user agent and publishes selected events.
- Dashboard freshness and backlog react to the Spark pause and recovery.
- Spark resumes from the existing checkpoint and catches up while the required Kafka offsets remain retained.
- Any limits caused by Kafka retention, Wikimedia cursor availability, or local disk are stated.

## 13. Definition of done

The core learning project is complete when:

1. A developer can follow the repository README and outline to start the local environment.
2. The deterministic demo can be run repeatedly on isolated state and produces explained Bronze, Silver, and Gold results.
3. The controlled interruption and restart exercise demonstrates repeat-safe recovery.
4. A Bronze replay reconstructs curated results equivalent to the streaming output without touching streaming state.
5. The dashboard displays activity and useful pipeline-health signals, including a clearly qualified backlog measure.
6. Automated producer tests pass, Spark transformation/replay checks cover the important data rules, and the application images used by the documented workflow build successfully.
7. Documentation distinguishes completed evidence from planned behavior and explains the single-broker/local-retention limitations.

## 14. Optional follow-up experiments

After the core project is complete, the lab can be extended with:

- A topic with multiple partitions and a comparison of key choices and partition skew.
- A second independent Kafka consumer to compare consumer-group progress with Spark checkpointing.
- A watermark-based late-event policy compared with the current recomputation of affected Gold groups.
- Controlled producer rates and different `maxOffsetsPerTrigger` values to explore backpressure and catch-up time.
- Producer heartbeats, reconnect counts, parse-error metrics, and latency percentiles.
- Export of a bounded sample for a separate Databricks learning exercise.

These extensions are experiments, not prerequisites for the local project's definition of done.
