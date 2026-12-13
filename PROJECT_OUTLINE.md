# Wikipedia Kafka Streaming Lab — Project Outline

- **Status date:** 2026-12-10
- **POC status:** Complete; remaining work is optional extension work.
- **Project type:** Local, hands-on data engineering learning project
- **Cloud cost target:** €0. Docker, Python packages, Spark connector artifacts, and the optional live Wikimedia feed require internet access.

## 1. Purpose

This project demonstrates how to collect public Wikipedia Recent Changes, move events through a local streaming pipeline, and turn the raw messages into useful activity metrics.

The pipeline uses a Python producer to read Wikimedia EventStreams and publish selected events to Apache Kafka. Spark Structured Streaming consumes Kafka records and writes them to Delta Lake in three layers:

1. **Bronze** preserves each Kafka record, including its raw JSON payload.
2. **Silver** parses valid events, applies the lab's filters, and keeps one canonical row per event ID.
3. **Gold** stores event counts by UTC minute, wiki, namespace, page title, and change type.

The POC is complete against the local learning-project goals below. The Bronze-to-Gold stream, isolated replay, and read-only dashboard are implemented; live flow and checkpoint-preserving recovery have been demonstrated. A measured 8m20s live sample showed backlog and event age falling, but it does not establish a sustained throughput or freshness guarantee. Remaining ideas are optional extensions, not acceptance blockers.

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
- A separate Bronze replay workflow, which is implemented and validated for the recorded demo snapshot.
- A read-only Streamlit dashboard for activity and pipeline health, available as a Docker Compose service.
- A Dev Container that provides a consistent Linux-based Python/Spark development environment.
- A Taskfile with repeatable shortcuts for host and Compose-managed development workflows.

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
    B --> R[Named replay output]
    G --> D[Read-only Streamlit dashboard]
    L --> D
    K -. Kafka watermark query .-> D
    KL -. Kafka watermark query .-> D
```

The demo and live modes use separate Kafka topics and local data roots. The streaming job writes each nonempty Kafka batch to Bronze first, then updates Silver and Gold when that batch contains valid events. The implemented replay command reads Bronze directly and writes to a separate named destination, leaving streaming tables and checkpoints on their own paths.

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
| Dashboard | Streamlit, pandas, and `deltalake` | Explore Gold activity and event-level Silver revisions/size changes, show pipeline health; refresh the active page every 10 seconds with Gold and Silver reads cached for up to 10 seconds |
| Local runtime | Docker Compose and Dev Containers | Run Kafka and develop in a consistent environment |
| Task runner | Task 3.53.1 and `Taskfile.yml` | Repeatable shortcuts for setup, Kafka, demo, Spark, dashboard, and progress tasks |
| Tests | pytest | Producer retry, event-handling, and cursor behavior |

Dependency groups keep producer, Spark, dashboard, and test packages separate. The dashboard application and Docker target are implemented, and Compose starts the dashboard with a read-only mount of the shared local data folder. The Dev Container image installs Task 3.53.1. Run Task shortcuts from host PowerShell because the Compose-backed Spark, fixture, Kafka, and dashboard tasks invoke Docker Compose; the live producer task prompts for a contact and launches the host producer.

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

`event_id`, `event_time`, `wiki`, `title`, `change_type`, nullable `namespace`, `is_bot`, nullable `length_old`, `length_new`, `revision_old`, `revision_new`, `is_minor`, `size_delta_bytes`, `received_at`, `topic`, `partition`, and `offset`.

The normalizer:

- Parses JSON using an explicit schema.
- Prefers `meta.dt` for event time and falls back to a valid Unix `timestamp`.
- Prefers `meta.id` for the event ID; when absent, it constructs an ID such as `rc:nlwiki:3004` from the wiki and numeric event ID.
- Keeps the configured wikis (`enwiki`, `nlwiki`) and change types (`edit`, `new`), excludes canary events, and requires an ID, time, and nonblank title.
- Defaults a missing `bot` value to `false`.
- Preserves missing `minor`, size, and revision fields as null. It calculates `size_delta_bytes` only for an edit with both lengths, as `length_new - length_old`; a page creation keeps its initial `length_new` and has no edit-size delta.
- Resolves duplicate IDs in a batch deterministically by keeping the lowest partition and then lowest offset.
- Uses a Delta merge keyed by `event_id` so a previously stored event is not inserted again.

### Gold

One row represents one UTC minute and one combination of wiki, namespace, title, and change type:

`minute_utc`, `wiki`, nullable `namespace`, `title`, `change_type`, `changes`, and `bot_changes`.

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
- Silver is keyed by event ID. Gold is merged by its five grouping keys: minute_utc, wiki, namespace, title, and change_type.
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
| `producer.py` | Live Wikimedia SSE connection, filtering, retries, and cursor |
| `kafka_delivery.py` | Kafka producer configuration and acknowledged delivery shared with demo seeds |
| `seed.py` | Deterministic demo fixture publisher, including a `crash` fixture option |
| `process.py` | Edit microbatch orchestration, Delta writes, and replay CLI |
| `lifecycle_process.py` | Lifecycle microbatch orchestration and Silver backfill CLI |
| `spark_runtime.py` | Spark session configuration and Kafka source shared by both processors |
| `edit_transforms.py` | Edit normalization and deduplication, page activity summaries, and Gold aggregation |
| `batch_progress.py` | Edit batch timing, Kafka offset sampling, and atomic progress snapshots |
| `tests/test_producer.py` | pytest checks for retry rules, SSE event handling, and cursor recovery behavior |
| `tests/test_process.py` | Local Spark tests for normalization, Gold aggregation, and repeatable Bronze replay |
| `pyproject.toml`, `uv.lock` | Python constraints, dependency groups, and locked dependencies |
| `dashboard.py` | Read-only Gold activity, Silver revision/size views, Spark freshness, and approximate Kafka backlog dashboard |
| `Dockerfile` | Producer, Spark, Dev Container, and dashboard build targets |
| `compose.yaml` | Kafka, development, and dashboard services. Task shortcuts run the producer on the host and Spark/fixtures through the Compose `dev` service. |
| `Taskfile.yml` | Repeatable one-line setup, test, Kafka, demo, Spark, replay, dashboard, and progress commands |
| `.devcontainer/devcontainer.json` | Dev Container configuration; confirmed working with Zed |
| `README.md` | Short introduction and current Windows/PowerShell setup instructions |
| `SPARK_DELTA_WALKTHROUGH.md` | Junior-level, step-by-step explanation of the Spark/Delta call flow, table writes, retry behavior, and replay |
| `notes/Wikipedia_Kafka_Streaming_Lab.md` | Detailed local implementation guide; intentionally ignored by Git |
| `PROJECT_OUTLINE.md` | Shareable summary of the project's purpose, architecture, state, and completion goals |

## 10. Current implementation status

### Implemented and exercised

- Python 3.13, uv dependency groups, and a lockfile.
- Single-node Kafka in Docker Compose, with distinct host and container listeners, a persistent volume, and a health check.
- A Zed Dev Container with Python 3.13, uv, Java 17, PySpark, Delta, Task 3.53.1, and access to Kafka at `kafka:19092`.
- Task shortcuts for host PowerShell and Compose-managed commands. `task producer:live:host` prompts for contact information and runs the live producer; `task spark:live` runs Spark through Compose in the `dev` service. Run these tasks from the host, where Docker Compose is available.
- Live producer publishing, producer-side filtering, retry classification, cursor persistence, and a bounded live restart/resume demonstration.
- Deterministic `first` and `second` demo fixtures, including a repeated event, a late event, an event without `meta.id`, and invalid JSON.
- Checkpointed Spark ingestion to Bronze, Silver normalization/deduplication, and Gold aggregation/upserts.
- `process.py --replay <name>` to rebuild Silver and Gold from Bronze under `data/<mode>/replay/<name>/`, without reading Kafka or using the streaming checkpoint. The `baseline` replay ran twice against the recorded demo snapshot; both runs reported 8 Bronze rows, 5 Silver events, and 4 Gold groups.
- Two-sided `exceptAll` comparisons after each baseline replay found zero differences between streaming and replay Silver, and zero differences between streaming and replay Gold. This verifies equality and same-name repeatability for that captured input.
- Atomic Spark progress snapshot writing to `data/<mode>/progress.json` after the applicable Bronze/Silver/Gold writes. It records next offsets by topic and partition, batch metadata/counts, and the greatest valid source event time seen.
- Successful nonempty Spark batches log `foreach_batch_seconds` plus timings for Bronze count/write, normalization/count, Silver write, Gold aggregation/count and write, and progress snapshot. In the 13:49:31–13:56:27 local-time interval with one shuffle partition, Kafka advanced 728 offsets and Spark advanced 755; backlog fell from 347 to 320. Callback/stage timings showed no improvement over the two-partition sample, and recent Silver/Gold commits still added two Parquet files per write. The code is restored to two partitions; the separate time windows are indicative, not a controlled same-load comparison.
- Python syntax compilation of `process.py` passed locally with Python 3.12.9 after the progress-snapshot change.
- Dev Container runtime checks for both a valid-event batch and an invalid-only batch. The next offset advanced from 9 to 10 for the malformed-only record; that batch reported zero valid events and zero Gold groups, and retained the previous latest source event time.
- A bounded producer pytest suite: 26 cases have been reported passing. It does not test a real live reconnect or full Spark pipeline as an automated test suite.
- An isolated Spark run over the demo stream: 8 Bronze rows, 5 unique Silver events, and 4 Gold groups with 5 total changes and 1 bot change.
- A late-event check that updated the affected Gold bucket in its original UTC minute.
- Repeated Silver and Gold writes that preserved the same final counts.
- `dashboard.py` reads the Gold Delta table, enriched event-level Silver, `progress.json`, and Kafka retained offset bounds. Page-scope choices are Articles, Talk pages, Other pages, and All captured pages; users can also filter by wiki and choose a time range from the last hour through all available dates. It shows filtered activity metrics, a UTC minute chart, namespace-labelled top pages, and health signals. The extension adds a recent 50-event revisions table and a signed size-change distribution using all filtered edits with known deltas; Gold and Silver reads are cached for up to 10 seconds. The dashboard fragment reruns every 10 seconds.
- All available dates means all events currently present in Gold; it does not guarantee complete history. The dashboard shows the observed Gold time span and explains that gaps may exist. Zero-valued chart minutes mean no captured changes and can include capture gaps. Custom namespace IDs display numerically unless a wiki-specific label is configured. The Kafka backlog remains an estimate from retained offset bounds and Spark progress, not consumer-group lag.
- The demo-only `FAIL_AFTER_BRONZE=1` recovery exercise passed: batch 5 failed after Bronze committed while progress stayed at next offset 10/batch 4; retry with the same checkpoint advanced to next offset 11/batch 5. The `demo-f` event appeared once in Bronze, Silver, and Gold. A fresh Bronze replay matched streaming Silver and Gold with zero differences.
- The dashboard Docker image was built and run through Compose, and the user opened it at `http://localhost:8501`. The user confirmed live top-page rows and ongoing refresh. In one five-minute measurement, approximate backlog fell from 520 to 306 and newest-event age improved from about 4m49s to 2m36s. In a later nearly seven-minute one-partition trial, backlog fell from 347 to 320. After restoring two shuffle partitions, Kafka advanced 992 offsets and Spark advanced 1,430 over 8m20s; backlog fell from 851 to 413 and newest-event age from about 7m19s to 3m14s. These samples show net catch-up, not a sustained performance guarantee.

These are recorded results from user-run commands in the local development environment. The full checks were not rerun as part of writing this outline.

### Optional extensions and operating limits

- A live dashboard pause/catch-up showcase: stop Spark while Kafka and the producer continue, then restart Spark and observe retained-offset catch-up. The demo-only failpoint already verifies checkpoint-preserving recovery, so this is an optional operational demonstration.
- Multi-partition progress-offset behavior. The current POC uses a one-partition topic; test untouched-partition offset preservation only if expanding that scope.
- The producer and Spark run as foreground processes; Task shortcuts do not supervise or restart them. This is acceptable for the local POC workflow.

## 11. Recorded validation evidence

The following observations have been recorded during incremental development:

| Check | Observed result | Limit |
| --- | --- | --- |
| Kafka broker and topics | Broker became healthy; demo, live, and smoke-test topics were inspected. | Local single-broker setup only. |
| Kafka console round trip | A console message and a Python-produced message were read back with expected keys, payloads, partition, and offset. | Does not establish app image builds. |
| Live producer | A bounded Wikimedia capture published a RecentChange event. After restart the producer logged `resuming=True` and received HTTP 200. | Bounded restart demonstration, not a long outage or source-gap reconciliation test. |
| Dev Container | Python/uv versions, PySpark and Delta imports, Java runtime, and Kafka metadata were checked in Zed. | Does not establish a clean rebuild on another computer. |
| Pytest suite | The user reports the full suite is green in the Dev Container: 31 tests across producer and Spark processing. The producer tests cover retry classification, `Retry-After`, selected/skipped SSE events, and simulated cursor resume. The Spark tests cover duplicate/malformed events, fallback IDs/timestamps, wiki/type/canary filters, affected-minute Gold counts, and repeatable replay into temporary Delta tables. | The reported test output was not included in this turn; no live-network retry test is included. |
| Demo fixture | `first` produced two records; `second` produced four, including duplicate, late, new-page, and malformed-JSON examples. `crash` published `demo-f` at offset 10 for the recovery exercise. | Deterministic fixtures exercise the current single-partition demo path. |
| Spark/Delta demo | Bronze 8, Silver 5, Gold 4 groups, totals 5 changes and 1 bot change. | Local demo evidence for the captured snapshot. |
| Bronze replay | `baseline` replay ran twice with Bronze 8, Silver 5, Gold 4; two-sided comparisons found zero differences for streaming versus replay Silver and Gold after each run. The automated fixture replay test checks expected Silver/Gold rows and repeated-run output; it is included in the user-reported green 31-test suite. | Manual comparison covers the captured demo snapshot; the automated check covers a small synthetic fixture. |
| Spark progress snapshot | A valid batch wrote offset 9, one Bronze record, one valid event, and one refreshed Gold group. A malformed-only batch advanced next offset to 10, reported zero valid events/Gold groups, and preserved the latest source event time. A post-Bronze injected failure left the progress marker unchanged; retry with the same checkpoint advanced next offset to 11. | Confirmed for the current single-partition demo. Progress behavior for untouched partitions in a multi-partition topic remains unverified. |
| Dashboard in Compose | The user opened `http://localhost:8501`, confirmed live top-page rows, and observed ongoing updates. In the latest timestamped 500-second interval, Kafka advanced 992 offsets and Spark advanced 1,430; approximate backlog fell from 851 to 413 and newest-event age from about 7m19s to 3m14s. | Live data reached Gold and the dashboard. The sample shows net catch-up; sustained performance remains unmeasured. The dashboard backlog is an estimate based on retained Kafka offsets. |
| Late-event correction | The affected `enwiki / Kafka / edit` group changed from one to two events in the original 21:19 UTC minute. | Demonstrated with local fixtures, not a long-running production feed. |
| Checkpoint-preserving recovery | Injected failure in batch 5 left progress at next offset 10/batch 4. Retrying advanced to offset 11/batch 5; `demo-f` appeared once in Bronze/Silver and its Gold group showed one change. Replay comparisons reported zero Silver and Gold differences. | Verified for the demo topic's single partition; not automated as a Spark test. |
| Task shortcuts | Task 3.53.1 is installed on the host and in the Dev Container image. The live producer task prompts for contact information and uses it to form the Wikimedia user-agent for that run. | Run Compose-backed tasks from host PowerShell because the Dev Container has no Docker CLI. |

## 12. Remaining implementation plan

### Completed milestone — Isolated Bronze replay

`process.py --replay <name>` reads the current mode's Bronze Delta table, reuses `normalize()` and `aggregate_gold()`, and rebuilds the named Silver and Gold outputs under `ROOT / "replay" / <name>`. The replay output is separate from the streaming tables and checkpoint. The `baseline` replay ran twice against the recorded 8-record Bronze snapshot. Both runs reported 5 Silver events and 4 Gold groups; two-sided comparisons found zero differences for Silver and Gold after each run. These checks cover the captured snapshot and are not an automated Spark regression suite.

### Completed milestone — Spark progress snapshot

`process.py` writes the atomic snapshot after Bronze and any applicable Silver/Gold writes. In the Dev Container, a valid batch processed one record and advanced the next offset to 9. A malformed-only batch then processed one Bronze record, advanced the next offset to 10, recorded zero valid events and Gold groups, and preserved the latest valid source event time. A later injected post-Bronze failure left progress unchanged; retry with the original checkpoint completed the batch and advanced the offset to 11. Multi-partition behavior remains open.

**Optional deeper checks (not required for this single-partition POC):**

- Check that offsets for partitions untouched by a batch remain in the snapshot if the topic is expanded to multiple partitions.
- Inject a failure during an individual Delta write. The demonstrated failure after Bronze committed already verified recovery across independently committed Bronze, Silver, and Gold writes.

### Completed milestone — Dashboard

`dashboard.py` reads committed Gold data, the progress snapshot, and Kafka's retained offset bounds without joining Spark's consumer group. Compose builds and runs the dashboard image, shares `data/` as a read-only mount, and exposes it on `127.0.0.1:8501`. The dashboard offers Articles, Talk pages, Other pages, and All captured pages scopes, plus wiki and event-time filters. Its choices include all available dates; this means the current Gold contents and does not imply complete historical coverage. It displays filtered activity metrics, a UTC minute chart, and top pages with namespace labels, alongside Spark freshness and estimated Kafka backlog. The fragment reruns every 10 seconds and Gold reads are cached for up to 10 seconds. Spark's continuous query uses a 15-second processing-time trigger, so the dashboard is near-real-time when the pipeline is active, not strict real-time.

**Verified:**

- Dashboard image starts under Compose and the app opens in a browser.
- The page displayed Spark and event freshness, Kafka backlog/retention metrics, and the Gold activity chart for the demo snapshot.
- The user confirmed live-mode top-page rows and observed dashboard updates while Spark processed live data.
- The explorer controls filter Articles, Talk pages, Other pages, or All captured pages; one wiki or all wikis; and the last hour, 6 hours, 24 hours, 7 days, or all available dates. Activity metrics and the top-pages table follow the selected filters.
- Namespace labels make standard namespaces readable and show unknown namespaces explicitly. Custom namespace IDs use numeric labels unless a wiki-specific name is configured.
- The page explains that the observed Gold span may contain gaps, that zero minutes can include capture gaps, and that all available dates does not guarantee complete history. Gold reads are cached for up to 10 seconds while the page fragment reruns every 10 seconds.
- The dashboard's Kafka query uses a separate temporary client and does not subscribe or commit offsets.

**Optional live operations demonstrations:**

- Stop Spark while Kafka and the producer continue, then observe backlog growth and checkpoint-based catch-up after restart.
- Run a longer live soak to measure sustained freshness. The short measured windows showed net catch-up, but do not prove a long-term rate.

### Completed milestone — Confirm the restored Spark setting and live catch-up

`process.py` is restored to two shuffle partitions and Spark resumed from its existing checkpoint. In an 8m20s live interval, Kafka's end offset advanced from 326,552 to 327,544 (+992); Spark's next offset advanced from 325,701 to 327,131 (+1,430). The estimated backlog fell from 851 to 413 (down 438, about 0.88 offsets/second). The newest processed event age fell from about 7m19s to 3m14s. This is adequate for the local POC if a few minutes of freshness are acceptable. One interval does not establish a sustained throughput guarantee, so leave further tuning deferred.

### Deferred performance work

Do not continue performance tuning by default. Reopen it only if the backlog grows persistently, the event age exceeds the demo's agreed tolerance, or a specific throughput target is added. If needed, target the measured Delta MERGE/write stages first. Avoid the incremental Gold/outbox redesign, split-streaming architecture, producer acknowledgement changes, and Kafka partition expansion unless measurements show they are necessary.

### Completed milestone — Deterministic recovery demonstration

The demo-only failpoint was exercised with `seed.py crash`. A failure after the Bronze write left the progress marker unchanged; restarting without the failpoint and with the same checkpoint completed the batch. Bronze and Silver each contained the `demo-f` event once, Gold contained its one-change group, and a fresh Bronze replay matched streaming Silver and Gold in both directions. This is verified for the current single-partition demo and remains a manual runtime check rather than an automated Spark regression test.

### Completed milestone — Callback timing baseline

`process.py` logs `foreach_batch_seconds` and durations for its main write/aggregation stages. In the one-partition interval, Kafka advanced 728 offsets while Spark advanced 755; backlog fell from 347 to 320 over nearly seven minutes. The callback and stage timings did not improve compared with the earlier two-partition sample, though batch sizes and time windows differed. The code is restored to two shuffle partitions. Silver and Gold Delta writes remain the largest measured stages. No further optimization is planned unless a specific freshness or throughput need appears; if needed, inspect these measured write costs before considering a larger design change.

### Optional showcase — Live pause and catch-up

The live producer, Kafka, Spark, and dashboard have already been observed together. For a fuller operations demonstration, stop Spark while producer and Kafka continue, observe backlog growth, restart Spark with its existing checkpoint, and observe catch-up. Task shortcuts run the producer and Spark as foreground processes; Kafka and the dashboard remain Compose services.

**Acceptance criteria:**

- The live producer connects with an appropriate user agent and publishes selected events.
- Dashboard freshness and backlog react to the Spark pause and recovery.
- Spark resumes from the existing checkpoint and catches up while the required Kafka offsets remain retained.
- Any limits caused by Kafka retention, Wikimedia cursor availability, or local disk are stated.

## 13. POC completion

**Status: Complete (2026-12-09), based on the recorded user-run evidence in this outline.** The POC meets its agreed local learning goals:

1. A developer can follow the repository README and outline to start the local environment.
2. The deterministic demo can be run repeatedly on isolated state and produces explained Bronze, Silver, and Gold results.
3. The controlled interruption and restart exercise demonstrates repeat-safe recovery.
4. A Bronze replay reconstructs curated results equivalent to the streaming output without touching streaming state.
5. The dashboard displays activity and useful pipeline-health signals, including a clearly qualified backlog measure.
6. Automated producer tests pass, Spark transformation/replay checks cover the important data rules, and the application images used by the documented workflow build successfully.
7. Documentation distinguishes completed evidence from planned behavior and explains the single-broker/local-retention limitations.

## 14. Recommended optional extensions

The POC is complete. The article activity explorer is already implemented. If extending the project, the recommended order is:

1. **Daily pageviews for a watchlist — implemented; live overlap check pending.** A small cached daily pageviews dataset is compared with captured edit counts by wiki, normalized page title, and UTC date. This adds reader attention while keeping the new source separate from the live producer. The snapshot still needs a date range that overlaps observed Gold activity to verify captured-change values on overlapping dates.
2. **Edit size and revision drill-down — first pass implemented.** Silver retains old/new lengths, old/new revision IDs, nullable minor status, and signed edit-size deltas. The live Silver and Gold tables were rebuilt from Bronze and promoted with backups; the checkpoint was preserved and Spark resumed. The dashboard shows filtered recent events, clickable old/new revision links for English and Dutch Wikipedia, and a signed size-change distribution. The user confirmed the revision links work and previously confirmed the chart heading in Compose. Optional refinements: add dedicated page/minor filters and verify or rebuild demo data if its Silver schema predates these fields.
3. **Pipeline health history — implemented and verified.** Each successful Spark batch records bounded stage timings, offset estimates, and p50/p95 source-event-to-producer-receipt and producer-receipt-to-Bronze delays with sample coverage. The dashboard reads the recent batch history and charts backlog, stage durations, both delays, and coverage by batch/partition. The user confirmed the dashboard displays this history in live mode (2026-12-11). History is bounded by the progress snapshot and is a learning-project signal, not an SLA.
4. **Trending pages and editing bursts — implemented and checked in live mode.** The Activity page compares each page's changes in the latest 15 complete UTC minutes with its average rate across the preceding 45 minutes. A candidate needs at least five recent changes and at least twice its baseline rate; pages with recent changes and no baseline changes are labelled "New activity." The page scope and wiki filters apply; the Activity time-range filter does not change the fixed comparison windows. The history check confirms only that the stored Gold time span reaches the comparison window; it cannot detect gaps in capture.
5. **Page metadata and Wikidata IDs.** Resolve redirects and stable page/QID mappings through a cached MediaWiki API lookup to compare the same subject across wikis.
6. **One additional wiki or a bounded historical capture.** Choose a specific comparison question and record the time interval and capture filters; this expands coverage and ingestion volume.
7. **Page lifecycle and protection — implemented; bounded live catch-up verified.** The bounded Action API sample and sample-backed UTC timeline are implemented and visually checked. The live RecentChanges producer routes selected move, protection, and delete log records to a separate lifecycle Kafka topic. A separate Spark processor writes lifecycle Bronze and Silver Delta tables, with its own checkpoint, progress, and transaction identity. Silver has one row per `(wiki, log_id)`; deterministic duplicate handling and the demo recovery path are covered by 7 passing lifecycle processor tests. The dashboard offers Kafka Silver in live mode and a separate Action API sample in demo mode; lifecycle actions remain outside edit Gold totals. The Lifecycle page shows last nonempty batch age, newest source-event age, estimated Kafka backlog, retention offsets, and capture-gap context for Kafka Silver. Focused tests cover these health signals and their unavailable/invalid states. A roughly ten-minute continuous live observation on 2026-12-13 showed Spark progress catch up to Kafka's high watermark (14,675), with estimated backlog 0 at the final check. Two local producer processes were present at the beginning, so this is not a single-producer throughput measurement. This short observation is not a sustained throughput guarantee or proof of source completeness. See Section 9.3 of the local implementation note for details and limits.

**Lifecycle extension progress (updated 2026-12-13).** The sample collector saves raw and normalized `enwiki` log events for a bounded one-day window, capped at five per request. The live RecentChanges producer routes `move`, `protect`, and `delete` log events to `wikipedia.lifecycle.live`; the same SSE subscription uses one cursor for both edit and lifecycle topics. A separate Spark processor writes lifecycle Bronze and Silver to `data/<mode>/lifecycle/`, with an independent checkpoint, progress snapshot, and transaction identity. Silver represents one log action per `(wiki, log_id)`; duplicate handling, cross-wiki IDs, backfill, and demo failure/restart are covered by seven lifecycle processor tests. The Lifecycle dashboard separates Kafka Silver from the bounded Action API sample and keeps lifecycle actions out of edit totals. Health tests and AppTest cover freshness timestamps, Kafka offset estimates, retention and missing-data states. A live `--once` run first caught up 4,211 records. A later roughly ten-minute continuous observation saw the Kafka high watermark advance from 14,671 to 14,675; Spark progress briefly lagged by one offset, caught up, and remained at 14,675 with backlog 0 at the final check. The live dashboard was confirmed in live mode and reading the same progress snapshot. Two local producer processes were present at the beginning, so this is not a single-producer throughput measurement. The observation does not establish sustained performance or complete source capture. A junior-level comment/docstring pass was completed for the recent lifecycle-health changes; the focused 34-test dashboard/lifecycle suite passed with two existing timedelta deprecation warnings.

**Polish progress (2026-12-13).** The Lifecycle page now filters by action, UTC date range, and original or move-destination title, and remembers the selected event when new rows arrive. A focused 30-test dashboard/lifecycle suite passed. A live-data Streamlit AppTest rendered the controls and a no-match state; independent browser visual verification remains open. Edit Silver now projects only dashboard columns during its Delta read. One live snapshot measurement showed the raw pandas frame falling from about 334 MiB to 267 MiB; cached and page-level timings remain to be measured. The Gold microbatch recount was extracted into a focused function. An isolated demo checkpoint recovery and Bronze replay matched streaming Silver and Gold after an injected post-Bronze failure. Dev and dashboard images built successfully; the full README setup and demo walkthrough remains to be rerun. Detailed results are in `notes/polish-up-plan.md`.

This order prioritizes a useful new analysis, then fields already retained in Bronze, then history-dependent or broader ingestion changes. It is a recommendation, not a commitment or a prerequisite for the completed POC.

**Extension 4 verification (2026-12-11).** The focused trend tests passed (8 tests, user-reported). The user confirmed the trend section was visible in the live-mode Activity dashboard. These checks cover the calculation and dashboard display; history-span detection does not prove complete event capture.

### Dashboard organization implementation plan

The dashboard organizes activity, page exploration, pipeline health, and lifecycle analysis into four navigable pages using Streamlit's `st.Page` and `st.navigation` API. The Kafka and Spark pipeline remains independent of the dashboard. Filters are shared across Activity and Page explorer; time ranges include the full UTC minute at their starting boundary.

Target layout:

```text
dashboard.py                 # Streamlit entrypoint, page config, mode, navigation
dashboard_data.py            # Cached Delta reads, progress parsing, shared data prep
dashboard_pages/
  activity.py                 # Summary metrics, changes by minute, most changed pages
  page_explorer.py            # Recent revisions, revision links, edit sizes, pageviews
  pipeline_health.py          # Current health metrics and batch history
  lifecycle_view.py           # Lifecycle events and capture health
  lifecycle_filters.py        # Lifecycle row filtering and stable event choices
  batch_history.py             # Convert saved batch history to tables
  kafka_health.py              # Watermark estimates shared by health and Lifecycle
```

Implementation steps:

1. **Completed (2026-12-11):** Extract the Gold, Silver, and progress readers plus namespace/schema constants into `dashboard_data.py`; preserve their cache durations, validation, and error behavior. Import the readers from the existing dashboard and include the module in the dashboard image. Syntax compilation passed; Compose runtime verification remains in step 7.
2. **Implemented (2026-12-11):** Activity filters, KPIs, minute chart, and top-pages table live in `dashboard_pages/activity.py`.
3. **Implemented (2026-12-11):** Recent revisions, revision links, size changes, and pageviews live in `dashboard_pages/page_explorer.py`, which reuses the filter controls.
4. **Implemented (2026-12-11):** Spark/Kafka status and batch history live in `dashboard_pages/pipeline_health.py`, which reads progress through `dashboard_data.py`.
5. **Implemented (2026-12-11):** `dashboard.py` provides navigation and the mode indicator. Activity and Page explorer share filter values across pages.
6. **Implemented (2026-12-11):** Wrap each active page's content in a Streamlit fragment. The current refresh interval is 10 seconds; Delta and pageviews readers use their own cache durations.
7. **Partially verified (2026-12-11):** The user reported that the dashboard worked after the navigation refactor and again after the audit fixes. Focused dashboard and pageviews checks passed (10 tests). The mode and individual features covered by the latest browser check were not specified, so explicit demo and live checks of the original three pages, shared filters, revision links, pageviews, and refreshing pipeline health remained open at that time. The Lifecycle page was added later; its verification is described in the lifecycle extension record above.

Acceptance criteria: all four current views are available through sidebar navigation; their existing data, labels, filters, caveats, and refresh behavior remain correct; and no producer, Kafka, Spark, Delta, or progress-file behavior changes as part of this UI refactor.

**Extension 2 evidence (2026-12-10).** A replay of live Bronze produced 157,658 Bronze records, 157,643 Silver events, and 153,011 Gold groups. Of the Silver events, 153,103 were edits with both lengths; 4,540 were page creations with an initial new length. The live candidate was compared with the old tables: all 157,081 old Silver rows were present, and the 562 additional rows were Kafka offsets 157,096–157,657, immediately after the saved next offset. The enriched candidate was promoted with pre-cutover backups. Spark resumed from the existing checkpoint, replayed those 562 records idempotently, processed further live batches, and the progress snapshot advanced to next offset 165,818 at batch 244. The user confirmed the revision table and size distribution, the renamed chart heading, and clickable old/new revision links after rebuilding the dashboard. This evidence is a local snapshot, not a completeness or sustained performance guarantee.

## 15. Optional technical experiments

These are separate learning exercises beyond the product extensions above:

- A topic with multiple partitions and a comparison of key choices and partition skew.
- A second independent Kafka consumer to compare consumer-group progress with Spark checkpointing.
- A watermark-based late-event policy compared with the current recomputation of affected Gold groups.
- Controlled producer rates and different `maxOffsetsPerTrigger` values to explore backpressure and catch-up time.
- Producer heartbeats, reconnect counts, parse-error metrics, and latency percentiles.
- Export of a bounded sample for a separate Databricks learning exercise.

These experiments are not prerequisites for the completed local POC.
