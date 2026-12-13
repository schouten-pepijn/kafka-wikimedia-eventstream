# Spark and Delta walkthrough

This guide follows one Kafka record through the Spark job and into Delta Lake.
It is written for someone learning the project. The easiest way to follow it
is to run the deterministic demo first, then read the matching functions in
[`process.py`](process.py).

## The flow at a glance

```mermaid
flowchart TD
    K[Kafka topic] -->|Spark reads records| M[Microbatch]
    M -->|append raw records| B[Bronze Delta]
    M -->|parse, filter, deduplicate| E[Normalized events]
    E -->|insert new event IDs| S[Silver Delta]
    S -->|recount groups touched by this batch| G[Gold Delta]
    M -->|after successful table writes| P[progress.json]
    C[Spark checkpoint] -. remembers Kafka read position .-> K
```

The main code path is:

1. `main()` creates a Spark session and the streaming query.
2. `kafka_stream()` describes how to read the selected Kafka topic.
3. Spark calls `write_bronze_batch()` for each microbatch.
4. That function writes Bronze, normalizes events, updates Silver and Gold,
   saves a progress snapshot, and logs timings.

After Silver is updated, `refresh_gold_for_events()` reads Silver and recounts
the Gold groups touched by the current events. It caches the totals while
counting and writing them, then releases the cache even if a write fails.

The `--replay` path is separate: it reads Bronze Delta files and rebuilds
isolated Silver and Gold tables without reading Kafka or using the streaming
checkpoint.

This walkthrough follows the edit pipeline. The lifecycle processor has its
own topic, Bronze and Silver tables, checkpoint, and progress snapshot. It also
uses a 15-second trigger in continuous mode. The dashboard refresh interval
and its cached reads are separate from the Spark trigger.

## 1. Start with a repeatable demo

Run these commands from host PowerShell in the repository root:

```powershell
task kafka:up
task topic:create:demo
task dev:up
task seed:demo:first
task spark:demo:once
```

`seed:demo:first` publishes two fixed example events. `spark:demo:once` starts a
Spark query in available-now mode: Spark processes the records currently
available and exits. This gives you a short run that is easier to inspect than
the continuous live stream.

You can publish the second fixture set and process it too:

```powershell
task seed:demo:second
task spark:demo:once
```

That set includes a repeated event ID, a late event, a new page, and malformed
JSON. Those cases make the Silver deduplication, event-time grouping, and raw
Bronze preservation easier to observe.

## 2. Spark starts the query

In `process.py`, `main()` reads the command-line options and creates a Spark
session with `spark_session()`. Streaming mode also loads Spark's Kafka
connector. The query then uses `kafka_stream(spark)` as its input and attaches
`write_bronze_batch` through `foreachBatch`.

`foreachBatch` means Spark collects the records for one trigger into a bounded
DataFrame and calls the Python function with that DataFrame and a batch ID. The
normal trigger checks for records every 15 seconds. In `--once` mode,
`availableNow` processes the records currently available and then stops.

The query has two different kinds of saved state:

- **Spark checkpoint** (`data/<mode>/checkpoint`) tells Spark what Kafka input
  it has already processed and supports restart recovery.
- **Progress snapshot** (`data/<mode>/progress.json`) is a small JSON summary
  for inspection and the dashboard. It does not replace the Spark checkpoint.

`startingOffsets=earliest` in `kafka_stream()` applies only when Spark has no
checkpoint yet. When restarting with the existing checkpoint, Spark resumes
from the checkpointed position.

## 3. Spark reads Kafka records

`kafka_stream()` reads the configured topic and keeps the fields needed for
storage, processing, and tracing:

- `topic`, `partition`, and `offset` identify the Kafka record locally.
- `message_key` is the decoded Kafka key, such as `enwiki:Kafka`.
- `raw_json` is the original message value as text.
- `kafka_ts` is Kafka's record timestamp.
- `received_at` comes from a producer header and records when this lab sent the
  selected event to Kafka.

Each Kafka record is separate at this stage. Duplicate deliveries can therefore
have different Kafka offsets even if they represent the same Wikipedia event.

## 4. Every batch is first preserved in Bronze

At the start of `write_bronze_batch(batch, batch_id)`, Spark adds `bronze_at`,
the time Spark materializes the batch, and persists the resulting DataFrame so
the job can reuse it without recalculating it unnecessarily.

The batch is appended to `data/<mode>/bronze`. Bronze has one row per Kafka
record and stores the original `raw_json`, even when that JSON is malformed or
the event will later be filtered out. It also stores Kafka coordinates and
receipt/processing timestamps.

The append uses a stable Delta transaction application ID and the Spark batch
ID as its transaction version. If Spark retries the same batch, Delta can
recognize that Bronze transaction instead of appending the same batch twice.

**Why Bronze comes first:** it gives us a durable copy of what Kafka delivered.
We can fix or extend parsing later and replay the preserved records without
asking Wikimedia to resend them.

## 5. Raw records become normalized Silver events

After the Bronze write, `normalize(bronze)` parses `raw_json` with the explicit
`PAYLOAD_SCHEMA`. The transformation:

1. Drops malformed JSON and events outside the configured wiki/type filters,
   including Wikimedia canary events.
2. Uses `meta.dt` as event time, falling back to a valid Unix timestamp.
3. Uses `meta.id` as the event ID, with a stable wiki/RecentChange-ID fallback
   when needed.
4. Keeps useful event fields such as namespace, page title, bot/minor status,
   revisions, and page lengths. Missing optional source values stay null.
5. Calculates `size_delta_bytes` only when an edit has both old and new page
   lengths. A page creation can have an initial new length but has no edit
   delta.
6. Keeps one row per event ID within this batch, choosing the lowest Kafka
   partition and offset if a duplicate appears in the batch.

The result is one canonical row per accepted event ID in this batch. The
transformation itself does not write data; `write_bronze_batch()` passes its
result to `write_silver()`.

## 6. Silver keeps accepted events without adding duplicate IDs

`write_silver()` writes normalized rows to `data/<mode>/silver`.

- On the first write, it creates the Delta table.
- In streaming mode, it merges by `event_id` and inserts only IDs that Silver
  has not seen before.
- In a named replay, it overwrites that replay's Silver table from the complete
  Bronze input.

Silver has one row per accepted canonical Wikipedia event. It keeps the
original Kafka coordinates so you can trace a Silver event back to its Bronze
record. The event ID is the business identity; the Kafka offset identifies a
local delivery.

## 7. Gold recomputes the groups touched by this batch

When a batch has valid events, `write_bronze_batch()` reads Silver and passes
both the full Silver table and this batch's normalized events to
`aggregate_gold()`.

`aggregate_gold()`:

1. Truncates event times to the start of their UTC minute.
2. Builds the set of Gold keys touched by this batch: minute, wiki, namespace,
   title, and change type.
3. Finds all Silver events matching those keys, including older events and
   late arrivals. Its null-safe join also keeps unknown namespaces matchable.
4. Recounts total changes and bot changes for each affected group.

The output contains **absolute totals**, not just increments for this batch.
Then `write_gold()` merges those totals into `data/<mode>/gold`, replacing the
old totals for matching keys. Recounting makes retrying a batch safe and lets a
late event update its original event-time minute.

## 8. The progress snapshot is written last

After the applicable Delta writes succeed, `write_progress_snapshot()` saves
`data/<mode>/progress.json` atomically. The snapshot includes the topic, the
next offsets by partition, batch metadata/counts, and the newest valid source
event time observed so far.

The ordering matters:

1. Bronze commits first.
2. Silver and Gold finish for batches that contain valid events.
3. The progress snapshot is updated last.

An invalid-only batch still advances the progress snapshot after Bronze is
saved, because those records have been handled even though they produced no
Silver or Gold rows.

## 9. What happens if a batch fails?

Bronze, Silver, Gold, and the JSON progress file are separate writes. They are
not one transaction across all four outputs. The job instead makes each stage
safe to repeat:

- Bronze uses the same transaction ID for the same Spark batch.
- Silver inserts only event IDs it does not already contain.
- Gold replaces affected groups with totals recounted from Silver.
- Progress is not advanced until the required table writes have succeeded.
- Spark's checkpoint retries the failed input batch when the query restarts.

For example, if the job fails after Bronze but before Silver, Spark retries the
batch. Bronze's Delta transaction avoids adding it twice, Silver then inserts
the event IDs, Gold recalculates the affected totals, and progress advances
afterward. The demo-only `FAIL_AFTER_BRONZE=1` option exercises this boundary.
Use the existing checkpoint for recovery; resetting it changes which Kafka
records Spark will read again.

This design converges safely for the demonstrated local pipeline, but it is
not a single cross-table exactly-once transaction.

## 10. Replay follows a separate path

`python process.py --replay NAME` calls `replay_bronze()` instead of starting a
Kafka streaming query. Replay reads the current Bronze Delta table, normalizes
all its rows, and overwrites only:

```text
data/<mode>/replay/NAME/silver
data/<mode>/replay/NAME/gold
```

It does not read Kafka, change the live Silver/Gold paths, or use the streaming
checkpoint. Re-running the same replay name rebuilds that isolated result from
Bronze. Compare replay and live outputs when you want to check whether both
paths produce the same Silver events and Gold totals.

## Code map

| Step | Where to read |
| --- | --- |
| Start Spark and choose streaming, `--once`, or replay | `main()` in `process.py` |
| Configure Spark and the Kafka source for either stream | [`spark_runtime.py`](spark_runtime.py) |
| Parse and deduplicate raw events | `normalize()` in [`edit_transforms.py`](edit_transforms.py) |
| Recount affected UTC-minute groups | `aggregate_gold()` in `edit_transforms.py` |
| Insert accepted event IDs and merge group totals | `write_silver()` and `write_gold()` in `process.py` |
| Process and persist one microbatch | `write_bronze_batch()` in `process.py` |
| Record offsets and batch metrics | `write_progress_snapshot()` in [`batch_progress.py`](batch_progress.py) |
| Rebuild isolated tables from Bronze | `replay_bronze()` in `process.py` |
| Understand topic, data paths, and mode | `config.py` |

