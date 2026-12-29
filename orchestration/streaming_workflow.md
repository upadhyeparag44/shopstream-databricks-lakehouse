# Streaming Workflow and Orchestration

## Current implementation

The project demonstrates simulated file-based streaming separately from the scheduled historical batch job.

```text
04_stream_events (Python event generator)
        |
        | writes newline-delimited JSON files
        v
/Volumes/shopstream/core/events/orders_stream
        |
        v
05_streaming_bronze (Auto Loader + Structured Streaming)
        |
        v
shopstream.core.bronze_orders_stream
```

### 1. Generate simulated events

Notebook: `04_stream_events`

The generator writes 25 events per JSON file, every 5 seconds, for 60 files in a standard run (1,500 events total). It simulates an upstream source; it is not a production message broker such as Kafka or Kinesis.

### 2. Ingest new files

Notebook: `05_streaming_bronze`

Auto Loader reads the events folder using `spark.readStream`, `format("cloudFiles")` and JSON format. Schema tracking and checkpointing preserve schema information and stream progress. The output is `shopstream.core.bronze_orders_stream`.

The `availableNow=True` trigger processes files available to the query and then stops. Run the notebook again to process subsequently arrived files, retaining the same checkpoint path for incremental processing.

Checkpointing tracks source-file progress. It does not by itself deduplicate the same business event if it appears in multiple different files; event-level deduplication requires an explicit rule, such as using `event_id`.

### 3. Validate ingestion

```sql
SELECT COUNT(*) AS events_ingested
FROM shopstream.core.bronze_orders_stream;
```

The tutorial example showed 725 events on the first pass and 775 additional events on a later pass, for 1,500 total. Actual counts depend on when ingestion is run relative to the generator.

## Separate Lakeflow implementation

The single source file `shopstream_lakeflow.py` declares both transformations:

```text
events Volume
     |
     v
pipe_events_bronze (streaming table)
     |
     v
pipe_daily_revenue (daily revenue materialized view)
```

This is a separate declarative implementation of streaming ingestion and aggregation. It is not currently a task in `shopstream_daily_batch`; run or schedule it through the Lakeflow pipeline configuration.

## Current orchestration boundary

| Component | Work performed | Current execution method |
|---|---|---|
| `shopstream_daily_batch` | Historical Bronze → Silver → Gold | Scheduled Databricks Job |
| `04_stream_events` + `05_streaming_bronze` | Generate JSON files and ingest them into streaming Bronze | Run separately in notebooks |
| `shopstream_lakeflow` | Streaming Bronze and daily revenue materialized view | Separate Lakeflow Declarative Pipeline |

## Optional future enhancement: separate streaming job

If you want to automate the standalone streaming notebooks, create a **separate streaming job** rather than implying they are already part of the batch job.

A simple sequential job could be:

```text
generate_events (04_stream_events)
        |
        v
ingest_stream (05_streaming_bronze)
```

Set `ingest_stream` to depend on successful completion of `generate_events`. With the current finite generator (60 files, 5-second intervals), it runs for about five minutes; the subsequent `availableNow=True` ingestion task then processes the available backlog and stops.

Considerations:
1. A sequential dependency means ingestion starts after generation completes. It does not demonstrate concurrent ingestion while files are arriving.
2. Use unique output file names between generator runs.
3. Retain the same checkpoint path for normal incremental processing.
4. Do not delete the checkpoint during ordinary reruns; resetting it can cause previously seen files to be processed again.
5. Avoid overlapping generator runs writing to the same folder unless you have designed for that behavior.

This streaming job is a **proposed enhancement**, not part of the current implementation unless you create and validate it in Databricks.

