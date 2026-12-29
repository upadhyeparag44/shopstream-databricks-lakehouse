# Batch Job Orchestration

## Current implementation

The Databricks Job `shopstream_daily_batch` orchestrates the historical batch workflow only. Its three notebook tasks run in dependency order:

```text
bronze_ingestion → silver_layer → gold_layer
```

| Task | Notebook | Responsibility | Depends on |
|---|---|---|---|
| `bronze_ingestion` | `01_bronze_batch_ingestion` | Loads historical CSV files from the Unity Catalog `raw` Volume into Bronze Delta tables using `COPY INTO`. | None |
| `silver_layer` | `02_silver_layer` | Cleans historical Bronze data through deduplication, invalid-row filtering, type casting and status standardization. | `bronze_ingestion` |
| `gold_layer` | `03_gold_layer` | Builds daily revenue, category performance and customer lifetime value aggregates. | `silver_layer` |

The scheduled trigger controls when these three batch tasks run.

## Not included in this job

These components are separate from `shopstream_daily_batch`:

- `04_stream_events`: Python event generator writing simulated order-event JSON files to `/Volumes/shopstream/core/events/orders_stream`.
- `05_streaming_bronze`: standalone Auto Loader / Structured Streaming notebook ingesting new JSON files into `shopstream.core.bronze_orders_stream`.
- `shopstream_lakeflow`: separate Lakeflow Declarative Pipeline defining `pipe_events_bronze` and `pipe_daily_revenue`.

Therefore, the current scheduled batch job does **not** automatically generate or ingest streaming events.

## Reruns and recovery

`COPY INTO` tracks files already loaded, so rerunning the same ingestion for the same source files normally skips previously loaded files. Review the Silver and Gold SQL before rerunning if transformation logic has changed.

If a task fails, inspect its error in the Databricks run page. Repair run can rerun the failed task and selected downstream tasks; it does not necessarily require rerunning every upstream task.

## Suggested screenshots

- Job task graph showing `bronze_ingestion → silver_layer → gold_layer`.
- A successful run with all three tasks completed.
- The schedule configuration, showing its actual active or paused state.

## Current status

**Implemented:** scheduled batch orchestration with three dependency-ordered notebook tasks.

**Separate from this job:** event generation, standalone Auto Loader ingestion and the Lakeflow pipeline.
