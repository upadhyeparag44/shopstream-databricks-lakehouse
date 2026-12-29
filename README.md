# ShopStream Lakehouse

An end-to-end e-commerce data engineering portfolio project built with
**Databricks, PySpark, Python, SQL and Delta Lake**. It demonstrates
historical batch ingestion, simulated file-based streaming, Medallion
Architecture, Lakeflow Declarative Pipelines, scheduled job
orchestration and business reporting.

![ShopStream Lakehouse
Architecture](architecture/shopstream_architecture.png)

## Business scenario

ShopStream needs to process historical customer, product and order
exports while also ingesting new order events as they arrive. This
project implements a batch path and a separately developed streaming
path in a Databricks Lakehouse.

## Architecture

**Historical batch:** CSV files → Unity Catalog raw Volume → `COPY INTO`
→ Bronze → Silver → Gold → Databricks SQL Dashboard.

**Simulated streaming:** Python event generator → JSON files in Unity
Catalog events Volume → Auto Loader / Structured Streaming → Streaming
Bronze.

The generator writes 25 JSON order events every five seconds, for 60
files (1,500 events total) in a standard run.

**Lakeflow:** A separate Lakeflow Declarative Pipeline defines a
streaming Bronze dataset and a daily revenue materialized view.

**Orchestration:** The scheduled Databricks Job currently orchestrates
the historical batch notebooks in dependency order: Bronze ingestion →
Silver transformations → Gold aggregations.

> **Implementation scope:** The event generator and standalone Auto
> Loader notebook were run and tested separately. They are not currently
> tasks in the scheduled batch Job. The Lakeflow implementation is also
> a separate pipeline. Do not describe the batch Job as automatically
> generating or ingesting streaming events.

## Medallion Architecture

  ------------------------------------------------------------------------------
  Layer                   Responsibility          Project examples
  ----------------------- ----------------------- ------------------------------
  Bronze                  Preserve ingested       `bronze_orders`,
                          source records in Delta `bronze_customers`,
                          tables with minimal     `bronze_products`,
                          transformation.         `bronze_orders_stream` /
                                                  `pipe_events_bronze`

  Silver                  Clean, validate,        `silver_orders`,
                          standardize and         `silver_customers`,
                          deduplicate records.    `silver_products`

  Gold                    Provide business-ready  `gold_daily_revenue`,
                          aggregates for          `gold_category_performance`,
                          reporting.              `gold_customer_ltv`
  ------------------------------------------------------------------------------

**Streaming scope:** downstream streaming Silver cleaning is a future
extension. The Lakeflow example currently demonstrates streaming Bronze
ingestion and a daily revenue materialized view.

## Technology stack

-   Databricks Free Edition
-   Apache Spark / PySpark
-   Python and SQL
-   Delta Lake
-   Unity Catalog and Volumes
-   `COPY INTO` for batch file ingestion
-   Auto Loader and Structured Streaming for incremental file ingestion
-   Lakeflow Declarative Pipelines
-   Databricks Jobs
-   Databricks SQL Dashboards

## Repository structure

``` text
shopstream-databricks-lakehouse/
├── README.md
├── architecture/
│   ├── shopstream_architecture.png
│   └── project_workflow.md
├── data_generation/
│   └── generate_seed_data.py
├── notebooks/
│   ├── 01_batch_ingestion/
│   │   └── 01_bronze_batch_ingestion.sql
│   ├── 02_batch_transformation/
│   │   ├── 02_silver_layer.sql
│   │   └── 03_gold_layer.sql
│   ├── 03_streaming/
│   │   ├── 04_stream_events.py
│   │   └── 05_streaming_bronze.py
│   └── 04_lakeflow/
│       ├── pipe_events_bronze.py
│       └── pipe_daily_revenue.py
├── orchestration/
│   ├── batch_job_workflow.md
│   └── streaming_workflow.md
├── sql/
│   ├── validation_queries.sql
│   └── analytics_queries.sql
├── screenshots/
└── .gitignore
```

Only include source files actually implemented. If the historical
seed-data generator is unavailable, omit it. Export Databricks notebooks
in source format and retain their actual language and extension.

## Implementation details

### Batch ingestion

Historical CSV files are stored in the Unity Catalog `raw` Volume and
loaded into Bronze Delta tables using SQL `COPY INTO`. The load pattern
tracks previously loaded files, supporting safe reruns for the same
source files.

### Silver transformations

The historical Silver layer includes: - `ROW_NUMBER()`-based
deduplication using the order-line business key. - Filtering invalid
non-positive quantities. - Status normalization using `LOWER(status)`. -
Explicit type casting. - Derived line revenue. - Delta Lake history and
time-travel exploration.

### Gold analytics

The Gold layer contains daily revenue for completed orders,
category-level order/revenue/margin metrics, and customer lifetime
order/revenue metrics.

### Streaming ingestion

The Python generator simulates an upstream order feed by writing
newline-delimited JSON records to the events Volume. Auto Loader
discovers new files and Structured Streaming processes them
incrementally. Schema tracking and checkpointing maintain schema and
stream progress.

The `availableNow` trigger processes the available backlog and then
stops; it is not a permanently running stream.

### Lakeflow Declarative Pipelines

The separate Lakeflow pipeline declares a streaming Bronze dataset and a
downstream daily revenue materialized view. The dependency is expressed
by reading the Bronze dataset from the revenue definition.

### Job orchestration

The scheduled Databricks Job contains the historical batch tasks with
dependencies: 1. Bronze ingestion 2. Silver transformations 3. Gold
aggregations

A failed run can be investigated and repaired from the Databricks Jobs
interface.

## Documented project results

  Measure                                            Recorded result
  ------------------------------------------------ -----------------
  Historical order rows in Bronze                             13,717
  Historical rows after initial Silver cleaning               13,228
  Historical rows after cancelled-order deletion              11,061
  Customers                                                    1,000
  Products                                                       197
  Streaming events in first Auto Loader pass                     725
  Additional events in incremental pass                          775
  Total generated streaming events                             1,500

These are reference run results, not guaranteed counts for every
execution. Refresh them from your workspace if you change or rerun the
data generation.

## Running the project

1.  Create the `shopstream` catalog and `core` schema in Unity Catalog.
2.  Create managed Volumes named `raw` and `events`.
3.  Place historical CSV files in `/Volumes/shopstream/core/raw/`.
4.  Run the batch Bronze ingestion notebook.
5.  Run the Silver and Gold transformation notebooks in order.
6.  Run the event generator notebook to write JSON files into
    `/Volumes/shopstream/core/events/orders_stream/`.
7.  Run the Auto Loader notebook to ingest new files into the streaming
    Bronze table.
8.  Optionally run the separate Lakeflow pipeline to execute the
    declarative streaming implementation.
9.  Configure/run the scheduled batch Job for Bronze → Silver → Gold.

Review the source notebooks for exact paths, table names and
workspace-specific configuration before execution.

## Important streaming concepts

-   **Auto Loader:** incrementally discovers new files.
-   **Schema location:** stores schema information used by Auto Loader.
-   **Checkpoint:** records stream progress and processed source-file
    information.
-   **`availableNow=True`:** processes the available backlog and stops.
-   **File-level exactly-once processing:** checkpointing prevents
    already processed source files from being reprocessed by the same
    checkpointed stream. It does not deduplicate the same business event
    repeated in different files; event-level deduplication must be
    designed separately.

## Future enhancements

-   Add streaming Silver transformations, data quality checks and
    quarantine handling.
-   Implement event-level deduplication using `event_id` and suitable
    event-time rules.
-   Add a unified strategy to reconcile historical and streaming orders.
-   Add the generator and streaming ingestion/pipeline as explicitly
    dependent Job tasks if end-to-end scheduled automation is required.
-   Explore Kafka as a true event broker source.
-   Add monitoring, alerting and data quality metrics.

## Resume description

**ShopStream Lakehouse \| Databricks, PySpark, SQL, Delta Lake**

-   Built an e-commerce Lakehouse on Databricks using Medallion
    Architecture to process historical customer, product and order data
    through Bronze, Silver and Gold layers.
-   Implemented incremental batch ingestion with `COPY INTO` and
    simulated file-based streaming ingestion with Python, Auto Loader
    and Structured Streaming, validating checkpoint-based incremental
    processing across 1,500 generated events.
-   Developed historical Silver transformations for deduplication,
    validation, status standardization and type casting; created Gold
    datasets for daily revenue, category performance and customer
    lifetime value.
-   Explored Lakeflow Declarative Pipelines for streaming Bronze
    ingestion and revenue aggregation, and configured a scheduled
    Databricks Job for dependency-based batch orchestration.

## Portfolio and security notes

-   Never commit passwords, tokens, `.env` files, private keys or
    workspace credentials.
-   Do not upload checkpoint directories or large generated datasets.
-   Use screenshots from your own workspace and remove personal
    information where appropriate.
-   Include only code and capabilities you can explain and demonstrate
    in an interview.
