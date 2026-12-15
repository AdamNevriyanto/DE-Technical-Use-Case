# Scenario 03: Medallion pipeline on NYC taxi data with Lakeflow Declarative Pipelines

**Status:** Completed on December 14, 2026. All six planned steps are done and confirmed.

## TL;DR

- **What you build:** a bronze, silver, and gold medallion pipeline on real open data: NYC TLC yellow taxi trips (Parquet) plus the taxi zone lookup (CSV). It uses Lakeflow Declarative Pipelines (formerly Delta Live Tables) with data quality expectations. A job with a file arrival trigger runs it as a service principal.
- **What you learn:** streaming tables vs materialized views, Auto Loader inside a pipeline, expectations that warn or drop rows, the `timestampNtz` table feature, reconciling row counts across layers, incremental loads vs full refresh, and the three permission layers a pipeline needs.
- **Cost and time:** time was not recorded; every step was completed on December 14, 2026. Cost comes from Serverless pipeline updates and job runs, plus S3 storage for two months of trip files (about 3.5 million rows for January alone). Exact costs were not recorded.

This scenario reuses the workspace, bucket, catalog, and shared storage credential from [scenario 02](../02-autoloader-bronze/README.md).

**Why real data.** Scenarios 01 and 02 used a few hand-written rows. Real data has real quality problems: negative fares, zero trip distances, nulls, and pickup timestamps outside the file's month. The silver layer must find and handle them, and the pipeline's data quality metrics show how many records each rule caught.

## Flow diagram

```mermaid
flowchart LR
  subgraph AWS
    T["S3: landing/yellow_trips/*.parquet"]
    Z["S3: landing/taxi_zones/taxi_zone_lookup.csv"]
  end
  subgraph DBX["Databricks / Unity Catalog"]
    VOL["External volume landing"]
    subgraph PIPE["Lakeflow pipeline de-dbx-03-medallion-taxi-pipeline"]
      BT["bronze_yellow_trips<br/>streaming table"]
      BZ["bronze_taxi_zones<br/>materialized view"]
      ST["silver_yellow_trips<br/>expectations: drop / warn"]
      SZ["silver_taxi_zones<br/>materialized view"]
      G1["gold_daily_borough_summary<br/>materialized view"]
      G2["gold_pickup_zone_summary<br/>materialized view"]
    end
    JOB["Job de-dbx-03-medallion-taxi-job<br/>file arrival trigger"]
    SP["Service principal de-dbx-03-pipeline-sp"]
  end
  T --> VOL
  Z --> VOL
  VOL -->|"Auto Loader"| BT
  VOL -->|"batch read"| BZ
  BT -->|"clean and type"| ST
  BZ -->|"type"| SZ
  ST --> G1
  SZ -->|"LEFT JOIN zones"| G1
  ST --> G2
  SZ -->|"LEFT JOIN zones"| G2
  JOB -->|"refresh"| PIPE
  SP -->|"run as"| JOB
```

Permission layers for running the pipeline as the service principal:

```mermaid
flowchart LR
  SP["Service principal de-dbx-03-pipeline-sp"]
  P["Pipeline object"]
  F["transformations folder<br/>.sql source files"]
  D["Unity Catalog data<br/>catalog, schema, volume, tables"]
  SP -->|"Can Run: start the pipeline"| P
  SP -->|"Can View: read the code"| F
  SP -->|"GRANTs: touch the data"| D
```

## Prerequisites

This scenario builds on earlier ones. These must already exist:

- The Databricks workspace on AWS with Unity Catalog, and the shared S3 bucket `de-use-cases`, from [scenario 01](../01-read-from-s3/README.md).
- The catalog `de_use_cases`, from [scenario 01](../01-read-from-s3/README.md).
- The shared IAM role `de-dbx-s3-read-role` and the shared storage credential `de_dbx_s3_read_credential`, from [scenario 02](../02-autoloader-bronze/README.md). The role already reads everything under `databricks/*`, so no IAM change is needed here.
- Account admin access in Databricks, to create a service principal (step 6b).

### Source data

From the NYC TLC Trip Record Data page (`nyc.gov/site/tlc/about/tlc-trip-record-data.page`):

| File | Format | Use |
| --- | --- | --- |
| `yellow_tripdata_2025-01.parquet` | Parquet | Yellow taxi trips for January 2025 |
| `taxi_zone_lookup.csv` | CSV | Maps `LocationID` to borough and zone |
| Yellow trips data dictionary | PDF | Column meanings and codes; reference only, not uploaded |

Step 6a later adds `yellow_tripdata_2025-02.parquet`, the February 2025 trips.

### Paths

| Item | Value |
| --- | --- |
| Trip landing files | `s3://de-use-cases/databricks/03-medallion-taxi/landing/yellow_trips/` |
| Zone landing files | `s3://de-use-cases/databricks/03-medallion-taxi/landing/taxi_zones/` |
| Catalog and schema | `de_use_cases.dbx_03_medallion_taxi` |
| Landing volume | `/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/` |

## Key concepts

| Concept | Simple explanation | Analogy | Snowflake equivalent |
| --- | --- | --- | --- |
| Medallion layers | Bronze holds raw data as it arrived. Silver holds cleaned, typed, deduplicated data. Gold holds business-level aggregates ready for reporting. | Raw ore, refined metal, finished jewelry | Same pattern, built with schemas or tables per layer |
| Lakeflow Declarative Pipelines | A Databricks framework, formerly Delta Live Tables, where you declare tables and their queries. Databricks works out the order, runs them, and manages checkpoints, retries, and infrastructure. | Giving a chef a menu instead of step-by-step cooking orders | Dynamic Tables |
| Streaming table | A table that processes each new input row once. It suits append-only ingestion such as bronze and silver. | A conveyor belt: each box passes once | Dynamic Table with incremental refresh, or Snowpipe into a table |
| Materialized view | A stored query result that refreshes to match its sources. It suits aggregates such as gold. | A scoreboard that is updated after each play | Dynamic Table. Snowflake's own materialized views are more limited: they cannot join several tables. |
| Auto Loader | Databricks' incremental file reader. It remembers which files it has already loaded. | A mail clerk who stamps each letter as read | Snowpipe or `COPY INTO` with load history |
| Checkpoint | Saved progress of a streaming read, so a restart continues where it stopped | A bookmark | Snowpipe load metadata, or a stream's offset |
| Parquet | A columnar, compressed file format. It stores data column by column, with the schema and types embedded in the file. | A filing cabinet with one drawer per column, each labeled with its type | Same Parquet format, read through a stage |
| CSV | Plain text with comma-separated values. Types must be inferred or declared. | A handwritten list | Same CSV format |
| `TIMESTAMP` | An absolute instant. Spark stores it in UTC and displays it in the session time zone. | A moment on a world clock | `TIMESTAMP_LTZ` / `TIMESTAMP_TZ` |
| `TIMESTAMP_NTZ` | "No time zone": a wall-clock date and time with no zone attached, displayed as stored | The time written on a local bus timetable | `TIMESTAMP_NTZ` |
| Delta table feature (`timestampNtz`) | An opt-in capability of a Delta table. Delta does not enable it silently, because older readers cannot read such tables. | A new plug type that old sockets do not fit | No equivalent; types need no feature flag |
| `_metadata.file_path` | A hidden column with the full path of the file each row came from | A return address on an envelope | `METADATA$FILENAME` |
| Expectations | Data quality rules on a table, for example `fare_amount >= 0`. On violation a rule can warn (keep the row and count it), drop the row, or fail the update. | Quality inspectors on a production line | No built-in equivalent; filters in the Dynamic Table query, or data metric functions |
| Expectation actions | Warn (no `ON VIOLATION`, shown as **ALLOW**), `ON VIOLATION DROP ROW`, or `ON VIOLATION FAIL UPDATE` | Note the dent, throw out the part, or stop the line | No direct equivalent |
| Data quality metrics and event log | Each pipeline update records, per expectation, how many rows passed and failed. The event log stores these metrics with lineage and run history, and can be queried. | A flight recorder | Dynamic Table refresh history, plus data metric function results |
| Deduplication and watermark | Removing repeated rows. In streaming, a watermark bounds how long state is kept to spot duplicates. | Remembering guests only for tonight's party | Not applicable; Dynamic Tables recompute instead |
| `LEFT JOIN` | Keeps every row from the left table, even with no match on the right | Every guest gets a seat, even without a name card | Same `LEFT JOIN` |
| `COALESCE` | Returns the first non-null value | "Use the nickname, otherwise the real name" | Same `COALESCE` |
| `NULLIF` | Returns `NULL` when two values are equal, here to avoid dividing by zero | Skipping a question rather than giving a wrong answer | Same `NULLIF` |
| `GROUP BY ALL` | Groups by every selected column that is not an aggregate, without repeating them | "Group by everything else" | Same `GROUP BY ALL` |
| Normal update vs full refresh | A normal update processes only new data. A full refresh clears the checkpoints and reprocesses every file. | Reading only today's mail vs rereading the whole mailbox | Incremental vs full refresh of a Dynamic Table |
| File arrival trigger | A job trigger that starts a run when a new file lands in a watched path | A doorbell instead of checking the door every hour | Snowpipe auto-ingest with S3 event notifications |
| File events | S3 notifications that tell Databricks about new files, instead of listing the folder | A delivery text message | S3 event notifications for Snowpipe |
| Service principal | A non-human identity for jobs and automation | A robot employee with its own badge | Service user |
| Pipeline permissions (Can View, Can Run, Can Manage) | The pipeline object's own permission list, separate from Unity Catalog grants. The levels are cumulative. Can Run starts and stops updates but cannot edit the pipeline. | Permission to press the machine's start button, not to rewire it | `OPERATE` privilege on a Dynamic Table or task |
| Workspace folder permissions | Workspace files, such as the pipeline's `.sql` sources, have their own permissions. Files inherit their folder's permissions. | Access to the recipe binder, separate from access to the pantry | Not applicable; code lives in the object definition |

## Objects created

| Name | Platform | Type | Purpose | Read/write |
| --- | --- | --- | --- | --- |
| `databricks/03-medallion-taxi/landing/yellow_trips/` | AWS | S3 prefix | Holds the monthly trip Parquet files | Not applicable |
| `databricks/03-medallion-taxi/landing/taxi_zones/` | AWS | S3 prefix | Holds the zone lookup CSV | Not applicable |
| `de_dbx_03_landing_location` | Databricks | External location | Governs `s3://de-use-cases/databricks/03-medallion-taxi/landing/`, with file events **Automatic** | Read-only |
| `de_use_cases.dbx_03_medallion_taxi` | Databricks | Schema | Holds this scenario's volume and pipeline tables | Not applicable |
| `de_use_cases.dbx_03_medallion_taxi.landing` | Databricks | External volume | Exposes the landing prefix as `/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/` | Read |
| `de-dbx-03-medallion-taxi-pipeline` | Databricks | Lakeflow pipeline (Serverless, SQL) | Builds all bronze, silver, and gold tables | Read and write |
| `transformations` folder (`01_bronze.sql`, `02_silver.sql`, `03_gold.sql`) | Databricks | Workspace folder with pipeline source files | Holds the pipeline code | Not applicable |
| `bronze_yellow_trips` | Databricks | Streaming table | Raw trips, loaded incrementally by Auto Loader | Write (by the pipeline) |
| `bronze_taxi_zones` | Databricks | Materialized view | Raw zone lookup | Write (by the pipeline) |
| `silver_yellow_trips` | Databricks | Streaming table | Cleaned trips, with expectations | Write (by the pipeline) |
| `silver_taxi_zones` | Databricks | Materialized view | Typed zone lookup | Write (by the pipeline) |
| `gold_daily_borough_summary` | Databricks | Materialized view | Daily trips, revenue, and tipping by pickup borough | Write (by the pipeline) |
| `gold_pickup_zone_summary` | Databricks | Materialized view | Trips and revenue per pickup zone | Write (by the pipeline) |
| `de-dbx-03-pipeline-sp` | Databricks | Service principal | Runs the pipeline and the job | Read and write |
| `de-dbx-03-medallion-taxi-job` | Databricks | Job (file arrival trigger) | Runs the pipeline when a new trip file lands | Not applicable |

Reused, not created: bucket `de-use-cases`, catalog `de_use_cases`, role `de-dbx-s3-read-role`, and credential `de_dbx_s3_read_credential`.

## Step-by-step guide

### Step 1. Download the source files and upload them to the landing prefixes

**Goal.** Put one month of real trip data and the zone lookup in S3.

**Why.** Each entity has its own landing folder, as in scenario 02, so each bronze table reads one folder with one schema. Parquet is a columnar, compressed file format: it stores data column by column, with the schema and types embedded in the file. Spark reads only the columns a query needs, and does not have to guess types. CSV is plain text, so types must be inferred or declared.

**Do it.** Download both files from the NYC TLC Trip Record Data page. Create both prefixes and upload each file to its folder:

| File | Landing prefix |
| --- | --- |
| `yellow_tripdata_2025-01.parquet` | `s3://de-use-cases/databricks/03-medallion-taxi/landing/yellow_trips/` |
| `taxi_zone_lookup.csv` | `s3://de-use-cases/databricks/03-medallion-taxi/landing/taxi_zones/` |

**What each option means.**

- `landing/` holds files exactly as downloaded, before any processing.
- `yellow_trips/` and `taxi_zones/` keep one entity, and one schema, per folder.
- No IAM change was needed. The shared role `de-dbx-s3-read-role` from scenario 02 already reads everything under `databricks/*`.

**Verify.** The owner confirmed on December 14, 2026 that both files were downloaded from the NYC TLC Trip Record Data page and uploaded. File sizes and row counts were not supplied.

**If it fails.** No errors were hit.

### Step 2. Create the external location, schema, and landing volume

**Goal.** Govern the landing prefix in Unity Catalog and expose it as a volume, then profile the raw trips.

**Why.** An external location lets Unity Catalog control the S3 path. A volume gives code a simple `/Volumes/...` path. Profiling the data first shows which quality rules silver needs.

**Do it.** Create these objects:

| Object | Name | Details |
| --- | --- | --- |
| External location | `de_dbx_03_landing_location` | URL `s3://de-use-cases/databricks/03-medallion-taxi/landing/`; credential `de_dbx_s3_read_credential` (read-only); file events **Automatic** from the start |
| Schema | `de_use_cases.dbx_03_medallion_taxi` | Holds this scenario's volume and pipeline tables |
| External volume | `de_use_cases.dbx_03_medallion_taxi.landing` | Over the landing URL; path `/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/` |

The volume was first created with the same name as the external location, then renamed:

```sql
ALTER VOLUME de_use_cases.dbx_03_medallion_taxi.de_dbx_03_landing_location RENAME TO landing;
```

Then profile the January file with `read_files`. The queries were of this form:

```sql
SELECT COUNT(*)
FROM read_files('/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/yellow_trips/', format => 'parquet');

SELECT MIN(tpep_pickup_datetime), MAX(tpep_pickup_datetime), MIN(fare_amount), MIN(trip_distance)
FROM read_files('/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/yellow_trips/', format => 'parquet');
```

**What each option means.**

- **File events: Automatic** lets Databricks learn about new files from S3 notifications, which the file arrival trigger in step 6b relies on.
- A rename changes only the Unity Catalog name. The files and the S3 path stay the same. The shorter name `landing` avoids confusing the volume with the external location, and matches scenario 02.
- Spark code reads the volume path (`/Volumes/...`), not the `s3://` URL. Reading through the volume is governed by `READ VOLUME`. Reading the raw URL would need `READ FILES` on the external location instead.
- There is no `pipeline_state` volume this time. Lakeflow pipelines manage their own checkpoints and schema locations.
- `format => 'parquet'` reads Parquet; the types come from the file itself.

**Verify.** The owner confirmed on December 14, 2026 that each object was created and worked. The profiling found:

| Finding | Value | Planned silver rule |
| --- | --- | --- |
| Row count | 3,475,226 | Baseline for comparing bronze and silver counts |
| Earliest pickup | 2024-12-31 20:47:55 | Pickup must fall within the file's month |
| Latest pickup | 2025-02-01 00:00:44 | Pickup must fall within the file's month |
| Lowest `fare_amount` | -900 | `fare_amount >= 0` |
| Lowest `trip_distance` | 0 | `trip_distance > 0` |

Even one month of real data breaks all three rules. Step 4 turns them into expectations and records how many rows each one catches.

**If it fails.** No errors were hit. The volume name was corrected with a rename, shown above.

### Step 3. Bronze with a Lakeflow pipeline

**Goal.** Load the raw trips and zones into bronze tables, with no filtering.

**Why.** Bronze keeps every raw row, including bad records, so nothing is lost and silver can decide what to do with them. The plan called for bronze streaming tables loaded by Auto Loader from Parquet and CSV. The zone lookup ended up as a materialized view, because it is small and rarely changes.

**Do it.** Create the pipeline:

| Setting | Value |
| --- | --- |
| Pipeline | `de-dbx-03-medallion-taxi-pipeline` |
| Default catalog and schema | `de_use_cases`, `dbx_03_medallion_taxi` |
| Compute | Serverless |
| Language | SQL, in file `01_bronze.sql` |

It defines two tables:

| Table | Type | Definition |
| --- | --- | --- |
| `bronze_yellow_trips` | Streaming table | `STREAM read_files(...)` on `landing/yellow_trips/` as Parquet, plus `_source_file` and `_ingested_at` |
| `bronze_taxi_zones` | Materialized view | `read_files(...)` on `landing/taxi_zones/` as CSV with header |

The code and its Python equivalent are in [Step 3 reference: bronze in SQL vs Python](#step-3-reference-bronze-in-sql-vs-python).

**What each option means.**

- `STREAM read_files(...)` is Auto Loader: it reads only new files, and the pipeline manages the checkpoint.
- `_metadata.file_path AS _source_file` records which file each row came from.
- `current_timestamp() AS _ingested_at` records when the row was loaded.
- `TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')` lets the table store `TIMESTAMP_NTZ` values. See **If it fails.**

**Verify.** The owner confirmed on December 14, 2026 that the pipeline update succeeded and the counts matched. `bronze_yellow_trips` has 3,475,226 rows, exactly the count from the step 2 profiling. Bronze loaded every raw row with no filtering, including the bad records. Silver deals with those. The owner reported that the zone count also matched expectations; the TLC lookup has about 265 zones.

**If it fails.** The first update failed with `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT` for `timestampNtz`.

- `TIMESTAMP` is an absolute instant. Spark stores it in UTC and displays it in the session time zone.
- `TIMESTAMP_NTZ` ("no time zone") is a wall-clock date and time with no zone attached, displayed as stored.
- The TLC Parquet files store pickup and dropoff times as local New York wall-clock values without a zone, so Spark reads them as `TIMESTAMP_NTZ`.
- A Delta table can store `TIMESTAMP_NTZ` only with the `timestampNtz` table feature. Delta does not enable it silently, because older readers cannot read such tables.

**Fix:** declare the feature in the `CREATE` statement:

```sql
TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')
```

The pipeline owns the table definition, so the property belongs in the code, not in a manual `ALTER TABLE` that the next full refresh would not reproduce.

Bronze keeps the raw type, so the stored values are exactly what the source sent. Whether to convert to `TIMESTAMP`, and which time zone to use, is a deliberate silver decision. The zones CSV has no timestamps and needs no property.

#### Step 3 reference: bronze in SQL vs Python

> Reference for step 3. It shows the same bronze tables written both ways, so either spelling is recognizable.

**SQL** (the version the owner is running):

```sql
CREATE OR REFRESH STREAMING TABLE bronze_yellow_trips
COMMENT "Raw NYC yellow taxi trips, loaded incrementally from S3"
TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')
AS SELECT *, _metadata.file_path AS _source_file, current_timestamp() AS _ingested_at
FROM STREAM read_files('/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/yellow_trips/', format => 'parquet');

CREATE OR REFRESH MATERIALIZED VIEW bronze_taxi_zones
COMMENT "Raw NYC taxi zone lookup"
AS SELECT * FROM read_files('/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/taxi_zones/', format => 'csv', header => true);
```

**Python** (equivalent):

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp

TRIPS_PATH = "/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/yellow_trips/"
ZONES_PATH = "/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/taxi_zones/"

@dp.table(
    name="bronze_yellow_trips",
    comment="Raw NYC yellow taxi trips, loaded incrementally from S3",
    table_properties={"delta.feature.timestampNtz": "supported"},
)
def bronze_yellow_trips():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .load(TRIPS_PATH)
            .select("*",
                    col("_metadata.file_path").alias("_source_file"),
                    current_timestamp().alias("_ingested_at")))

@dp.materialized_view(name="bronze_taxi_zones", comment="Raw NYC taxi zone lookup")
def bronze_taxi_zones():
    return spark.read.format("csv").option("header", True).load(ZONES_PATH)
```

| SQL | Python | What it means |
| --- | --- | --- |
| `CREATE OR REFRESH STREAMING TABLE ... FROM STREAM read_files(...)` | `@dp.table` returning `spark.readStream.format("cloudFiles")...` | Auto Loader. Reads only new files; the pipeline manages the checkpoint. |
| `CREATE OR REFRESH MATERIALIZED VIEW ... FROM read_files(...)` | `@dp.materialized_view` returning `spark.read...` | Batch read. No Auto Loader and no checkpoint; recomputed on each refresh. |
| `TBLPROPERTIES (...)` | `table_properties={...}` | Delta table properties, such as enabling `timestampNtz` |
| `COMMENT "..."` | `comment="..."` | Table description shown in Catalog Explorer |

**Rule of thumb:** a streaming read goes into a streaming table: Auto Loader, incremental, append-only. A batch read goes into a materialized view, which is recomputed. Trips keep arriving every month, so they stream. The zone lookup is small and rarely changes, so a full recompute is fine.

**Naming:** `import dlt` with `@dlt.table` is the original Delta Live Tables API. The current name is Lakeflow Declarative Pipelines (Spark Declarative Pipelines in open source), spelled `from pyspark import pipelines as dp` with `@dp.table` and `@dp.materialized_view`. It is the same engine, and the old import still works. Use whichever spelling the pipeline editor generates.

**Cross-platform:** a Databricks materialized view is a table type that a pipeline manages and refreshes. Snowflake's materialized view is a separate, more limited feature. A Databricks materialized view can join and aggregate several tables, which gold relies on in step 5. Snowflake's closest equivalent to this declarative model is Dynamic Tables. Check Snowflake's current limits in its docs before the Snowflake scenario.

### Step 4. Silver with expectations

**Goal.** Clean and type the trips, and measure how many rows break each quality rule.

**Why.** Step 2's profiling showed negative fares, zero distances, and out-of-month pickups. Expectations turn those findings into rules, and the pipeline counts every violation. The plan said silver would be typed, cleaned, and deduplicated, with expectations that warn, drop, or fail. The final version uses warn and drop, and does no deduplication (see below).

**Do it.** Add file `02_silver.sql` to the pipeline. It defines:

| Table | Type | Source |
| --- | --- | --- |
| `silver_yellow_trips` | Streaming table | `STREAM(bronze_yellow_trips)` |
| `silver_taxi_zones` | Materialized view | `bronze_taxi_zones` |

The SQL:

```sql
CREATE OR REFRESH STREAMING TABLE silver_yellow_trips (
  CONSTRAINT pickup_in_file_month
    EXPECT (date_format(pickup_ts, 'yyyy-MM') = source_month) ON VIOLATION DROP ROW,
  CONSTRAINT non_negative_fare
    EXPECT (fare_amount >= 0)                                 ON VIOLATION DROP ROW,
  CONSTRAINT positive_distance
    EXPECT (trip_distance > 0)                                ON VIOLATION DROP ROW,
  CONSTRAINT dropoff_after_pickup
    EXPECT (dropoff_ts > pickup_ts)                           ON VIOLATION DROP ROW,
  CONSTRAINT passenger_count_known
    EXPECT (passenger_count IS NOT NULL)
)
COMMENT "Cleaned NYC yellow taxi trips"
TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')
AS SELECT
  VendorID                AS vendor_id,
  tpep_pickup_datetime    AS pickup_ts,
  tpep_dropoff_datetime   AS dropoff_ts,
  passenger_count,
  trip_distance,
  PULocationID            AS pickup_location_id,
  DOLocationID            AS dropoff_location_id,
  payment_type,
  fare_amount,
  tip_amount,
  total_amount,
  regexp_extract(_source_file, 'yellow_tripdata_(\\d{4}-\\d{2})', 1) AS source_month,
  _source_file,
  _ingested_at
FROM STREAM(bronze_yellow_trips);

CREATE OR REFRESH MATERIALIZED VIEW silver_taxi_zones
COMMENT "Typed NYC taxi zone lookup"
AS SELECT
  CAST(LocationID AS INT) AS location_id,
  Borough                 AS borough,
  Zone                    AS zone,
  service_zone
FROM bronze_taxi_zones;
```

**What each option means.**

The three expectation actions:

| Action | SQL | Effect |
| --- | --- | --- |
| Warn | no `ON VIOLATION` clause | Keeps the row and counts the failure. Shown as **ALLOW** in the UI. |
| Drop | `ON VIOLATION DROP ROW` | Removes the row from the target and counts it. |
| Fail | `ON VIOLATION FAIL UPDATE` | Stops the pipeline update on the first violation. Use for rules that must never break. |

- Expectations test the **output** columns, so rules use the new names, such as `pickup_ts` instead of `tpep_pickup_datetime`.
- `source_month` comes from the file name instead of a hard-coded `'2025-01'`. The same rule then works unchanged when February's file arrives in step 6.
- **No deduplication:** the trip data has no natural trip key, so there is nothing reliable to deduplicate on. Streaming deduplication also needs a watermark to bound its state. Bronze loads each file once through Auto Loader, so file-level duplicates are already prevented.
- Silver keeps `TIMESTAMP_NTZ` for the timestamps, so it needs the same `timestampNtz` property as bronze.
- `CAST(LocationID AS INT)` types the zone key so it can join to `pickup_location_id`.

**Verify.** The owner confirmed on December 14, 2026 that the pipeline built the silver tables from file `02_silver.sql`. Data quality results, from the pipeline's Expectations panel:

| Outcome | Rows | Share |
| --- | --- | --- |
| Written to silver | 3,253,288 | 93.6% |
| Dropped | 221,938 | 6.4% |
| Total from bronze | 3,475,226 | 100% |

| Expectation | Action | Failed records | Fail % |
| --- | --- | --- | --- |
| `passenger_count_known` | Warn (ALLOW) | 540,149 | 15.5% |
| `non_negative_fare` | Drop | 144,118 | 4.1% |
| `positive_distance` | Drop | 90,893 | 2.6% |
| `dropoff_after_pickup` | Drop | 2,051 | < 0.1% |
| `pickup_in_file_month` | Drop | 22 | < 0.1% |

- The 540,149 passenger count failures are kept in silver, because the rule only warns.
- The drop rule failures add up to 237,084, more than the 221,938 rows dropped. Some rows break several rules at once, such as a negative fare with zero distance, but each is dropped once.
- 3,253,288 written plus 221,938 dropped equals the 3,475,226 bronze rows, so every row is accounted for.

**If it fails.** No errors were hit.

### Step 5. Gold materialized views

**Goal.** Build reporting aggregates joined to zone names.

**Why.** Gold reads silver as a batch and aggregates it. Each update refreshes the result to match silver, incrementally where Databricks can. A streaming table only appends new rows, so it could not update yesterday's totals when late data arrives. A Databricks materialized view can also join and aggregate several tables, which these two views do.

**Do it.** Add file `03_gold.sql` to the pipeline:

```sql
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_borough_summary
COMMENT "Daily trips, revenue and tipping by pickup borough"
AS SELECT
  CAST(t.pickup_ts AS DATE)                                     AS trip_date,
  COALESCE(z.borough, 'Unknown')                                AS pickup_borough,
  COUNT(*)                                                      AS trips,
  ROUND(SUM(t.total_amount), 2)                                 AS revenue,
  ROUND(AVG(t.trip_distance), 2)                                AS avg_distance_miles,
  ROUND(SUM(t.tip_amount) / NULLIF(SUM(t.fare_amount), 0) * 100, 1) AS tip_pct_of_fare
FROM silver_yellow_trips t
LEFT JOIN silver_taxi_zones z
  ON t.pickup_location_id = z.location_id
GROUP BY ALL;

CREATE OR REFRESH MATERIALIZED VIEW gold_pickup_zone_summary
COMMENT "Trips and revenue per pickup zone"
AS SELECT
  COALESCE(z.borough, 'Unknown') AS pickup_borough,
  COALESCE(z.zone, 'Unknown')    AS pickup_zone,
  COUNT(*)                       AS trips,
  ROUND(SUM(t.total_amount), 2)  AS revenue,
  ROUND(AVG(t.total_amount), 2)  AS avg_trip_amount
FROM silver_yellow_trips t
LEFT JOIN silver_taxi_zones z
  ON t.pickup_location_id = z.location_id
GROUP BY ALL;
```

**What each option means.**

| Construct | Why |
| --- | --- |
| `LEFT JOIN` | Keeps every trip, even one whose `pickup_location_id` has no match in the zone lookup. An inner join would silently drop those trips, and gold totals would no longer match silver. |
| `COALESCE(z.borough, 'Unknown')` | Returns the first non-null value, so unmatched trips are grouped under `Unknown` instead of `NULL`. |
| `NULLIF(SUM(t.fare_amount), 0)` | Returns `NULL` when the sum is 0, so the tip percentage becomes `NULL` instead of failing with a divide-by-zero. |
| `GROUP BY ALL` | Groups by every selected column that is not an aggregate, without repeating them. |

**Verify.** The owner confirmed on December 14, 2026 that the pipeline built the gold tables from file `03_gold.sql`.

| Check | Result |
| --- | --- |
| `SUM(trips)` in gold | 3,253,288, equal to the `silver_yellow_trips` row count. Gold reconciles with silver, so the `LEFT JOIN` dropped no trips. |
| Top 5 pickup zones by trips | Ranks 1 to 3 in Manhattan, rank 4 in Queens, rank 5 in Manhattan |

The zone names in the top 5 were not supplied.

**If it fails.** No errors were hit.

### Step 6a. Load February incrementally

**Goal.** Add a second month and prove that only the new data is processed.

**Why.** Real sources keep growing. A normal update is the incremental path, and the one a schedule or trigger runs. A full refresh would instead clear the checkpoints and reprocess every file.

**Do it.**

- Upload `yellow_tripdata_2025-02.parquet` to `landing/yellow_trips/`.
- Run a normal pipeline update, not a full refresh.

**What each option means.** What each layer did:

| Layer | Behavior |
| --- | --- |
| Bronze | Auto Loader's checkpoint already listed the January file, so only February's rows were written. |
| Silver | The same expectations applied. `pickup_in_file_month` compared against `2025-02` automatically, because `source_month` comes from the file name. |
| Gold | The materialized views were refreshed over both months. |

**Verify.** The owner confirmed on December 14, 2026 that the second month loaded incrementally. Verification query:

```sql
SELECT source_month, COUNT(*) AS trips
FROM de_use_cases.dbx_03_medallion_taxi.silver_yellow_trips
GROUP BY source_month
ORDER BY source_month;
```

- January stays at 3,253,288, so the update did not reprocess or duplicate it.
- `SUM(trips)` in gold equals the January plus February silver counts.

The exact February counts were not supplied.

**If it fails.** No errors were hit.

### Step 6b. Run the pipeline as a service principal with a file arrival job

**Goal.** Run the pipeline unattended, as a service principal, whenever a new month's file lands.

**Why.** Jobs should not run as a person. The plan said "on a schedule". A file arrival trigger replaced it, so the pipeline runs when a new month's file lands rather than at fixed times.

**Do it.** Create the service principal `de-dbx-03-pipeline-sp` and assign it to the workspace as **User**. The owner was granted **Use** on it.

Run the Unity Catalog grants, with `<sp-application-id>` standing for its Application ID:

```sql
GRANT USE CATALOG ON CATALOG de_use_cases TO `<sp-application-id>`;
GRANT USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA de_use_cases.dbx_03_medallion_taxi TO `<sp-application-id>`;
GRANT READ VOLUME ON VOLUME de_use_cases.dbx_03_medallion_taxi.landing TO `<sp-application-id>`;
```

Give the service principal **Can Run** on the pipeline, and share the pipeline's `transformations` folder with it as **Can View** (see **If it fails** for why). Then configure the pipeline and job:

| Setting | Value |
| --- | --- |
| Pipeline **Run as** | `de-dbx-03-pipeline-sp` |
| Job | `de-dbx-03-medallion-taxi-job` |
| Task | `refresh_medallion`, type Pipeline, on `de-dbx-03-medallion-taxi-pipeline` |
| Job **Run as** | `de-dbx-03-pipeline-sp` |
| Trigger | File arrival on `/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/yellow_trips/` |
| Update type | Refresh all: a normal update of every table, not a full refresh |

**What each option means.**

- `USE CATALOG` and `USE SCHEMA` let the service principal see inside the catalog and schema.
- `CREATE TABLE` and `CREATE MATERIALIZED VIEW` let it create and write the pipeline's tables.
- `READ VOLUME` lets it read the landing files.
- **Use** on a service principal lets the owner set it as **Run as**.
- **Trigger: File arrival** starts a run when a new file lands in the watched volume path.

Three separate permission layers:

| Layer | Permission | What it allows |
| --- | --- | --- |
| Pipeline object | **Can Run** | Start and stop the pipeline |
| Source files folder | **Can View** | Read the pipeline's code |
| Unity Catalog | Grants on the catalog, schema, and volume | Read and write the data |

**Verify.** The owner confirmed on December 14, 2026 that the job ran the pipeline successfully as the service principal. No new files had arrived, so no rows were added, as expected.

**If it fails.** Two issues were hit, in order:

1. `UNAUTHORIZED_ERROR ... does not have Run permissions on pipeline`. Unity Catalog grants do not cover the pipeline object, which has its own permission list. **Fix:** gave the service principal **Can Run** on the pipeline. The levels are cumulative (Can View, then Can Run, then Can Manage), so Can Run alone is enough: it can start and stop updates, but not edit the pipeline.
2. The update stayed at **Created…**, and the job kept re-running it after failures. The service principal could not read the pipeline's `.sql` source files, which are workspace files with their own permissions. **Fix:** shared the pipeline's `transformations` folder with the service principal as **Can View**. Files inside inherit folder permissions, including files added later.

While an update waits for compute, it shows **Created…** with an empty graph; a few minutes there is normal. A "re-run after failure" message means the update is failing and retrying. The first error is in the failed update's event log.

## Troubleshooting summary

| Error or symptom | Cause | Fix |
| --- | --- | --- |
| First pipeline update fails with `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT` for `timestampNtz` | The TLC Parquet timestamps are read as `TIMESTAMP_NTZ`, and Delta needs the `timestampNtz` table feature to store them | Add `TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')` to the `CREATE` statement of every table that keeps `TIMESTAMP_NTZ` (bronze and silver trips) |
| Volume created with the same name as the external location | Naming slip when creating the volume | `ALTER VOLUME ... RENAME TO landing`; only the Unity Catalog name changes |
| `UNAUTHORIZED_ERROR ... does not have Run permissions on pipeline` | Unity Catalog grants do not cover the pipeline object, which has its own permission list | Give the service principal **Can Run** on the pipeline |
| Update stays at **Created…** and the job keeps re-running it after failures | The service principal could not read the pipeline's `.sql` source files | Share the `transformations` folder with the service principal as **Can View** |

## Production notes

- **Profile real data first.** Simple `MIN` and `MAX` queries in step 2 revealed negative fares, zero distances, and out-of-month pickups before any rule was written.
- **Choose expectation actions deliberately.** `DROP` and warn have different costs. Dropping trips with no passenger count would have lost 540,149 otherwise usable trips, so that rule only warns.
- **Reconcile row counts across layers.** Bronze rows must equal silver rows written plus rows dropped, and the gold `SUM(trips)` must equal silver.
- **Use `LEFT JOIN` in gold** so unmatched lookup keys show as `Unknown` instead of silently disappearing.
- **Derive validity rules from the data** instead of hard-coding them. `source_month` comes from the file name, so the month rule works for every new file.
- **`TIMESTAMP_NTZ` needs the `timestampNtz` table feature.** Declare it in the table definition.
- **Streaming tables for growing sources; materialized views for lookups and aggregates.**
- **One service principal per pipeline,** covering all three permission layers: pipeline object, source files, and Unity Catalog data.
- **Deploy pipeline code from Git** with Databricks Asset Bundles in production, instead of from a personal workspace folder. That also removes the folder-sharing step.

## Cleanup and cost

**What keeps costing money:**

- The job's file arrival trigger stays active. Every new file in `landing/yellow_trips/` starts a run.
- Each run is a Serverless pipeline update, billed while it runs. Gold materialized views are refreshed on every update.
- S3 storage for the landing files: two months of trip Parquet (3,475,226 raw rows for January alone) and the zone CSV. Delta files for the bronze, silver, and gold tables also take storage.
- File events set to **Automatic** on `de_dbx_03_landing_location` use S3 notification resources (SNS/SQS) that Databricks sets up. They cost little, but stay until the external location's file events are turned off or the location is removed.

**How to pause:** pause the job's file arrival trigger on `de-dbx-03-medallion-taxi-job`. The pipeline then runs only when started by hand.

**How to remove the objects, if you ever want to.** This is documentation only, not an instruction. Remove them in dependency order, from the consumers down to storage:

1. Job `de-dbx-03-medallion-taxi-job`.
2. Pipeline `de-dbx-03-medallion-taxi-pipeline`, its gold, silver, and bronze tables, and the `transformations` folder.
3. Grants to the service principal, then service principal `de-dbx-03-pipeline-sp`.
4. Volume `landing`, then schema `dbx_03_medallion_taxi`. Keep catalog `de_use_cases`; other scenarios use it.
5. External location `de_dbx_03_landing_location`, which also ends its file events. Keep storage credential `de_dbx_s3_read_credential` and role `de-dbx-s3-read-role`; they are shared by the Databricks scenarios from scenario 02 on.
6. The `databricks/03-medallion-taxi/` prefix. Keep bucket `de-use-cases`; other scenarios use it.

## Self-check questions

<details>
<summary>1. Why is bronze_yellow_trips a streaming table but bronze_taxi_zones a materialized view?</summary>

Trips keep arriving every month, so they stream: Auto Loader reads only new files, incrementally. The zone lookup is small and rarely changes, so a full recompute on each refresh is fine.
</details>

<details>
<summary>2. Why did the first pipeline update fail, and why is the fix in the code rather than an ALTER TABLE?</summary>

The TLC Parquet files store timestamps without a zone, so Spark reads them as `TIMESTAMP_NTZ`. Delta needs the `timestampNtz` table feature for that, and does not enable it silently. The pipeline owns the table definition, so a manual `ALTER TABLE` would not survive the next full refresh. `TBLPROPERTIES ('delta.feature.timestampNtz' = 'supported')` in the `CREATE` statement does.
</details>

<details>
<summary>3. The drop rules failed 237,084 times, but only 221,938 rows were dropped. Why?</summary>

Some rows break several rules at once, such as a negative fare with zero distance, but each row is dropped once. The check that matters is 3,253,288 written plus 221,938 dropped equals the 3,475,226 bronze rows.
</details>

<details>
<summary>4. Why does gold use LEFT JOIN and COALESCE instead of an inner join?</summary>

An inner join would silently drop trips whose `pickup_location_id` has no zone match, and gold totals would no longer match silver. `LEFT JOIN` keeps every trip, and `COALESCE` groups unmatched trips under `Unknown`. Gold's `SUM(trips)` equals 3,253,288, the silver count.
</details>

<details>
<summary>5. Which three permission layers does the service principal need to run the pipeline?</summary>

**Can Run** on the pipeline object, to start and stop it. **Can View** on the `transformations` folder, to read the code. Unity Catalog grants on the catalog, schema, and volume, to read and write the data. Missing the first gave `UNAUTHORIZED_ERROR`; missing the second left the update stuck at **Created…**.
</details>

## Next scenario

[Snowflake scenario 01: Load NYC taxi data from Amazon S3 into Snowflake](../../snowflake/01-load-from-s3/README.md)

## Documentation approach

Add setup steps to the completed log only after the owner executes them successfully and confirms the result. Explain new commands, options, arguments, and settings before execution. Proceed one step at a time.
