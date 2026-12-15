# Scenario 03: Medallion pipeline on NYC taxi data with Lakeflow Declarative Pipelines

Objective: build a bronze, silver, and gold medallion pipeline on real open data, NYC TLC yellow taxi trips (Parquet) plus the taxi zone lookup (CSV), using Lakeflow Declarative Pipelines (formerly Delta Live Tables) with data quality expectations. This scenario reuses the workspace, bucket, catalog, and shared storage credential from [scenario 02](../02-autoloader-bronze/README.md).

Status: **completed** on December 14, 2026. All six planned steps are in the completed log.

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

## Why real data

Scenarios 01 and 02 used a few hand-written rows. Real data has real quality problems: negative fares, zero trip distances, nulls, and pickup timestamps outside the file's month. The silver layer must find and handle them, and the pipeline's data quality metrics show how many records each rule caught.

## Key concepts

| Concept | Meaning |
| --- | --- |
| Medallion layers | Bronze holds raw data as it arrived. Silver holds cleaned, typed, deduplicated data. Gold holds business-level aggregates ready for reporting. |
| Lakeflow Declarative Pipelines | A Databricks framework, formerly Delta Live Tables, where you declare tables and their queries. Databricks works out the order, runs them, and manages checkpoints, retries, and infrastructure. |
| Streaming table vs materialized view | A streaming table processes each new input row once, which suits append-only ingestion such as bronze and silver. A materialized view stores a query result and refreshes it to match its sources, which suits aggregates such as gold. |
| Expectations | Data quality rules on a table, for example `fare_amount >= 0`. On violation a rule can warn (keep the row and count it), drop the row, or fail the update. |
| Data quality metrics and event log | Each pipeline update records, per expectation, how many rows passed and failed. The event log stores these metrics with lineage and run history, and can be queried. |

## Source data

From the NYC TLC Trip Record Data page (`nyc.gov/site/tlc/about/tlc-trip-record-data.page`):

| File | Format | Use |
| --- | --- | --- |
| `yellow_tripdata_2025-01.parquet` | Parquet | Yellow taxi trips for January 2025 |
| `taxi_zone_lookup.csv` | CSV | Maps `LocationID` to borough and zone |
| Yellow trips data dictionary | PDF | Column meanings and codes; reference only, not uploaded |

## Paths

| Item | Value |
| --- | --- |
| Trip landing files | `s3://de-use-cases/databricks/03-medallion-taxi/landing/yellow_trips/` |
| Zone landing files | `s3://de-use-cases/databricks/03-medallion-taxi/landing/taxi_zones/` |
| Catalog and schema | `de_use_cases.dbx_03_medallion_taxi` |
| Landing volume | `/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/` |

## Planned steps

This was the plan. All six steps are now completed; see the completed log.

1. Download one month of yellow trips and the zone lookup, and upload them to the landing prefixes.
2. Create the external location (reusing the shared credential `de_dbx_s3_read_credential`), the schema, and the landing volume.
3. Create the Lakeflow pipeline with bronze streaming tables, loaded by Auto Loader from Parquet and CSV.
4. Build silver: typed, cleaned, and deduplicated trips, with expectations that warn, drop, or fail on bad records.
5. Build gold: materialized views joined to zones, such as daily trips and revenue by borough, and top pickup zones.
6. Load a second month incrementally, then run the pipeline as a service principal on a schedule.

## Completed steps

### 1. Download the source files and upload them to the landing prefixes

The owner confirmed on December 14, 2026 that both files were downloaded from the NYC TLC Trip Record Data page and uploaded.

| File | Landing prefix |
| --- | --- |
| `yellow_tripdata_2025-01.parquet` | `s3://de-use-cases/databricks/03-medallion-taxi/landing/yellow_trips/` |
| `taxi_zone_lookup.csv` | `s3://de-use-cases/databricks/03-medallion-taxi/landing/taxi_zones/` |

Each entity has its own landing folder, as in scenario 02, so each bronze table reads one folder with one schema.

The owner created both prefixes and uploaded each file to its folder.

Parquet is a columnar, compressed file format: it stores data column by column, with the schema and types embedded in the file. Spark reads only the columns a query needs, and does not have to guess types. CSV is plain text, so types must be inferred or declared.

No IAM change was needed. The shared role `de-dbx-s3-read-role` from scenario 02 already reads everything under `databricks/*`.

File sizes and row counts were not supplied.

### 2. Create the external location, schema, and landing volume

The owner confirmed on December 14, 2026 that each of the following was created and worked.

| Object | Name | Details |
| --- | --- | --- |
| External location | `de_dbx_03_landing_location` | URL `s3://de-use-cases/databricks/03-medallion-taxi/landing/`; credential `de_dbx_s3_read_credential` (read-only); file events **Automatic** from the start |
| Schema | `de_use_cases.dbx_03_medallion_taxi` | Holds this scenario's volume and pipeline tables |
| External volume | `de_use_cases.dbx_03_medallion_taxi.landing` | Over the landing URL; path `/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/` |

The volume was first created with the same name as the external location, then renamed:

```sql
ALTER VOLUME de_use_cases.dbx_03_medallion_taxi.de_dbx_03_landing_location RENAME TO landing;
```

A rename changes only the Unity Catalog name. The files and the S3 path stay the same. The shorter name avoids confusing the volume with the external location, and matches scenario 02.

Spark code reads the volume path (`/Volumes/...`), not the `s3://` URL. Reading through the volume is governed by `READ VOLUME`. Reading the raw URL would need `READ FILES` on the external location instead.

There is no `pipeline_state` volume this time. Lakeflow pipelines manage their own checkpoints and schema locations.

**Profiling the raw trips.** Before designing silver, the owner profiled the January file with `read_files`. The queries were of this form:

```sql
SELECT COUNT(*)
FROM read_files('/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/yellow_trips/', format => 'parquet');

SELECT MIN(tpep_pickup_datetime), MAX(tpep_pickup_datetime), MIN(fare_amount), MIN(trip_distance)
FROM read_files('/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/yellow_trips/', format => 'parquet');
```

| Finding | Value | Planned silver rule |
| --- | --- | --- |
| Row count | 3,475,226 | Baseline for comparing bronze and silver counts |
| Earliest pickup | 2024-12-31 20:47:55 | Pickup must fall within the file's month |
| Latest pickup | 2025-02-01 00:00:44 | Pickup must fall within the file's month |
| Lowest `fare_amount` | -900 | `fare_amount >= 0` |
| Lowest `trip_distance` | 0 | `trip_distance > 0` |

Even one month of real data breaks all three rules. Step 4 turns them into expectations and records how many rows each one catches.

### 3. Bronze with a Lakeflow pipeline

The owner confirmed on December 14, 2026 that the pipeline update succeeded and the counts matched.

| Setting | Value |
| --- | --- |
| Pipeline | `de-dbx-03-medallion-taxi-pipeline` |
| Default catalog and schema | `de_use_cases`, `dbx_03_medallion_taxi` |
| Compute | Serverless |
| Language | SQL, in file `01_bronze.sql` |

| Table | Type | Definition |
| --- | --- | --- |
| `bronze_yellow_trips` | Streaming table | `STREAM read_files(...)` on `landing/yellow_trips/` as Parquet, plus `_source_file` and `_ingested_at` |
| `bronze_taxi_zones` | Materialized view | `read_files(...)` on `landing/taxi_zones/` as CSV with header |

The code and its Python equivalent are in [Step 3 reference: bronze in SQL vs Python](#step-3-reference-bronze-in-sql-vs-python).

**Results:** `bronze_yellow_trips` has 3,475,226 rows, exactly the count from the step 2 profiling. Bronze loaded every raw row with no filtering, including the bad records. Silver deals with those. The owner reported that the zone count also matched expectations; the TLC lookup has about 265 zones.

**Issue hit:** the first update failed with `DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT` for `timestampNtz`.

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

### Step 3 reference: bronze in SQL vs Python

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

### 4. Silver with expectations

The owner confirmed on December 14, 2026 that the pipeline built the silver tables from file `02_silver.sql`.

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

**Expectation actions**

| Action | SQL | Effect |
| --- | --- | --- |
| Warn | no `ON VIOLATION` clause | Keeps the row and counts the failure. Shown as **ALLOW** in the UI. |
| Drop | `ON VIOLATION DROP ROW` | Removes the row from the target and counts it. |
| Fail | `ON VIOLATION FAIL UPDATE` | Stops the pipeline update on the first violation. Use for rules that must never break. |

- Expectations test the **output** columns, so rules use the new names, such as `pickup_ts` instead of `tpep_pickup_datetime`.
- `source_month` comes from the file name instead of a hard-coded `'2025-01'`. The same rule then works unchanged when February's file arrives in step 6.
- **No deduplication:** the trip data has no natural trip key, so there is nothing reliable to deduplicate on. Streaming deduplication also needs a watermark to bound its state. Bronze loads each file once through Auto Loader, so file-level duplicates are already prevented.
- Silver keeps `TIMESTAMP_NTZ` for the timestamps, so it needs the same `timestampNtz` property as bronze.

**Data quality results** (from the pipeline's Expectations panel):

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

### 5. Gold materialized views

The owner confirmed on December 14, 2026 that the pipeline built the gold tables from file `03_gold.sql`.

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

| Construct | Why |
| --- | --- |
| `LEFT JOIN` | Keeps every trip, even one whose `pickup_location_id` has no match in the zone lookup. An inner join would silently drop those trips, and gold totals would no longer match silver. |
| `COALESCE(z.borough, 'Unknown')` | Returns the first non-null value, so unmatched trips are grouped under `Unknown` instead of `NULL`. |
| `NULLIF(SUM(t.fare_amount), 0)` | Returns `NULL` when the sum is 0, so the tip percentage becomes `NULL` instead of failing with a divide-by-zero. |
| `GROUP BY ALL` | Groups by every selected column that is not an aggregate, without repeating them. |

**Why materialized views:** gold reads silver as a batch and aggregates it. Each update refreshes the result to match silver, incrementally where Databricks can. A streaming table only appends new rows, so it could not update yesterday's totals when late data arrives. A Databricks materialized view can also join and aggregate several tables, which these two views do.

**Results:**

| Check | Result |
| --- | --- |
| `SUM(trips)` in gold | 3,253,288, equal to the `silver_yellow_trips` row count. Gold reconciles with silver, so the `LEFT JOIN` dropped no trips. |
| Top 5 pickup zones by trips | Ranks 1 to 3 in Manhattan, rank 4 in Queens, rank 5 in Manhattan |

The zone names in the top 5 were not supplied.

### 6a. Load February incrementally

The owner confirmed on December 14, 2026 that the second month loaded incrementally.

- Uploaded `yellow_tripdata_2025-02.parquet` to `landing/yellow_trips/`.
- Ran a normal pipeline update, not a full refresh.

What each layer did:

| Layer | Behavior |
| --- | --- |
| Bronze | Auto Loader's checkpoint already listed the January file, so only February's rows were written. |
| Silver | The same expectations applied. `pickup_in_file_month` compared against `2025-02` automatically, because `source_month` comes from the file name. |
| Gold | The materialized views were refreshed over both months. |

Verification:

```sql
SELECT source_month, COUNT(*) AS trips
FROM de_use_cases.dbx_03_medallion_taxi.silver_yellow_trips
GROUP BY source_month
ORDER BY source_month;
```

- January stays at 3,253,288, so the update did not reprocess or duplicate it.
- `SUM(trips)` in gold equals the January plus February silver counts.

A full refresh would instead clear the checkpoints and reprocess every file. A normal update is the incremental path, and the one a schedule runs.

The exact February counts were not supplied.

### 6b. Run the pipeline as a service principal with a file arrival job

The owner confirmed on December 14, 2026 that the job ran the pipeline successfully as the service principal.

**Service principal:** `de-dbx-03-pipeline-sp`, assigned to the workspace as **User**. The owner was granted **Use** on it.

**Unity Catalog grants**, with `<sp-application-id>` standing for its Application ID:

```sql
GRANT USE CATALOG ON CATALOG de_use_cases TO `<sp-application-id>`;
GRANT USE SCHEMA, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA de_use_cases.dbx_03_medallion_taxi TO `<sp-application-id>`;
GRANT READ VOLUME ON VOLUME de_use_cases.dbx_03_medallion_taxi.landing TO `<sp-application-id>`;
```

| Setting | Value |
| --- | --- |
| Pipeline **Run as** | `de-dbx-03-pipeline-sp` |
| Job | `de-dbx-03-medallion-taxi-job` |
| Task | `refresh_medallion`, type Pipeline, on `de-dbx-03-medallion-taxi-pipeline` |
| Job **Run as** | `de-dbx-03-pipeline-sp` |
| Trigger | File arrival on `/Volumes/de_use_cases/dbx_03_medallion_taxi/landing/yellow_trips/` |
| Update type | Refresh all: a normal update of every table, not a full refresh |

The plan said "on a schedule". A file arrival trigger replaced it, so the pipeline runs when a new month's file lands rather than at fixed times.

**Issues hit, in order:**

1. `UNAUTHORIZED_ERROR ... does not have Run permissions on pipeline`. Unity Catalog grants do not cover the pipeline object, which has its own permission list. **Fix:** gave the service principal **Can Run** on the pipeline. The levels are cumulative (Can View, then Can Run, then Can Manage), so Can Run alone is enough: it can start and stop updates, but not edit the pipeline.
2. The update stayed at **Created…**, and the job kept re-running it after failures. The service principal could not read the pipeline's `.sql` source files, which are workspace files with their own permissions. **Fix:** shared the pipeline's `transformations` folder with the service principal as **Can View**. Files inside inherit folder permissions, including files added later.

The final run succeeded as the service principal. No new files had arrived, so no rows were added, as expected.

**Three separate permission layers:**

| Layer | Permission | What it allows |
| --- | --- | --- |
| Pipeline object | **Can Run** | Start and stop the pipeline |
| Source files folder | **Can View** | Read the pipeline's code |
| Unity Catalog | Grants on the catalog, schema, and volume | Read and write the data |

While an update waits for compute, it shows **Created…** with an empty graph; a few minutes there is normal. A "re-run after failure" message means the update is failing and retrying. The first error is in the failed update's event log.

## Documentation approach

Add setup steps to the completed log only after the owner executes them successfully and confirms the result. Explain new commands, options, arguments, and settings before execution. Proceed one step at a time.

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
