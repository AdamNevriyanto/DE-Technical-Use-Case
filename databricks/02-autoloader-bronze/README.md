# Scenario 02: Ingest order files into a bronze table with Auto Loader

Objective: incrementally ingest JSON Lines order files from S3 into a bronze Delta table with Auto Loader, loading only new files each run. This scenario reuses the workspace, metastore, bucket, and catalog from [scenario 01](../01-read-from-s3/README.md).

Status: **completed** on December 14, 2026. All six planned steps are in the completed log.

## Flow diagram

```mermaid
flowchart LR
  subgraph AWS
    S3["S3: landing/orders/*.json"]
    EVT["S3 event notification"]
    SNS["SNS topic csms-*"]
    SQS["SQS queue csms-*"]
    ROLE["IAM role de-dbx-s3-read-role"]
  end
  subgraph DBX["Databricks / Unity Catalog"]
    LOC["External location de_dbx_02_landing_location<br/>file events: Automatic"]
    VOL["External volume landing"]
    JOB["Job de-dbx-02-autoloader-bronze-job<br/>file arrival trigger"]
    AL["Auto Loader notebook"]
    STATE["Managed volume pipeline_state<br/>checkpoint + schema location"]
    BRZ["Delta table bronze_orders"]
    SP["Service principal de-dbx-02-autoloader-sp"]
  end
  S3 -->|"object created"| EVT
  EVT --> SNS
  SNS --> SQS
  SQS -->|"file events"| LOC
  LOC -->|"new file detected"| JOB
  SP -->|"run as"| JOB
  JOB -->|"runs"| AL
  LOC -->|"credential de_dbx_s3_read_credential"| ROLE
  ROLE -->|"read-only access"| S3
  AL -->|"reads new files"| VOL
  AL -->|"reads and updates"| STATE
  AL -->|"appends rows"| BRZ
```

## Key concepts

| Concept | Meaning |
| --- | --- |
| Auto Loader | The `cloudFiles` source for Spark Structured Streaming. It detects new files in cloud storage and loads each one once. |
| Checkpoint | A folder where the stream records its progress, including which files are done. A rerun reads it and skips them. |
| Schema location | A folder where Auto Loader stores the schema it inferred and every later change to it, so runs stay consistent. |
| Bronze | The raw layer of the medallion architecture: data as it arrived, with minimal changes, plus load metadata. |
| Schema evolution | How Auto Loader reacts when a file brings a new column: by default the stream stops, records the new column, and picks it up on the next run. Values that do not fit go to `_rescued_data`. |
| File events | A mode where storage notifications tell Databricks which files arrived, instead of Auto Loader listing the whole directory on each run. |

## Paths

| Item | Value |
| --- | --- |
| Landing files | `s3://de-use-cases/databricks/02-autoloader-bronze/landing/orders/` |
| Landing volume (external) | `/Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders/` |
| Checkpoint and schema location | Managed volume `de_use_cases.dbx_02_autoloader_bronze.pipeline_state` |
| Target table | `de_use_cases.dbx_02_autoloader_bronze.bronze_orders` (managed Delta) |

## Planned steps

This was the plan. All six steps are now completed; see the completed log.

1. Create the landing prefix and upload batch 1: `orders_batch_001.json`, 3 JSON Lines rows with `order_id`, `customer`, `amount`, and `order_ts`.
2. Create one shared IAM role and storage credential for the `databricks/` prefix. This applies scenario 01's production note about role sprawl.
3. Create the external location, the schema, and a managed volume for the checkpoint and schema location.
4. Write the Auto Loader notebook (`cloudFiles`, `availableNow` trigger, directory listing mode) that loads into `bronze_orders`.
5. Upload batch 2 to show that only new files load, then batch 3 with a new column to show schema evolution and `_rescued_data`.
6. Enable file events, then run the notebook as a job under the service principal with least-privilege grants.

## Completed steps

### 1. Create the landing prefix and upload batch 1

The owner confirmed on December 13, 2026 that the landing prefix exists and batch 1 is uploaded.

| Item | Value |
| --- | --- |
| Landing prefix | `s3://de-use-cases/databricks/02-autoloader-bronze/landing/orders/` |
| Batch 1 file | `orders_batch_001.json` |
| Format | JSON Lines: one JSON object per line |
| Columns | `order_id`, `customer`, `amount`, `order_ts` |
| Rows | 3 |

In JSON Lines, each line is one complete JSON object, from its opening `{` to its closing `}`, with no surrounding `[ ]` array and no commas between lines:

```json
{"order_id": 1, "customer": "...", "amount": 0.0, "order_ts": "..."}
{"order_id": 2, "customer": "...", "amount": 0.0, "order_ts": "..."}
```

Each line is a complete record, so Spark can read files line by line and split them across workers. Auto Loader reads JSON Lines by default.

Each entity gets its own landing folder, here `orders/`. One Auto Loader stream reads one folder into one table with one schema. Mixing entities in a folder would merge unrelated columns into one inferred schema. The file contents were confirmed by the owner, not independently inspected.

### 2. Create a shared IAM role and storage credential for the `databricks/` prefix

The owner confirmed on December 13, 2026 that **Validate Configuration** passed for the new storage credential. The setup follows the same pattern as scenario 01, steps 4 to 8, but covers the whole `databricks/` prefix.

| Item | Value |
| --- | --- |
| IAM policy | `de-dbx-s3-read-policy` |
| IAM role | `de-dbx-s3-read-role` |
| Inline policy on the role | `de-dbx-allow-self-assume` (`sts:AssumeRole` on the role's own ARN only) |
| Storage credential | `de_dbx_s3_read_credential` (read-only) |

The permission policy grants:

- `s3:GetBucketLocation` on `arn:aws:s3:::de-use-cases`.
- `s3:ListBucket` on `arn:aws:s3:::de-use-cases`, limited by `s3:prefix` to `databricks` and `databricks/*`.
- `s3:GetObject` on `arn:aws:s3:::de-use-cases/databricks/*`.

The trust policy trusts the Databricks Unity Catalog master role and the role itself, and requires the External ID generated by `de_dbx_s3_read_credential`.

Why one shared role:

- This applies scenario 01's production note on role sprawl: one read role for the `databricks/` prefix instead of one per scenario.
- Unity Catalog external locations, created per scenario, provide the per-scenario isolation. IAM no longer needs to.
- The role stays read-only. Auto Loader's checkpoint, its schema location, and the bronze table all live in Unity Catalog managed storage, so this role never writes to S3. Step 6 will add the permissions file events need.

Scenario 01's role, policy, and credential are unchanged.

### 3. Create the external location, schema, and volumes

The owner confirmed on December 13, 2026 that each of the following was created and worked.

| Object | Name | Details |
| --- | --- | --- |
| External location | `de_dbx_02_landing_location` | URL `s3://de-use-cases/databricks/02-autoloader-bronze/landing/`; credential `de_dbx_s3_read_credential` (read-only); file events disabled until step 6; **Test connection** passed |
| Schema | `de_use_cases.dbx_02_autoloader_bronze` | Holds this scenario's volumes and table |
| External volume | `de_use_cases.dbx_02_autoloader_bronze.landing` | Path `s3://de-use-cases/databricks/02-autoloader-bronze/landing/`; shows `orders/orders_batch_001.json` |
| Managed volume | `de_use_cases.dbx_02_autoloader_bronze.pipeline_state` | Auto Loader checkpoint and schema location |

The two volume types differ in who owns the storage:

- An **external** volume points at a storage path we own, here the S3 landing prefix. Access goes through the external location and its credential, which is read-only. Dropping the volume does not delete the S3 files.
- A **managed** volume uses storage that Unity Catalog owns and controls. Databricks can write to it without any IAM permission on our bucket. Dropping the volume deletes its files.

Why the checkpoint and schema location go in a managed volume:

- Auto Loader must write its checkpoint and schema history. A managed volume allows that while the S3 role stays read-only, so the pipeline cannot change or delete source files.
- Unity Catalog governs the state like any other object, through grants such as `READ VOLUME` and `WRITE VOLUME`.
- The state lives outside the landing prefix, so Auto Loader never lists its own files as input.

Placing the checkpoint in a Unity Catalog volume, managed or external, is the documented pattern for Unity Catalog workspaces. Managed is the simpler choice when the source bucket should stay read-only. An external volume on a separate writable prefix also works, but needs write permission in IAM.

### 4. Load batch 1 into the bronze table with Auto Loader

The owner confirmed on December 13, 2026 that the Auto Loader notebook ran and loaded batch 1 into `de_use_cases.dbx_02_autoloader_bronze.bronze_orders`.

| Item | Value |
| --- | --- |
| Notebook | `/Workspace/Shared/de-use-cases/databricks/02-autoloader-bronze/02_autoloader_bronze` |
| Compute | Serverless |
| Mode | Directory listing |

```python
from pyspark.sql import functions as F

source_path = "/Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders/"
state_path = "/Volumes/de_use_cases/dbx_02_autoloader_bronze/pipeline_state/orders"
target_table = "de_use_cases.dbx_02_autoloader_bronze.bronze_orders"

df = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", f"{state_path}/_schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load(source_path)
    .withColumn("_source_file", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

query = (
    df.writeStream
    .option("checkpointLocation", f"{state_path}/_checkpoint")
    .trigger(availableNow=True)
    .toTable(target_table)
)
query.awaitTermination()
```

- `format("cloudFiles")` selects Auto Loader; `cloudFiles.format` names the file format.
- `cloudFiles.schemaLocation` stores the inferred schema and its later versions.
- `cloudFiles.inferColumnTypes` infers real types. Without it, Auto Loader reads every JSON column as `STRING`.
- `_source_file` (from the hidden `_metadata` column) and `_ingested_at` are bronze audit columns: which file each row came from, and when it was loaded.
- `checkpointLocation` records which files are done.
- `trigger(availableNow=True)` processes everything new, then stops, like a batch job. `awaitTermination()` keeps the cell running until it finishes.

| Check | Result |
| --- | --- |
| Row count | 3 |
| `order_id` type | `BIGINT` |
| `amount` type | `DOUBLE` |
| Row count after rerunning with no new files | Still 3 |

A JSON whole number such as `1` infers as `BIGINT` (64-bit integer); a number with a decimal point such as `120.5` infers as `DOUBLE`. The unchanged count after the rerun shows the checkpoint prevented reprocessing.

The schema location and checkpoint belong to this one stream: `landing/orders/` into `bronze_orders`. Each stream needs its own. Two streams must never share a checkpoint, because each would overwrite the other's progress. A new source, such as `landing/customers/`, gets its own `pipeline_state/customers/_schema` and `_checkpoint`. Deleting a checkpoint makes Auto Loader reprocess every file.

### 5. Load batch 2 and batch 3 (incremental load and schema evolution)

The owner confirmed on December 13, 2026 that each part of this step succeeded.

#### 5a. Batch 2: only new files load

Uploaded `orders_batch_002.json` with 2 rows: order 4 (`dave`, 99.90) and order 5 (`erin`, 15.75). After the rerun, `bronze_orders` had 5 rows. The checkpoint already listed batch 1, so only the new file was read. The 3 earlier rows kept their original `_ingested_at`.

#### 5b. Let the Delta table accept new columns

Added one option to the write:

```python
query = (
    df.writeStream
    .option("checkpointLocation", f"{state_path}/_checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target_table)
)
```

Schema evolution takes two parts. Auto Loader detects a new column in the files. Delta must accept it on write. Without `mergeSchema`, Delta rejects a write that has columns the table does not.

#### 5c. Batch 3: a new column and a bad value

Uploaded `orders_batch_003.json`, which adds a `channel` column:

| `order_id` | `customer` | `amount` | `channel` |
| --- | --- | --- | --- |
| 6 | `frank` | 42.00 | `web` |
| 7 | `grace` | `"N/A"` | `mobile` |

| Run | Result |
| --- | --- |
| First run | Failed with `UnknownFieldException`, by design |
| Rerun of cells 2 to 4 | 7 rows. `channel` is filled for orders 6 and 7 and `NULL` for orders 1 to 5. Order 7 has `amount` `NULL`, with `"N/A"` kept in `_rescued_data`. |

- **Why the first run failed:** the default `cloudFiles.schemaEvolutionMode` is `addNewColumns`. When Auto Loader meets an unknown column, it records it in the schema location, then stops the stream on purpose. The next run starts with the updated schema.
- **Older rows:** rows loaded before `channel` existed get `NULL` for it. Delta does not rewrite old data.
- **The bad value:** the schema saved in the schema location already fixes `amount` as `DOUBLE`. `"N/A"` does not fit, so Auto Loader writes `NULL` and keeps the original in `_rescued_data`. Nothing is lost, and the row still loads.
- **Contrast with scenario 01:** there, inference ran fresh over all files, so one bad value widened `amount` to `STRING`. Here the saved schema keeps the type stable, and bad values are rescued instead.

In production, a scheduled job with retries rides through the planned stop: the retry picks up the new schema. A data quality check on `_rescued_data IS NOT NULL` flags rows that need attention.

#### Why rerun cell 2 (lazy evaluation)

- Cell 2 (`spark.readStream ... load`) only builds a plan, including the schema read from the schema location. It reads no data.
- Cell 3 (`writeStream ... toTable`) starts the stream and does the work. Cell 4 checks the result.
- When nothing changes, rerunning cells 3 and 4 is enough: the existing plan picks up new files.
- After schema evolution, cell 2 must run again. The old plan still holds the old schema.
- **Run all** is always safe: the checkpoint makes sure no file loads twice.

### 6a. Switch Auto Loader to managed file events

The owner confirmed on December 13, 2026 that Auto Loader runs with managed file events.

| Change | Where |
| --- | --- |
| Attached IAM policy `de-dbx-s3-file-events-policy` to `de-dbx-s3-read-role` | AWS IAM |
| Set **File events** to **Automatic** on `de_dbx_02_landing_location` | Databricks external location |
| Added `.option("cloudFiles.useManagedFileEvents", "true")` to the read in cell 2 | Notebook |
| Uploaded `orders_batch_004.json` with order 8 (`heidi`, 63.40, `web`) | S3 landing prefix |

`de-dbx-s3-file-events-policy` is Databricks' published policy for file events. It allows Databricks to set up, list, and tear down the S3 bucket notification and the `csms-*` SNS topic and SQS queue that carry events. It grants no access to file contents, so the role still cannot read beyond its read policy or write any object.

With **Automatic** file events, Databricks creates the notification, topic, and queue itself, and keeps a cache of file events for the external location. Auto Loader then asks that cache which files arrived, instead of listing the landing directory.

**Issue hit:** the first run failed:

```text
CF_MANAGED_FILE_EVENTS_ENDPOINT_NOT_FOUND ... the external location for your input path
'/Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders' does not have file events enabled
Caused by: No location found for uri /Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders
```

File events had just been enabled and were still being set up. After waiting a few minutes, the rerun succeeded.

How it behaves from now on:

- The first run after switching does one full directory listing. Later runs read only the event cache.
- The stream must run at least once every 7 days. Otherwise it falls back to a full listing to catch up.
- Directory listing cost grows with the number of files in the folder. With file events, cost tracks new files only.

**Result:** after `orders_batch_004.json`, `bronze_orders` had 8 rows.

**Architect note:** file events add an S3 bucket notification to the shared `de-use-cases` bucket. Other platforms may later add their own, such as Snowflake Snowpipe. Keep each platform on its own non-overlapping prefix, so their notifications never compete for the same objects.

### 6b. Run as a job under a service principal with a file arrival trigger

The owner confirmed on December 14, 2026 that the job ran automatically under the service principal.

**Service principal**

- `de-dbx-02-autoloader-sp`, assigned to `dbx-workspace` as **User**. The owner was granted **Use** (Service Principal User) on it, which allows setting it as **Run as**.
- It is separate from scenario 01's `de-dbx-01-s3-reader-sp`: this pipeline writes, and that one only reads. Use one identity per pipeline, so each gets exactly the rights it needs.

**Grants**, with `<sp-application-id>` standing for the service principal's Application ID:

```sql
GRANT USE CATALOG ON CATALOG de_use_cases TO `<sp-application-id>`;
GRANT USE SCHEMA ON SCHEMA de_use_cases.dbx_02_autoloader_bronze TO `<sp-application-id>`;
GRANT READ VOLUME ON VOLUME de_use_cases.dbx_02_autoloader_bronze.landing TO `<sp-application-id>`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME de_use_cases.dbx_02_autoloader_bronze.pipeline_state TO `<sp-application-id>`;
GRANT SELECT, MODIFY ON TABLE de_use_cases.dbx_02_autoloader_bronze.bronze_orders TO `<sp-application-id>`;
```

| Grant | Why |
| --- | --- |
| `READ VOLUME` on `landing` | Read source files only |
| `READ VOLUME`, `WRITE VOLUME` on `pipeline_state` | Read and update the checkpoint and schema location |
| `SELECT`, `MODIFY` on `bronze_orders` | Append rows |

The notebook is shared with the service principal as **Can View**.

**Job**

| Setting | Value |
| --- | --- |
| Job | `de-dbx-02-autoloader-bronze-job` |
| Task | `ingest_orders` (Notebook, Serverless) |
| Run as | `de-dbx-02-autoloader-sp` |
| Trigger | File arrival on `/Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders/` |

A file arrival trigger starts the job when new files land in the path, using the location's file events. A schedule would instead run at fixed times, whether or not files arrived.

**Test:** the owner uploaded `orders_batch_005.json` (order 9, `ivan`, 88.00, `mobile`) without running anything manually. The job started on its own, succeeded as `de-dbx-02-autoloader-sp`, and `bronze_orders` had 9 rows.

**Open caveat:** with `mergeSchema`, a new column changes the table's schema. If that ever needs privileges beyond `MODIFY`, such as an `ALTER`, the pipeline service principal should own `bronze_orders`.

## Documentation approach

Add setup steps to the completed log only after the owner executes them successfully and confirms the result. Explain new commands, options, arguments, and settings before execution. Proceed one step at a time.

## Production notes

- **Directory listing vs file events:** listing gets slower as the folder grows; file events only touch new files. A stream on file events must run at least every 7 days, or it falls back to a full listing.
- **Provisioning delay:** right after enabling file events, the first run can fail with `CF_MANAGED_FILE_EVENTS_ENDPOINT_NOT_FOUND`. Wait a few minutes and retry.
- **One checkpoint per stream:** never share one; deleting one reprocesses every file.
- **Schema evolution:** Auto Loader's `addNewColumns` mode stops the stream on purpose when a new column appears, and `mergeSchema` lets Delta accept it. Configure job retries so the restart picks up the new schema without anyone stepping in.
- **Rescued data:** alert when `_rescued_data IS NOT NULL`. It flags values that did not fit their type.
- **One service principal per pipeline,** with only the grants that pipeline needs. Separate reader and writer identities.
- **File arrival trigger vs schedule:** a file arrival trigger runs only when data lands; a schedule suits fixed delivery times or batching many small files.
- **State in a managed volume:** keeping the checkpoint and schema location in Unity Catalog managed storage lets the S3 role stay read-only on source data.
