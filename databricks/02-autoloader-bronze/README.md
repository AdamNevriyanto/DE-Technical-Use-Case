# Scenario 02: Ingest order files into a bronze table with Auto Loader

**Status:** Completed on December 14, 2026. All six planned steps are complete; steps 1 to 6a were confirmed on December 13, 2026 and step 6b on December 14, 2026.

## TL;DR

- **What you build:** an incremental pipeline that ingests JSON Lines order files from S3 into a bronze Delta table with Auto Loader, loading only new files each run. It ends as a job that a file arrival trigger starts, running as a service principal.
- **What you learn:** Auto Loader (`cloudFiles`), checkpoints and schema locations, schema evolution with `mergeSchema` and `_rescued_data`, managed vs external volumes, directory listing vs managed file events, file arrival triggers, and least-privilege grants for a pipeline that writes.
- **Cost and time:** a few hours, done over two days. The cost is close to zero: five small files in S3, short Serverless runs, and a few S3 notification, SNS, and SQS requests.

This scenario reuses the workspace, metastore, bucket, and catalog from [scenario 01](../01-read-from-s3/README.md).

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

## Prerequisites

This scenario builds on [scenario 01](../01-read-from-s3/README.md). You need:

- The Databricks workspace `dbx-workspace` in `us-east-1`, assigned to the Unity Catalog metastore `metastore_aws_us_east_1` ([scenario 01, step 1](../01-read-from-s3/README.md#step-1-confirm-the-workspace-region-and-unity-catalog-assignment)).
- The shared S3 bucket `de-use-cases` ([scenario 01, step 2](../01-read-from-s3/README.md#step-2-create-the-shared-s3-bucket)).
- The catalog `de_use_cases` ([scenario 01, step 10](../01-read-from-s3/README.md#step-10-create-the-catalog-and-schema)).
- Familiarity with the IAM role, trust policy, and storage credential pattern from [scenario 01, steps 4 to 8](../01-read-from-s3/README.md#step-4-create-the-s3-read-permission-policy). Step 2 repeats it for the whole `databricks/` prefix.
- Account admin access in Databricks, to create a service principal (step 6b).
- Rights in AWS IAM to attach a policy to a role (step 6a).

## Key concepts

| Concept | Simple explanation | Analogy | Snowflake equivalent |
| --- | --- | --- | --- |
| Auto Loader | The `cloudFiles` source for Spark Structured Streaming. It detects new files in cloud storage and loads each one once. | A mailroom clerk who only opens new envelopes | Snowpipe, or `COPY INTO` with its load history |
| Structured Streaming | Spark's engine for processing data that keeps arriving, in small increments | A conveyor belt instead of a delivery truck | Streams and tasks, or Snowpipe |
| JSON Lines | A file format with one complete JSON object per line, no surrounding `[ ]` array, and no commas between lines | A stack of index cards, one record per card | JSON file format with `STRIP_OUTER_ARRAY = FALSE` |
| Checkpoint | A folder where the stream records its progress, including which files are done. A rerun reads it and skips them. | A bookmark in a book | Load metadata kept for a pipe or table |
| Schema location | A folder where Auto Loader stores the schema it inferred and every later change to it, so runs stay consistent | A recipe card that gets revised, with every revision kept | No direct equivalent; `INFER_SCHEMA` plus table schema evolution |
| Bronze | The raw layer of the medallion architecture: data as it arrived, with minimal changes, plus load metadata | The receiving dock, before goods are sorted | Raw landing table |
| Medallion architecture | A layered design: bronze (raw), silver (cleaned), gold (business-ready) | Ore, refined metal, finished jewelry | Same pattern, often raw, staging, and mart schemas |
| Audit columns | Columns the pipeline adds to record where and when each row was loaded, here `_source_file` and `_ingested_at` | A delivery stamp on each parcel | `METADATA$FILENAME` and a load timestamp |
| `_metadata` column | A hidden column that exposes file details, such as `file_path`, for each row read from a file | The return address on an envelope | `METADATA$FILENAME` |
| `inferColumnTypes` | An Auto Loader option that infers real types. Without it, every JSON column is read as `STRING`. | Reading the labels instead of treating everything as text | `INFER_SCHEMA` |
| Schema evolution | How Auto Loader reacts when a file brings a new column: by default the stream stops, records the new column, and picks it up on the next run. Values that do not fit go to `_rescued_data`. | A form that gets a new field after someone writes in the margin | `ENABLE_SCHEMA_EVOLUTION` on the table |
| `addNewColumns` | The default `cloudFiles.schemaEvolutionMode`. It records a new column in the schema location, then stops the stream on purpose. | Stopping the line to add a new bin, then restarting | No direct equivalent |
| `mergeSchema` | A Delta write option that lets the table accept columns it does not have yet | Adding a column to a spreadsheet when new data needs it | `ENABLE_SCHEMA_EVOLUTION = TRUE` |
| `_rescued_data` | A column where values that do not fit the schema are kept, instead of being lost | A lost-and-found box | No direct equivalent; `ON_ERROR` options |
| `availableNow` | A trigger that processes everything new, then stops, like a batch job | Emptying the mailbox once, then leaving | Running `COPY INTO` once |
| Lazy evaluation | Spark only builds a plan when you define a read; work happens when a write or action starts | Writing a shopping list before going to the store | No direct equivalent |
| Managed vs external volume | An external volume points at a storage path you own; dropping it keeps the files. A managed volume uses storage Unity Catalog owns; dropping it deletes the files. | Renting a shelf in your own warehouse vs a locker the landlord manages | External stage vs internal stage |
| Directory listing | Auto Loader lists the whole source folder on each run to find new files | Checking every envelope in the pile each morning | Snowpipe `REFRESH`, or `COPY INTO` scanning a stage |
| File events | A mode where storage notifications tell Databricks which files arrived, instead of Auto Loader listing the whole directory on each run | A doorbell instead of checking the porch every hour | Snowpipe auto-ingest with S3 event notifications |
| S3 event notification, SNS, SQS | S3 sends an event when an object is created. SNS (Simple Notification Service) is a topic that broadcasts it. SQS (Simple Queue Service) is a queue that holds it until read. | A doorbell, a loudspeaker, and a message tray | Same AWS services; Snowpipe uses an SQS queue |
| File arrival trigger | A job trigger that starts the job when new files land in a path, using the location's file events | A motion-sensor light | Snowpipe `AUTO_INGEST = TRUE`, or a task on a stream |
| Service principal | A non-human identity for jobs and automation | A robot employee with its own badge | Service user |

## Objects created

| Name | Platform | Type | Purpose | Read/write |
| --- | --- | --- | --- | --- |
| `s3://de-use-cases/databricks/02-autoloader-bronze/landing/orders/` | AWS | S3 prefix | Landing folder for order files | Not applicable |
| `orders_batch_001.json` to `orders_batch_005.json` | AWS | S3 objects | Sample JSON Lines order files, uploaded in steps 1, 5a, 5c, 6a, and 6b | Not applicable |
| `de-dbx-s3-read-policy` | AWS | IAM policy | Read and list the whole `databricks/` prefix | Read |
| `de-dbx-s3-read-role` | AWS | IAM role | Shared read role that Unity Catalog assumes for `databricks/` scenarios | Read |
| `de-dbx-allow-self-assume` | AWS | Inline IAM policy | Lets the role assume itself (`sts:AssumeRole` on its own ARN only) | Not applicable |
| `de-dbx-s3-file-events-policy` | AWS | IAM policy | Databricks' published policy that lets it manage the bucket notification, SNS topic, and SQS queue for file events | No access to file contents |
| S3 bucket notification on `de-use-cases` | AWS | S3 event notification | Sends object-created events; created automatically by file events | Not applicable |
| `csms-*` | AWS | SNS topic | Carries file events; created automatically by file events | Not applicable |
| `csms-*` | AWS | SQS queue | Holds file events for Databricks; created automatically by file events | Not applicable |
| `de_dbx_s3_read_credential` | Databricks | Storage credential | Registers `de-dbx-s3-read-role` in Unity Catalog | Read-only |
| `de_dbx_02_landing_location` | Databricks | External location | Governs `s3://de-use-cases/databricks/02-autoloader-bronze/landing/`; file events set to **Automatic** in step 6a | Read-only |
| `de_use_cases.dbx_02_autoloader_bronze` | Databricks | Schema | Holds this scenario's volumes and table | Not applicable |
| `de_use_cases.dbx_02_autoloader_bronze.landing` | Databricks | External volume | Exposes the landing prefix as `/Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders/` | Read |
| `de_use_cases.dbx_02_autoloader_bronze.pipeline_state` | Databricks | Managed volume | Holds the Auto Loader checkpoint and schema location, under `pipeline_state/orders/_checkpoint` and `pipeline_state/orders/_schema` | Read and write |
| `de_use_cases.dbx_02_autoloader_bronze.bronze_orders` | Databricks | Managed Delta table | Bronze target table | Write (append) |
| `/Workspace/Shared/de-use-cases/databricks/02-autoloader-bronze/02_autoloader_bronze` | Databricks | Notebook | Auto Loader code | Read and write |
| `de-dbx-02-autoloader-sp` | Databricks | Service principal | Runs the job | Read and write |
| `de-dbx-02-autoloader-bronze-job` | Databricks | Job | Runs task `ingest_orders` on file arrival, as the service principal | Read and write |

Scenario 01's role, policy, and credential are unchanged.

## Step-by-step guide

### Step 1. Create the landing prefix and upload batch 1

**Goal.** A landing folder for order files, with the first batch in it.

**Why.** Auto Loader reads one folder per stream. Each entity gets its own landing folder, here `orders/`. One Auto Loader stream reads one folder into one table with one schema. Mixing entities in a folder would merge unrelated columns into one inferred schema.

**Do it.** In the S3 console, create the prefix and upload the first file:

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

**What each option means.**

- Each line is a complete record, so Spark can read files line by line and split them across workers.
- Auto Loader reads JSON Lines by default.
- `orders/` is the entity folder. Other entities would get their own folders, such as `landing/customers/`.

**Verify.** The owner confirmed on December 13, 2026 that the landing prefix exists and batch 1 is uploaded. The file contents were confirmed by the owner, not independently inspected.

**If it fails.** No errors were hit.

### Step 2. Create a shared IAM role and storage credential for the `databricks/` prefix

**Goal.** One read role and one storage credential for every Databricks scenario in the bucket.

**Why.** This applies scenario 01's production note on role sprawl: one read role for the `databricks/` prefix instead of one per scenario. Unity Catalog external locations, created per scenario, provide the per-scenario isolation. IAM no longer needs to.

**Do it.** Follow the same pattern as [scenario 01, steps 4 to 8](../01-read-from-s3/README.md#step-4-create-the-s3-read-permission-policy), but cover the whole `databricks/` prefix:

| Item | Value |
| --- | --- |
| IAM policy | `de-dbx-s3-read-policy` |
| IAM role | `de-dbx-s3-read-role` |
| Inline policy on the role | `de-dbx-allow-self-assume` (`sts:AssumeRole` on the role's own ARN only) |
| Storage credential | `de_dbx_s3_read_credential` (read-only) |

**What each option means.**

- The permission policy grants `s3:GetBucketLocation` on `arn:aws:s3:::de-use-cases`.
- It grants `s3:ListBucket` on `arn:aws:s3:::de-use-cases`, limited by `s3:prefix` to `databricks` and `databricks/*`.
- It grants `s3:GetObject` on `arn:aws:s3:::de-use-cases/databricks/*`.
- The trust policy trusts the Databricks Unity Catalog master role and the role itself, and requires the External ID generated by `de_dbx_s3_read_credential`.
- The role stays read-only. Auto Loader's checkpoint, its schema location, and the bronze table all live in Unity Catalog managed storage, so this role never writes to S3. Step 6a adds the permissions file events need.

**Verify.** The owner confirmed on December 13, 2026 that **Validate Configuration** passed for the new storage credential. Scenario 01's role, policy, and credential are unchanged.

**If it fails.** No errors were hit.

### Step 3. Create the external location, schema, and volumes

**Goal.** Govern the landing path in Unity Catalog, and create a place for the table and the stream's state.

**Why.** The external location limits this scenario to its own landing path. The external volume exposes the source files. The managed volume gives Auto Loader somewhere to write its checkpoint and schema history while the S3 role stays read-only.

**Do it.** In Catalog Explorer, create:

| Object | Name | Details |
| --- | --- | --- |
| External location | `de_dbx_02_landing_location` | URL `s3://de-use-cases/databricks/02-autoloader-bronze/landing/`; credential `de_dbx_s3_read_credential` (read-only); file events disabled until step 6; **Test connection** passed |
| Schema | `de_use_cases.dbx_02_autoloader_bronze` | Holds this scenario's volumes and table |
| External volume | `de_use_cases.dbx_02_autoloader_bronze.landing` | Path `s3://de-use-cases/databricks/02-autoloader-bronze/landing/`; shows `orders/orders_batch_001.json` |
| Managed volume | `de_use_cases.dbx_02_autoloader_bronze.pipeline_state` | Auto Loader checkpoint and schema location |

**What each option means.** The two volume types differ in who owns the storage:

- An **external** volume points at a storage path we own, here the S3 landing prefix. Access goes through the external location and its credential, which is read-only. Dropping the volume does not delete the S3 files.
- A **managed** volume uses storage that Unity Catalog owns and controls. Databricks can write to it without any IAM permission on our bucket. Dropping the volume deletes its files.

Why the checkpoint and schema location go in a managed volume:

- Auto Loader must write its checkpoint and schema history. A managed volume allows that while the S3 role stays read-only, so the pipeline cannot change or delete source files.
- Unity Catalog governs the state like any other object, through grants such as `READ VOLUME` and `WRITE VOLUME`.
- The state lives outside the landing prefix, so Auto Loader never lists its own files as input.

Placing the checkpoint in a Unity Catalog volume, managed or external, is the documented pattern for Unity Catalog workspaces. Managed is the simpler choice when the source bucket should stay read-only. An external volume on a separate writable prefix also works, but needs write permission in IAM.

**Verify.** The owner confirmed on December 13, 2026 that each object was created and worked. **Test connection** passed on the external location, and the external volume shows `orders/orders_batch_001.json`.

**If it fails.** No errors were hit.

### Step 4. Load batch 1 into the bronze table with Auto Loader

**Goal.** Load batch 1 into `de_use_cases.dbx_02_autoloader_bronze.bronze_orders`, and show that a rerun loads nothing twice.

**Why.** This is the first Auto Loader run. It creates the schema location, the checkpoint, and the table.

**Do it.** Create and run the notebook:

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

**What each option means.**

- `format("cloudFiles")` selects Auto Loader; `cloudFiles.format` names the file format.
- `cloudFiles.schemaLocation` stores the inferred schema and its later versions.
- `cloudFiles.inferColumnTypes` infers real types. Without it, Auto Loader reads every JSON column as `STRING`.
- `_source_file` (from the hidden `_metadata` column) and `_ingested_at` are bronze audit columns: which file each row came from, and when it was loaded.
- `checkpointLocation` records which files are done.
- `trigger(availableNow=True)` processes everything new, then stops, like a batch job. `awaitTermination()` keeps the cell running until it finishes.

The schema location and checkpoint belong to this one stream: `landing/orders/` into `bronze_orders`. Each stream needs its own. Two streams must never share a checkpoint, because each would overwrite the other's progress. A new source, such as `landing/customers/`, gets its own `pipeline_state/customers/_schema` and `_checkpoint`. Deleting a checkpoint makes Auto Loader reprocess every file.

**Verify.** The owner confirmed on December 13, 2026 that the Auto Loader notebook ran and loaded batch 1 into `de_use_cases.dbx_02_autoloader_bronze.bronze_orders`:

| Check | Result |
| --- | --- |
| Row count | 3 |
| `order_id` type | `BIGINT` |
| `amount` type | `DOUBLE` |
| Row count after rerunning with no new files | Still 3 |

A JSON whole number such as `1` infers as `BIGINT` (64-bit integer); a number with a decimal point such as `120.5` infers as `DOUBLE`. The unchanged count after the rerun shows the checkpoint prevented reprocessing.

**If it fails.** No errors were hit.

### Step 5a. Load batch 2: only new files load

**Goal.** Show that Auto Loader loads only files it has not seen.

**Why.** Incremental loading is the main reason to use Auto Loader. The checkpoint is what makes it work.

**Do it.** Upload `orders_batch_002.json` with 2 rows: order 4 (`dave`, 99.90) and order 5 (`erin`, 15.75). Rerun the notebook.

**Verify.** The owner confirmed on December 13, 2026 that this part succeeded. After the rerun, `bronze_orders` had 5 rows. The checkpoint already listed batch 1, so only the new file was read. The 3 earlier rows kept their original `_ingested_at`.

**If it fails.** No errors were hit.

### Step 5b. Let the Delta table accept new columns

**Goal.** Prepare the write so the table can take a new column.

**Why.** Schema evolution takes two parts. Auto Loader detects a new column in the files. Delta must accept it on write. Without `mergeSchema`, Delta rejects a write that has columns the table does not.

**Do it.** Add one option to the write:

```python
query = (
    df.writeStream
    .option("checkpointLocation", f"{state_path}/_checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(target_table)
)
```

**What each option means.**

- `mergeSchema` set to `"true"` lets Delta add columns that appear in the incoming data but not in the table.

**Verify.** The owner confirmed on December 13, 2026 that this part succeeded. Step 5c tests it.

**If it fails.** No errors were hit.

### Step 5c. Load batch 3: a new column and a bad value

**Goal.** Show schema evolution and `_rescued_data` in action.

**Why.** Real sources add columns and send bad values. The pipeline should adapt to the first and keep the second without losing the row.

**Do it.** Upload `orders_batch_003.json`, which adds a `channel` column:

| `order_id` | `customer` | `amount` | `channel` |
| --- | --- | --- | --- |
| 6 | `frank` | 42.00 | `web` |
| 7 | `grace` | `"N/A"` | `mobile` |

Run the notebook, then rerun cells 2 to 4.

**What each option means.**

- **Why the first run failed:** the default `cloudFiles.schemaEvolutionMode` is `addNewColumns`. When Auto Loader meets an unknown column, it records it in the schema location, then stops the stream on purpose. The next run starts with the updated schema.
- **Older rows:** rows loaded before `channel` existed get `NULL` for it. Delta does not rewrite old data.
- **The bad value:** the schema saved in the schema location already fixes `amount` as `DOUBLE`. `"N/A"` does not fit, so Auto Loader writes `NULL` and keeps the original in `_rescued_data`. Nothing is lost, and the row still loads.
- **Contrast with scenario 01:** there, inference ran fresh over all files, so one bad value widened `amount` to `STRING`. Here the saved schema keeps the type stable, and bad values are rescued instead.

Why rerun cell 2 (lazy evaluation):

- Cell 2 (`spark.readStream ... load`) only builds a plan, including the schema read from the schema location. It reads no data.
- Cell 3 (`writeStream ... toTable`) starts the stream and does the work. Cell 4 checks the result.
- When nothing changes, rerunning cells 3 and 4 is enough: the existing plan picks up new files.
- After schema evolution, cell 2 must run again. The old plan still holds the old schema.
- **Run all** is always safe: the checkpoint makes sure no file loads twice.

**Verify.** The owner confirmed on December 13, 2026 that this part succeeded:

| Run | Result |
| --- | --- |
| First run | Failed with `UnknownFieldException`, by design |
| Rerun of cells 2 to 4 | 7 rows. `channel` is filled for orders 6 and 7 and `NULL` for orders 1 to 5. Order 7 has `amount` `NULL`, with `"N/A"` kept in `_rescued_data`. |

**If it fails.** The first run failed with `UnknownFieldException`. This is by design: Auto Loader recorded the new `channel` column and stopped. Rerunning cells 2 to 4 loaded the batch with the updated schema. In production, a scheduled job with retries rides through the planned stop: the retry picks up the new schema. A data quality check on `_rescued_data IS NOT NULL` flags rows that need attention.

### Step 6a. Switch Auto Loader to managed file events

**Goal.** Let Auto Loader learn about new files from storage events instead of listing the folder.

**Why.** Directory listing cost grows with the number of files in the folder. With file events, cost tracks new files only. File events are also what a file arrival trigger needs in step 6b.

**Do it.** Make these changes:

| Change | Where |
| --- | --- |
| Attached IAM policy `de-dbx-s3-file-events-policy` to `de-dbx-s3-read-role` | AWS IAM |
| Set **File events** to **Automatic** on `de_dbx_02_landing_location` | Databricks external location |
| Added `.option("cloudFiles.useManagedFileEvents", "true")` to the read in cell 2 | Notebook |
| Uploaded `orders_batch_004.json` with order 8 (`heidi`, 63.40, `web`) | S3 landing prefix |

**What each option means.**

- `de-dbx-s3-file-events-policy` is Databricks' published policy for file events. It allows Databricks to set up, list, and tear down the S3 bucket notification and the `csms-*` SNS topic and SQS queue that carry events. It grants no access to file contents, so the role still cannot read beyond its read policy or write any object.
- With **Automatic** file events, Databricks creates the notification, topic, and queue itself, and keeps a cache of file events for the external location. Auto Loader then asks that cache which files arrived, instead of listing the landing directory.
- `cloudFiles.useManagedFileEvents` set to `"true"` tells Auto Loader to use that cache.

How it behaves from now on:

- The first run after switching does one full directory listing. Later runs read only the event cache.
- The stream must run at least once every 7 days. Otherwise it falls back to a full listing to catch up.
- Directory listing cost grows with the number of files in the folder. With file events, cost tracks new files only.

**Verify.** The owner confirmed on December 13, 2026 that Auto Loader runs with managed file events. After `orders_batch_004.json`, `bronze_orders` had 8 rows.

**If it fails.** The first run failed:

```text
CF_MANAGED_FILE_EVENTS_ENDPOINT_NOT_FOUND ... the external location for your input path
'/Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders' does not have file events enabled
Caused by: No location found for uri /Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders
```

File events had just been enabled and were still being set up. After waiting a few minutes, the rerun succeeded.

**Architect note:** file events add an S3 bucket notification to the shared `de-use-cases` bucket. Other platforms may later add their own, such as Snowflake Snowpipe. Keep each platform on its own non-overlapping prefix, so their notifications never compete for the same objects.

### Step 6b. Run as a job under a service principal with a file arrival trigger

**Goal.** Run the pipeline automatically when files land, as a dedicated non-human identity.

**Why.** Jobs should not run as a person. A file arrival trigger runs only when data lands, so nobody has to start the notebook by hand.

**Do it.** First create the service principal:

- `de-dbx-02-autoloader-sp`, assigned to `dbx-workspace` as **User**. The owner was granted **Use** (Service Principal User) on it, which allows setting it as **Run as**.
- It is separate from scenario 01's `de-dbx-01-s3-reader-sp`: this pipeline writes, and that one only reads. Use one identity per pipeline, so each gets exactly the rights it needs.

Then run these grants, with `<sp-application-id>` standing for the service principal's Application ID:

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

Share the notebook with the service principal as **Can View**.

Finally, create the job:

| Setting | Value |
| --- | --- |
| Job | `de-dbx-02-autoloader-bronze-job` |
| Task | `ingest_orders` (Notebook, Serverless) |
| Run as | `de-dbx-02-autoloader-sp` |
| Trigger | File arrival on `/Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders/` |

**What each option means.**

- `USE CATALOG` and `USE SCHEMA` let the service principal see inside the catalog and schema. They grant no data access on their own.
- **Run as** is the identity the job's code runs under. Setting it to a service principal requires **Use** on that service principal.
- A file arrival trigger starts the job when new files land in the path, using the location's file events. A schedule would instead run at fixed times, whether or not files arrived.

**Verify.** The owner confirmed on December 14, 2026 that the job ran automatically under the service principal. The owner uploaded `orders_batch_005.json` (order 9, `ivan`, 88.00, `mobile`) without running anything manually. The job started on its own, succeeded as `de-dbx-02-autoloader-sp`, and `bronze_orders` had 9 rows.

**If it fails.** No errors were hit.

**Open caveat:** with `mergeSchema`, a new column changes the table's schema. If that ever needs privileges beyond `MODIFY`, such as an `ALTER`, the pipeline service principal should own `bronze_orders`.

## Troubleshooting summary

| Error or symptom | Cause | Fix |
| --- | --- | --- |
| `UnknownFieldException` on the first run after batch 3 | By design: the default `cloudFiles.schemaEvolutionMode` `addNewColumns` records the new `channel` column in the schema location, then stops the stream | Rerun cells 2 to 4, so the read plan picks up the updated schema. In production, configure job retries. |
| `amount` is `NULL` for order 7 | `"N/A"` does not fit the saved `DOUBLE` type | Nothing to fix; the original value is kept in `_rescued_data`. Alert on `_rescued_data IS NOT NULL`. |
| `CF_MANAGED_FILE_EVENTS_ENDPOINT_NOT_FOUND ... does not have file events enabled` and `No location found for uri /Volumes/de_use_cases/dbx_02_autoloader_bronze/landing/orders` | File events had just been enabled on `de_dbx_02_landing_location` and were still being set up | Wait a few minutes and rerun |

## Production notes

- **Directory listing vs file events:** listing gets slower as the folder grows; file events only touch new files. A stream on file events must run at least every 7 days, or it falls back to a full listing.
- **Provisioning delay:** right after enabling file events, the first run can fail with `CF_MANAGED_FILE_EVENTS_ENDPOINT_NOT_FOUND`. Wait a few minutes and retry.
- **One checkpoint per stream:** never share one; deleting one reprocesses every file.
- **Schema evolution:** Auto Loader's `addNewColumns` mode stops the stream on purpose when a new column appears, and `mergeSchema` lets Delta accept it. Configure job retries so the restart picks up the new schema without anyone stepping in.
- **Rescued data:** alert when `_rescued_data IS NOT NULL`. It flags values that did not fit their type.
- **One service principal per pipeline,** with only the grants that pipeline needs. Separate reader and writer identities.
- **File arrival trigger vs schedule:** a file arrival trigger runs only when data lands; a schedule suits fixed delivery times or batching many small files.
- **State in a managed volume:** keeping the checkpoint and schema location in Unity Catalog managed storage lets the S3 role stay read-only on source data.

## Cleanup and cost

**What keeps costing money:**

- The file arrival trigger on `de-dbx-02-autoloader-bronze-job`. Every file that lands in `landing/orders/` starts a Serverless run, which bills while it runs.
- The S3 bucket notification, the `csms-*` SNS topic, and the `csms-*` SQS queue that file events created. They bill per request, so cost stays tiny while few files arrive.
- S3 storage for five small files, the managed volume `pipeline_state`, and the managed table `bronze_orders`. All are negligible.
- IAM roles, policies, and Unity Catalog objects are free.

**How to pause:** pause the job's file arrival trigger in the job's trigger settings. No runs start while it is paused. The S3 notification, SNS topic, and SQS queue stay in place until file events are turned off on the external location.

**How to remove the objects, if you ever want to.** This is documentation only, not an instruction. Remove them in dependency order, from the consumers down to storage:

1. Job `de-dbx-02-autoloader-bronze-job`, then notebook `02_autoloader_bronze`.
2. Grants on the service principal, then service principal `de-dbx-02-autoloader-sp`.
3. Table `bronze_orders`, volume `pipeline_state` (dropping it deletes the checkpoint and schema location), and volume `landing` (dropping it keeps the S3 files). Then schema `dbx_02_autoloader_bronze`. Keep catalog `de_use_cases`; other scenarios use it.
4. Set **File events** to disabled on `de_dbx_02_landing_location`, so Databricks tears down the bucket notification, SNS topic, and SQS queue it created. Then remove the external location.
5. In AWS, detach `de-dbx-s3-file-events-policy` from `de-dbx-s3-read-role` only if no other external location uses file events.
6. The `databricks/02-autoloader-bronze/` prefix.

Keep these shared objects:

- Bucket `de-use-cases`. Other scenarios and platforms use it.
- Catalog `de_use_cases`. Other scenarios use it.
- Role `de-dbx-s3-read-role`, its policies `de-dbx-s3-read-policy` and `de-dbx-allow-self-assume`, and credential `de_dbx_s3_read_credential`. They were built as the shared read path for the whole `databricks/` prefix, so other Databricks scenarios can reuse them.

## Self-check questions

<details>
<summary>1. Why did rerunning the notebook with no new files leave the row count at 3?</summary>

The checkpoint records which files are done. On the rerun, Auto Loader read the checkpoint, saw that `orders_batch_001.json` was already loaded, and skipped it.
</details>

<details>
<summary>2. Why are the checkpoint and schema location in a managed volume instead of the S3 bucket?</summary>

Auto Loader must write them. A managed volume uses storage Unity Catalog owns, so Databricks can write there without any IAM write permission on the bucket. The S3 role stays read-only, and the state lives outside the landing prefix, so Auto Loader never lists its own files as input.
</details>

<details>
<summary>3. Why did the first run after batch 3 fail, and why did the rerun need cell 2?</summary>

The default `addNewColumns` mode records a new column in the schema location, then stops the stream on purpose with `UnknownFieldException`. Cell 2 builds the read plan, including the schema. After schema evolution, the old plan still holds the old schema, so cell 2 must run again.
</details>

<details>
<summary>4. Order 7 had `amount` `"N/A"`. What happened to it, and how does this differ from scenario 01?</summary>

The saved schema fixes `amount` as `DOUBLE`, so Auto Loader wrote `NULL` and kept `"N/A"` in `_rescued_data`. The row still loaded. In scenario 01, inference ran fresh over all files, so one bad value widened `amount` to `STRING`.
</details>

<details>
<summary>5. What does a file arrival trigger need, and why is it better here than a schedule?</summary>

It needs file events on the external location, which tell Databricks when new files land. It runs the job only when data arrives. A schedule runs at fixed times, whether or not files arrived; it suits fixed delivery times or batching many small files.
</details>

## Next scenario

[Scenario 03: Medallion pipeline on NYC taxi data with Lakeflow Declarative Pipelines](../03-medallion-taxi/README.md)

## Documentation approach

Add setup steps to the completed log only after the owner executes them successfully and confirms the result. Explain new commands, options, arguments, and settings before execution. Proceed one step at a time.
