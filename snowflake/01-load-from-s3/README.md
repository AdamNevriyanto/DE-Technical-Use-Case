# Scenario 01: Load NYC taxi data from Amazon S3 into Snowflake

Objective: load real NYC TLC yellow taxi Parquet data from the shared S3 bucket into Snowflake. Load first in batch with `COPY INTO`, then automatically with Snowpipe auto-ingest, and compare each part with the Databricks approach from the [Databricks scenarios](../../databricks/).

Status: **completed** on December 15, 2026. All six planned steps are in the completed log.

## Flow diagram

```mermaid
flowchart LR
  subgraph AWS
    S3["S3: snowflake/01-load-from-s3/landing/yellow_trips/"]
    EVT["S3 event notification<br/>prefix snowflake/..."]
    SNS["SNS topic de-sf-snowpipe-topic"]
    SQS["Snowflake's Snowpipe SQS queue"]
    ROLE["IAM role de-sf-s3-read-role"]
    DS3["S3: databricks/... prefixes"]
    DEVT["Databricks file events notifications<br/>prefix databricks/..."]
  end
  subgraph SF["Snowflake"]
    INT["Storage integration DE_S3_SF_INT"]
    STG["Stage STG_YELLOW_TRIPS"]
    WH["Warehouse DE_LOAD_WH"]
    COPY["COPY INTO: batch, step 5"]
    PIPE["PIPE_YELLOW_TRIPS: auto-ingest, step 6"]
    RAW["Table RAW_YELLOW_TRIPS"]
  end
  STG -->|"uses"| INT
  INT -->|"assumes"| ROLE
  ROLE -->|"read-only access"| S3
  WH -->|"runs"| COPY
  COPY -->|"reads"| STG
  COPY -->|"loads"| RAW
  S3 -->|"object created"| EVT
  EVT --> SNS
  SNS -->|"fan-out"| SQS
  SQS -->|"notifies"| PIPE
  PIPE -->|"reads"| STG
  PIPE -->|"loads"| RAW
  DS3 -->|"object created"| DEVT
  DEVT -.->|"separate prefix, goes to Databricks only"| DBXFE["Databricks file events"]
```

## Platform

| Item | Value |
| --- | --- |
| Snowflake edition | Enterprise |
| Snowflake cloud and region | AWS `ap-southeast-1` |
| S3 bucket | `de-use-cases`, in `us-east-1` |
| SQL editor | Snowsight **Workspaces** (**Projects > Workspaces**): `.sql` files that can be connected to Git. Worksheets are deprecated. |

The bucket and the Snowflake account are in different regions, so loads cross regions and AWS charges for data transfer out of `us-east-1`. Event notifications are not affected: Snowflake creates its Snowpipe SQS queue in the bucket's region (`us-east-1`), as `SYSTEM$PIPE_STATUS` showed in step 6.

## Key concepts

| Concept | Meaning |
| --- | --- |
| Storage integration | An account-level Snowflake object that holds the trust relationship with an AWS IAM role, so stages need no access keys. |
| External stage | A named pointer to an S3 location that uses a storage integration. Commands read files through `@stage_name`. |
| File format | A named object that describes how to parse files, such as Parquet or CSV options. |
| `COPY INTO` | Loads files from a stage into a table, using a virtual warehouse. |
| Load metadata | For each table, Snowflake records which files were loaded, for 64 days. A rerun of `COPY INTO` skips files already loaded. |
| Snowpipe | A serverless service that runs a `COPY INTO` statement automatically when it is notified of new files. |
| Virtual warehouse | The compute cluster that runs queries and `COPY INTO`. It is billed per second while running and can auto-suspend when idle. |
| RBAC system roles | `USERADMIN` creates users and roles. `SECURITYADMIN` manages grants. `SYSADMIN` creates and owns databases, schemas, and warehouses. `ACCOUNTADMIN` is the top role, used only for account-level objects such as storage integrations. |

## Databricks vs Snowflake

| Databricks | Snowflake | Role in the pipeline |
| --- | --- | --- |
| Storage credential | Storage integration | Trust relationship with an AWS IAM role |
| External location and volume | External stage | Governed path to S3 files |
| Auto Loader | Snowpipe | Incremental, automatic file loading |
| Checkpoint | Load metadata | Record of files already loaded |
| File events | S3 notifications through SQS or SNS (auto-ingest) | How new files are detected |
| Service principal | Service user (`TYPE = SERVICE`) | Non-human identity that runs the pipeline |

## Paths and objects

| Item | Value |
| --- | --- |
| Landing files | `s3://de-use-cases/snowflake/01-load-from-s3/landing/yellow_trips/` |
| Database | `DE_USE_CASES` |
| Schema | `DE_USE_CASES.SF_01_LOAD_FROM_S3` |
| Warehouse | `DE_LOAD_WH` |
| Role | `DE_LOADER_ROLE` |

## Planned steps

This was the plan. All six steps are now completed; see the completed log.

1. Create the S3 landing prefix and copy `yellow_tripdata_2025-01.parquet` into it.
2. Build the Snowflake foundation:
   - the custom role `DE_LOADER_ROLE`, created with `USERADMIN`;
   - an `XSMALL` warehouse `DE_LOAD_WH` with auto-suspend;
   - the database and schema, owned by `SYSADMIN`;
   - least-privilege grants to the role.
3. Create an AWS IAM policy and role for Snowflake scoped to `snowflake/*`, and a storage integration (as `ACCOUNTADMIN`). The role's trust policy uses `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` from `DESC INTEGRATION`.
4. Create the external stage and a Parquet file format, and check the files with `LIST @stage`.
5. Load with `COPY INTO` into a typed table using `MATCH_BY_COLUMN_NAME`. Validate the load, check load history, and rerun to show load metadata skips the loaded file.
6. Set up Snowpipe auto-ingest through an SNS topic in `us-east-1`, then load February automatically.
   - Snowflake creates its Snowpipe SQS queue in the bucket's region, so S3 could notify that queue directly.
   - SNS is used because the bucket is shared. Databricks file events also rely on bucket notifications, and SNS lets several consumers receive the same events without overlapping notification configurations conflicting. Snowflake's docs recommend this when other applications use the bucket's notifications.

## Completed steps

### 1. Create the landing prefix and copy the January file

The owner confirmed on December 14, 2026 that the prefix exists and holds the file.

| Item | Value |
| --- | --- |
| Landing prefix | `s3://de-use-cases/snowflake/01-load-from-s3/landing/yellow_trips/` |
| File | `yellow_tripdata_2025-01.parquet` |
| Copied from | `s3://de-use-cases/databricks/03-medallion-taxi/landing/yellow_trips/` |

Each platform keeps its own copy under its own prefix. That way each platform's IAM role covers only its own prefix (`snowflake/*` or `databricks/*`), and each platform's S3 notifications fire only for its own files.

### 2. Build the Snowflake foundation

The owner confirmed on December 14, 2026 that the following SQL ran successfully in a Snowsight Workspace `.sql` file. `YOUR_USERNAME` stands for the owner's Snowflake user name.

```sql
USE ROLE USERADMIN;
CREATE ROLE IF NOT EXISTS DE_LOADER_ROLE;

USE ROLE SECURITYADMIN;
GRANT ROLE DE_LOADER_ROLE TO ROLE SYSADMIN;
GRANT ROLE DE_LOADER_ROLE TO USER YOUR_USERNAME;

USE ROLE SYSADMIN;
CREATE WAREHOUSE IF NOT EXISTS DE_LOAD_WH
  WAREHOUSE_SIZE = 'XSMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE;
CREATE DATABASE IF NOT EXISTS DE_USE_CASES;
CREATE SCHEMA IF NOT EXISTS DE_USE_CASES.SF_01_LOAD_FROM_S3;

GRANT USAGE ON WAREHOUSE DE_LOAD_WH TO ROLE DE_LOADER_ROLE;
GRANT USAGE ON DATABASE DE_USE_CASES TO ROLE DE_LOADER_ROLE;
GRANT USAGE, CREATE TABLE, CREATE STAGE, CREATE FILE FORMAT, CREATE PIPE
  ON SCHEMA DE_USE_CASES.SF_01_LOAD_FROM_S3 TO ROLE DE_LOADER_ROLE;
```

**System roles**

| Role | Used for |
| --- | --- |
| `USERADMIN` | Creating users and roles |
| `SECURITYADMIN` | Granting roles and managing grants; it inherits `USERADMIN` |
| `SYSADMIN` | Creating and owning warehouses, databases, and schemas |
| `ACCOUNTADMIN` | The top role, reserved for account-level objects such as storage integrations (step 3). Not for daily work. |

`GRANT ROLE DE_LOADER_ROLE TO ROLE SYSADMIN` rolls the custom role up into the system hierarchy. Snowflake recommends this, so `SYSADMIN` can see and manage every object the custom role creates.

**Warehouse options**

| Option | Meaning |
| --- | --- |
| `WAREHOUSE_SIZE = 'XSMALL'` | Smallest size, 1 credit per hour while running; enough for these files |
| `AUTO_SUSPEND = 60` | Suspend after 60 idle seconds. The most important cost setting: a warehouse that never suspends bills continuously. |
| `AUTO_RESUME = TRUE` | Start automatically when a query needs it |
| `INITIALLY_SUSPENDED = TRUE` | Create it suspended, so it costs nothing until first used |

**Grants:** `DE_LOADER_ROLE` can use the warehouse and database. On the schema it can create only what this scenario needs: tables, stages, file formats, and pipes.

Snowflake stores unquoted identifiers in uppercase, so `de_load_wh` and `DE_LOAD_WH` are the same object. This scenario writes them in uppercase to match.

**Verified** by switching to the new role and context:

```sql
USE ROLE DE_LOADER_ROLE;
USE WAREHOUSE DE_LOAD_WH;
USE SCHEMA DE_USE_CASES.SF_01_LOAD_FROM_S3;
SELECT CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_SCHEMA();
```

### 3. IAM role and storage integration

The owner confirmed on December 15, 2026 that the integration works. The successful `LIST @STG_YELLOW_TRIPS` in step 4 proves it.

**AWS IAM policy** `de-sf-s3-read-policy`:

- `s3:GetObject` and `s3:GetObjectVersion` on `arn:aws:s3:::de-use-cases/snowflake/*`.
- `s3:ListBucket` and `s3:GetBucketLocation` on `arn:aws:s3:::de-use-cases`. `ListBucket` is limited by `s3:prefix` to `snowflake` and `snowflake/*`.

**AWS IAM role** `de-sf-s3-read-role`, with the policy attached. It was first created with a temporary trust policy: the owner's own AWS account root and External ID `0000`. Snowflake's identity is not known until the integration exists.

**Storage integration**, created as `ACCOUNTADMIN`. `<de-sf-s3-read-role ARN>` stands for the role's ARN.

```sql
CREATE STORAGE INTEGRATION IF NOT EXISTS DE_S3_SF_INT
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = '<de-sf-s3-read-role ARN>'
  STORAGE_ALLOWED_LOCATIONS = ('s3://de-use-cases/snowflake/');

DESC INTEGRATION DE_S3_SF_INT;

GRANT USAGE ON INTEGRATION DE_S3_SF_INT TO ROLE DE_LOADER_ROLE;
```

**Trust policy update:** the owner replaced the temporary trust with the two values from `DESC INTEGRATION`:

- `Principal` is `STORAGE_AWS_IAM_USER_ARN`, the AWS IAM user Snowflake uses for this account.
- `sts:ExternalId` is `STORAGE_AWS_EXTERNAL_ID`.

The values themselves are not recorded here.

Notes:

- **Why `ACCOUNTADMIN`:** a storage integration is an account-level object, so it needs `ACCOUNTADMIN`, or a role granted `CREATE INTEGRATION`. Granting `USAGE` lets `DE_LOADER_ROLE` use it without any admin rights.
- **Two fences:** `STORAGE_ALLOWED_LOCATIONS` is a Snowflake-side limit on top of the IAM policy. A stage can point only at `s3://de-use-cases/snowflake/`, even if the IAM role allowed more.
- **No self-assume:** Databricks needed the role to trust itself (`de-dbx-allow-self-assume`); that is a Databricks-specific requirement. Snowflake only needs its own IAM user in the trust policy.
- **No validate button:** unlike Databricks' **Validate Configuration**, Snowflake has no test at creation time. `LIST @stage` in step 4 is the first real test.

**Databricks comparison:** this step equals Databricks' IAM role plus storage credential (scenario 02, step 2). `STORAGE_ALLOWED_LOCATIONS` plays the role of the external location's URL scope.

### 4. External stage and file format

The owner confirmed on December 15, 2026 that the stage lists the January file.

```sql
USE ROLE DE_LOADER_ROLE;
USE WAREHOUSE DE_LOAD_WH;
USE SCHEMA DE_USE_CASES.SF_01_LOAD_FROM_S3;

CREATE FILE FORMAT IF NOT EXISTS FF_PARQUET
  TYPE = PARQUET;

CREATE STAGE IF NOT EXISTS STG_YELLOW_TRIPS
  URL = 's3://de-use-cases/snowflake/01-load-from-s3/landing/yellow_trips/'
  STORAGE_INTEGRATION = DE_S3_SF_INT
  FILE_FORMAT = FF_PARQUET;

LIST @STG_YELLOW_TRIPS;

SELECT *
FROM TABLE(INFER_SCHEMA(
  LOCATION    => '@STG_YELLOW_TRIPS',
  FILE_FORMAT => 'FF_PARQUET'
));
```

- `FF_PARQUET` describes how to parse the files. Parquet needs no other options, because its schema is inside the file.
- `STG_YELLOW_TRIPS` points at the landing prefix through the storage integration, so no AWS keys are stored in Snowflake.
- `LIST @STG_YELLOW_TRIPS` returned `yellow_tripdata_2025-01.parquet`. It is the first real connection test: Snowflake assumed the IAM role and listed the prefix. That also confirms step 3's integration and trust policy.
- `INFER_SCHEMA` reads the Parquet metadata and returns each column's name and type without loading any data. The pickup and dropoff columns are `TIMESTAMP_NTZ`, as in Databricks.

**Databricks comparison**

| Snowflake | Databricks |
| --- | --- |
| File format `FF_PARQUET` | `format => 'parquet'` option in `read_files` |
| External stage `STG_YELLOW_TRIPS` | External volume `landing` |
| `LIST @stage` | Listing the volume, or **Test connection** on the external location |
| `INFER_SCHEMA` | Schema inference in `read_files` and Auto Loader |

### 5. COPY INTO (batch load)

The owner confirmed on December 15, 2026 that January loaded into `RAW_YELLOW_TRIPS`.

```sql
ALTER FILE FORMAT FF_PARQUET SET USE_LOGICAL_TYPE = TRUE;

CREATE TABLE IF NOT EXISTS RAW_YELLOW_TRIPS (
  VENDORID              NUMBER,
  TPEP_PICKUP_DATETIME  TIMESTAMP_NTZ,
  TPEP_DROPOFF_DATETIME TIMESTAMP_NTZ,
  PASSENGER_COUNT       NUMBER,
  TRIP_DISTANCE         FLOAT,
  RATECODEID            NUMBER,
  STORE_AND_FWD_FLAG    VARCHAR,
  PULOCATIONID          NUMBER,
  DOLOCATIONID          NUMBER,
  PAYMENT_TYPE          NUMBER,
  FARE_AMOUNT           FLOAT,
  EXTRA                 FLOAT,
  MTA_TAX               FLOAT,
  TIP_AMOUNT            FLOAT,
  TOLLS_AMOUNT          FLOAT,
  IMPROVEMENT_SURCHARGE FLOAT,
  TOTAL_AMOUNT          FLOAT,
  CONGESTION_SURCHARGE  FLOAT,
  AIRPORT_FEE           FLOAT,
  CBD_CONGESTION_FEE    FLOAT,
  SOURCE_FILE           VARCHAR,
  LOADED_AT             TIMESTAMP_LTZ
);

COPY INTO RAW_YELLOW_TRIPS
  FROM @STG_YELLOW_TRIPS
  FILE_FORMAT = (FORMAT_NAME = FF_PARQUET)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  INCLUDE_METADATA = (SOURCE_FILE = METADATA$FILENAME, LOADED_AT = METADATA$START_SCAN_TIME)
  ON_ERROR = ABORT_STATEMENT;
```

| Option | Meaning |
| --- | --- |
| `USE_LOGICAL_TYPE = TRUE` | Honor Parquet logical types, so timestamps and other annotated types load as their real types instead of raw numbers |
| Explicit `CREATE TABLE` | The table defines the types, which match the `INFER_SCHEMA` output from step 4. `SOURCE_FILE` and `LOADED_AT` are audit columns. |
| `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` | Map each Parquet column to the table column of the same name, ignoring case and position |
| `INCLUDE_METADATA` | Fill audit columns from file metadata: `METADATA$FILENAME` (the file name) and `METADATA$START_SCAN_TIME` (when the file was read). This works only with `MATCH_BY_COLUMN_NAME`. |
| `ON_ERROR = ABORT_STATEMENT` | Stop the whole load at the first bad row and load nothing. This is the default for `COPY INTO`. |

Other `ON_ERROR` choices:

- `CONTINUE` loads the good rows and skips the bad ones.
- `SKIP_FILE` skips any file that has an error and loads the rest.

`ABORT_STATEMENT` suits a first load, where any error should be seen and fixed.

**Result:**

```sql
SELECT COUNT(*), MIN(TPEP_PICKUP_DATETIME), MIN(FARE_AMOUNT)
FROM RAW_YELLOW_TRIPS;
```

| Check | Snowflake | Databricks bronze |
| --- | --- | --- |
| Row count | 3,475,226 | 3,475,226 |
| Earliest pickup | 2024-12-31 20:47:55 | 2024-12-31 20:47:55 |
| Lowest fare | -900 | -900 |

The values are identical, so both platforms loaded the same file completely. As in Databricks bronze, the raw table keeps the bad values. Cleaning them is a later layer's job.

**Rerun (not reported):** running the same `COPY INTO` a second time is expected to report that the file was already loaded and load 0 rows, because of load metadata. The result of that rerun was not reported.

### 6. Snowpipe auto-ingest via SNS

The owner confirmed on December 15, 2026 that Snowpipe loaded February into `RAW_YELLOW_TRIPS`, which now holds two source files.

**Chain:** S3 event notification → SNS topic → Snowflake's Snowpipe SQS queue → pipe → `COPY INTO RAW_YELLOW_TRIPS`. `<topic-arn>` stands for the topic's ARN.

#### 6a. SNS topic

Created the Standard topic `de-sf-snowpipe-topic` in `us-east-1`, the bucket's region.

#### 6b. Get Snowflake's subscribe statement

```sql
USE ROLE ACCOUNTADMIN;
SELECT SYSTEM$GET_AWS_SNS_IAM_POLICY('<topic-arn>');
```

This returns a complete policy document. Only its inner statement, which lets Snowflake's AWS user subscribe to the topic, goes into the topic policy.

#### 6c. Topic access policy

The topic's access policy holds three statements:

| Sid | Grants |
| --- | --- |
| `OwnerDefault` | The topic owner's default rights, limited by `AWS:SourceOwner` to the owner's account |
| `AllowS3Publish` | `SNS:Publish` for the service `s3.amazonaws.com`, limited by `ArnLike aws:SourceArn` to bucket `de-use-cases` and by `StringEquals aws:SourceAccount` to the owner's account |
| `AllowSnowflakeSubscribe` | `sns:Subscribe` for Snowflake's AWS IAM user |

**Issue hit:** saving the policy failed. A policy has exactly one `Version` and `Statement` wrapper, so pasting Snowflake's whole output next to the existing policy is invalid JSON. **Fix:** merge the statements into one `Statement` list, each with a unique `Sid`, and replace the editor's whole content.

#### 6d. S3 event notification

On bucket `de-use-cases`, under **Properties > Event notifications**:

| Setting | Value |
| --- | --- |
| Prefix | `snowflake/01-load-from-s3/landing/yellow_trips/` |
| Suffix | `.parquet` |
| Event types | All object create events |
| Destination | SNS topic `de-sf-snowpipe-topic` |

The same list also shows two notifications that Databricks created automatically, one each for scenarios 02 and 03. Setting **File events** to **Automatic** on an external location makes Databricks create the bucket notification, SNS topic, and SQS queue itself, using the `de-dbx-s3-file-events-policy` permissions. Leave them in place. S3 rejects notifications whose prefixes overlap for the same event types, so each platform keeps its own prefix.

#### 6e. Pipe

```sql
CREATE PIPE IF NOT EXISTS PIPE_YELLOW_TRIPS
  AUTO_INGEST = TRUE
  AWS_SNS_TOPIC = '<topic-arn>'
AS
COPY INTO RAW_YELLOW_TRIPS
  FROM @STG_YELLOW_TRIPS
  FILE_FORMAT = (FORMAT_NAME = FF_PARQUET)
  MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
  INCLUDE_METADATA = (SOURCE_FILE = METADATA$FILENAME, LOADED_AT = METADATA$START_SCAN_TIME);
```

- `AUTO_INGEST = TRUE` loads files when notifications arrive.
- `AWS_SNS_TOPIC` makes Snowflake subscribe its own SQS queue to the topic. The subscription shows **Confirmed** in SNS.
- The `COPY INTO` is the same as step 5. A pipe's default `ON_ERROR` is `SKIP_FILE`, not `ABORT_STATEMENT`.
- `SYSTEM$PIPE_STATUS('PIPE_YELLOW_TRIPS')` showed `executionState` `RUNNING`.

**Issue hit:** February had been uploaded before the S3 event notification existed, so S3 sent no event. The pipe status showed it was polling its queue but had no `lastReceivedMessageTimestamp`. **Fix:** created the notification, then caught up with:

```sql
ALTER PIPE PIPE_YELLOW_TRIPS REFRESH;
```

It returned `yellow_tripdata_2025-02.parquet` with status `SENT`. `REFRESH` queues files staged in the last 7 days that have not been loaded. January was skipped, because `REFRESH` checks both the pipe's and the table's load metadata.

**Result:** `RAW_YELLOW_TRIPS` has two source files, January (3,475,226 rows) and February.

**Why SNS:** Snowflake's queue is in the bucket's region, so S3 could notify it directly. The bucket is shared with Databricks file events, and SNS lets several consumers receive the same events without notification conflicts.

**Databricks comparison:** this step equals scenario 02's managed file events plus file arrival trigger. Databricks creates the notification, topic, and queue itself. In Snowflake, the owner creates the SNS topic, its policy, and the S3 notification.

**End-to-end automatic test:** the owner uploaded `yellow_tripdata_2025-03.parquet` to the landing prefix and ran no command. Snowpipe loaded it on its own, and `RAW_YELLOW_TRIPS` now holds three source files: January, February, and March. This proves the full chain S3 → SNS → SQS → Snowpipe.

**Not reported:** the exact February and March row counts, and the result of the step 5 `COPY INTO` rerun.

## How already-loaded files are skipped: Databricks vs Snowflake

> Reference for step 5 (`COPY INTO`) and step 6 (Snowpipe).

| | Databricks Auto Loader | Snowflake `COPY INTO` | Snowflake Snowpipe |
| --- | --- | --- | --- |
| Where the memory lives | Checkpoint folder, one per stream | Load metadata on the target table | Load metadata on the pipe |
| How long it lasts | As long as the checkpoint exists | 64 days | 14 days |
| What identifies a file | File path | File name plus size and ETag (S3's content fingerprint) | File path and name only |
| Same name, changed content | Skipped by default. Reprocessed only with `cloudFiles.allowOverwrites = true`, which can duplicate rows. | Per Snowflake docs the metadata includes the ETag, so a changed file is expected to count as new and reload, with possible duplicates. **To verify** with the test below. | Ignored even though the ETag changed (documented). Failed files also stay recorded, so a fixed file with the same name is ignored. |
| Force a reload | Delete or reset the checkpoint; this reprocesses every file | `FORCE = TRUE` ignores load metadata; this duplicates rows | See "Reload a file that Snowpipe already processed" in Snowflake's Manage Snowpipe docs |
| Old or uncertain files | Not applicable | Files whose `LAST_MODIFIED` is older than 64 days and that have no metadata are skipped unless `LOAD_UNCERTAIN_FILES = TRUE` | After 14 days, a same-name file staged again loads again, with possible duplicates |

- `COPY INTO` and Snowpipe do not share load metadata, so using both on the same files can load them twice. The exception is `ALTER PIPE ... REFRESH`, which checks both.
- Truncating a table does not clear a pipe's load metadata.

**Production rule:** never overwrite a landing file in place. Write each new file with a unique name, for example with a timestamp or batch ID, and treat landing as append-only. Then every tool's skip logic behaves the same.

**Optional test, not yet run,** to verify the `COPY INTO` ETag behavior:

1. In a separate prefix and table, load a tiny CSV with `COPY INTO`.
2. Replace the file with one of the same name but changed content.
3. Rerun `COPY INTO` and check whether the file reloads.
4. Record the result here.

Sources: Snowflake docs, [Data loading considerations](https://docs.snowflake.com/en/user-guide/data-load-considerations-load) and [Snowpipe introduction](https://docs.snowflake.com/en/user-guide/data-load-snowpipe-intro).

## Documentation approach

Add setup steps to the completed log only after the owner executes them successfully and confirms the result. Explain new commands, options, arguments, and settings before execution. Proceed one step at a time.

## Production notes

- **Keep `ACCOUNTADMIN` for account-level objects such as integrations.** Do daily work in a custom role rolled up to `SYSADMIN`.
- **Set `AUTO_SUSPEND` on every warehouse.** It is the most important cost setting.
- **Use `STORAGE_ALLOWED_LOCATIONS` as a second fence** on top of the IAM policy.
- **Load into an explicit table schema** with `MATCH_BY_COLUMN_NAME`, and record lineage with `INCLUDE_METADATA`, such as the source file and load time.
- **Create the S3 event notification before files arrive.** Use `ALTER PIPE ... REFRESH`, which covers the last 7 days, to catch up on files that arrived earlier.
- **On a shared bucket, fan out through SNS** and keep each consumer on a non-overlapping prefix.
- **`COPY INTO` and Snowpipe do not share load memory.** `COPY INTO` keeps 64 days of metadata on the table. Snowpipe keeps 14 days on the pipe and identifies files by path only. Never overwrite landing files, and do not use both loaders on the same files.
- **Pipes default to `ON_ERROR = SKIP_FILE`.** Monitor `COPY_HISTORY` and `SYSTEM$PIPE_STATUS` for skipped files.
- **Snowpipe runs on serverless compute with a per-file charge.** Prefer fewer, larger files over many small ones.
- **In production, a dedicated role or service user owns the pipe,** not a human user.
