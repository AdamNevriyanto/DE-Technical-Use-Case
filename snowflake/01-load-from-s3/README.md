# Scenario 01: Load NYC taxi data from Amazon S3 into Snowflake

**Status:** Completed on December 15, 2026. All six planned steps are done. Steps 1 and 2 were confirmed on December 14, 2026, and steps 3 to 6 on December 15, 2026.

## TL;DR

- **What you build:** a load path for real NYC TLC yellow taxi Parquet data, from the shared S3 bucket into the Snowflake table `RAW_YELLOW_TRIPS`. You load first in batch with `COPY INTO`, then automatically with Snowpipe auto-ingest through an SNS topic.
- **What you learn:** Snowflake system roles and a custom role, virtual warehouses with auto-suspend, storage integrations, external stages and file formats, `COPY INTO` options, load metadata, and Snowpipe with S3 event notifications. Each part is compared with the Databricks approach from the [Databricks scenarios](../../databricks/).
- **Cost and time:** the time was not recorded; the work ran over December 14 and 15, 2026. The cost is small: an `XSMALL` warehouse bills 1 credit per hour only while running, Snowpipe charges per file on serverless compute, and AWS charges for data transfer out of `us-east-1`, because the Snowflake account is in another region.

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

## Prerequisites

This scenario reuses storage and data from the Databricks scenarios. You need:

- The shared S3 bucket `de-use-cases` in `us-east-1`, created in [Databricks scenario 01](../../databricks/01-read-from-s3/README.md).
- The January file `yellow_tripdata_2025-01.parquet` under `s3://de-use-cases/databricks/03-medallion-taxi/landing/yellow_trips/`, from [Databricks scenario 03](../../databricks/03-medallion-taxi/README.md). Step 1 copies it.
- An AWS account where you can create IAM policies and roles, SNS topics, and S3 event notifications.
- A Snowflake account with `ACCOUNTADMIN` access, for the storage integration (step 3) and the SNS policy lookup (step 6). This scenario used:

| Item | Value |
| --- | --- |
| Snowflake edition | Enterprise |
| Snowflake cloud and region | AWS `ap-southeast-1` |
| S3 bucket | `de-use-cases`, in `us-east-1` |
| SQL editor | Snowsight **Workspaces** (**Projects > Workspaces**): `.sql` files that can be connected to Git. Worksheets are deprecated. |

The bucket and the Snowflake account are in different regions, so loads cross regions and AWS charges for data transfer out of `us-east-1`. Event notifications are not affected: Snowflake creates its Snowpipe SQS queue in the bucket's region (`us-east-1`), as `SYSTEM$PIPE_STATUS` showed in step 6.

## Key concepts

| Concept | Simple explanation | Analogy | Databricks equivalent |
| --- | --- | --- | --- |
| RBAC system roles | Built-in roles. `USERADMIN` creates users and roles. `SECURITYADMIN` manages grants and inherits `USERADMIN`. `SYSADMIN` creates and owns databases, schemas, and warehouses. `ACCOUNTADMIN` is the top role, used only for account-level objects such as storage integrations. | Job titles in an office, each with its own set of keys | Account and workspace admins, plus Unity Catalog grants |
| Custom role rolled up to `SYSADMIN` | A role you create, such as `DE_LOADER_ROLE`, granted to `SYSADMIN` so `SYSADMIN` can see and manage everything it creates | A team lead who reports to a department head | Grants to a group or service principal |
| Virtual warehouse | The compute cluster that runs queries and `COPY INTO`. It is billed per second while running and can auto-suspend when idle. | A taxi meter that runs only while you ride | Serverless compute |
| Unquoted identifiers are uppercase | Snowflake stores unquoted names in uppercase, so `de_load_wh` and `DE_LOAD_WH` are the same object | A filing clerk who writes every label in capitals | Unity Catalog names in this repository are lowercase |
| Storage integration | An account-level Snowflake object that holds the trust relationship with an AWS IAM role, so stages need no access keys | A badge registered with security | Storage credential |
| `STORAGE_ALLOWED_LOCATIONS` | A Snowflake-side limit on which S3 paths stages may use, on top of the IAM policy | A second fence inside the first one | The external location's URL scope |
| `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` | The AWS user Snowflake uses for your account, and a shared secret it presents. Both go into the IAM role's trust policy. | The visitor's name and password on the guest list | Unity Catalog role and the credential's External ID |
| External stage | A named pointer to an S3 location that uses a storage integration. Commands read files through `@stage_name`. | A labeled shelf in a warehouse aisle | External location and volume (here, external volume `landing`) |
| File format | A named object that describes how to parse files, such as Parquet or CSV options | A recipe card for reading files | `format => 'parquet'` option in `read_files` |
| `LIST @stage` | Lists the files a stage can see. It is the first real test of the integration. | Opening the shelf to look inside | Listing the volume, or **Test connection** on the external location |
| `INFER_SCHEMA` | Reads file metadata and returns column names and types without loading data | Reading a box's label without opening it | Schema inference in `read_files` and Auto Loader |
| `COPY INTO` | Loads files from a stage into a table, using a virtual warehouse | A loading dock crew that moves boxes onto shelves | Batch read with `read_files` |
| `USE_LOGICAL_TYPE` | A Parquet file format option that honors Parquet logical types, so timestamps load as real types instead of raw numbers | Reading "2025-01-01" instead of a raw day counter | No separate option used in the Databricks scenarios |
| `MATCH_BY_COLUMN_NAME` | Maps each file column to the table column with the same name, ignoring position and, with `CASE_INSENSITIVE`, case | Sorting mail by name, not by slot number | No separate option used in the Databricks scenarios |
| `INCLUDE_METADATA` | Fills table columns from file metadata, such as `METADATA$FILENAME` and `METADATA$START_SCAN_TIME`. Works only with `MATCH_BY_COLUMN_NAME`. | A delivery stamp on each box | The `_metadata` file column |
| `ON_ERROR` | What to do with bad rows: `ABORT_STATEMENT`, `CONTINUE`, or `SKIP_FILE` | A quality inspector's rule book | `_rescued_data` column |
| Load metadata | For each table, Snowflake records which files were loaded, for 64 days. A rerun of `COPY INTO` skips files already loaded. A pipe keeps its own load metadata for 14 days. | A logbook of deliveries already received | Checkpoint |
| ETag | S3's content fingerprint for a file. `COPY INTO` load metadata stores it with the file name and size. | A seal number on a package | Not used: Auto Loader identifies files by path |
| Snowpipe | A serverless service that runs a `COPY INTO` statement automatically when it is notified of new files | A doorbell that calls the loading crew | Auto Loader |
| Auto-ingest | Snowpipe learns about new files from S3 notifications through SQS or SNS | A doorbell wired to the front gate | File events, plus a file arrival trigger |
| S3 event notification | A bucket setting that sends a message when objects are created under a prefix | A motion sensor at the gate | Created by Databricks when **File events** is **Automatic** |
| SNS topic and fan-out | Amazon Simple Notification Service. A topic receives one message and copies it to every subscriber, so several consumers get the same events. | A radio station many receivers tune into | Databricks creates its own SNS topic and SQS queue |
| SQS queue | Amazon Simple Queue Service. A queue holds messages until a consumer reads them. Snowflake creates and owns its Snowpipe queue. | A mailbox | Databricks-managed SQS queue for file events |
| `ALTER PIPE ... REFRESH` | Queues files staged in the last 7 days that have not been loaded, to catch up on files that arrived without a notification | Rechecking the mailbox for letters that came before the doorbell worked | No direct equivalent recorded |
| `SYSTEM$PIPE_STATUS` | Returns a pipe's state as JSON, such as `executionState` and `lastReceivedMessageTimestamp` | A dashboard light on the doorbell | Stream or job run status |
| Service user | A non-human Snowflake user (`TYPE = SERVICE`) that runs pipelines | A robot employee with its own badge | Service principal |

## Objects created

| Name | Platform | Type | Purpose | Read/write |
| --- | --- | --- | --- | --- |
| `de-use-cases` | AWS | S3 bucket (shared, from Databricks scenario 01) | Shared storage for all platforms and scenarios | Not applicable |
| `snowflake/01-load-from-s3/landing/yellow_trips/` | AWS | S3 prefix | Holds the January, February, and March Parquet files | Not applicable |
| `de-sf-s3-read-policy` | AWS | IAM policy | Read and list only `snowflake/*` | Read |
| `de-sf-s3-read-role` | AWS | IAM role | The identity Snowflake assumes through the storage integration | Read |
| `de-sf-snowpipe-topic` | AWS | SNS topic (Standard, `us-east-1`) | Receives S3 events and fans them out to Snowflake's queue | Not applicable |
| Event notification on `snowflake/01-load-from-s3/landing/yellow_trips/` (`.parquet`) | AWS | S3 event notification | Sends object-create events to `de-sf-snowpipe-topic` | Not applicable |
| Snowflake's Snowpipe SQS queue | AWS (owned by Snowflake) | SQS queue, subscribed to the topic | Delivers notifications to the pipe; created by Snowflake, not by the owner | Not applicable |
| `DE_S3_SF_INT` | Snowflake | Storage integration | Trust relationship with `de-sf-s3-read-role`, limited to `s3://de-use-cases/snowflake/` | Read |
| `DE_LOADER_ROLE` | Snowflake | Custom role | Daily work for this scenario | Read and write |
| `DE_LOAD_WH` | Snowflake | Warehouse (`XSMALL`) | Runs `COPY INTO` and queries | Not applicable |
| `DE_USE_CASES` | Snowflake | Database | Groups use cases | Not applicable |
| `DE_USE_CASES.SF_01_LOAD_FROM_S3` | Snowflake | Schema | Holds this scenario's objects | Not applicable |
| `FF_PARQUET` | Snowflake | File format | Parses Parquet, with `USE_LOGICAL_TYPE = TRUE` | Not applicable |
| `STG_YELLOW_TRIPS` | Snowflake | External stage | Points at the landing prefix through `DE_S3_SF_INT` | Read |
| `RAW_YELLOW_TRIPS` | Snowflake | Table | Raw taxi rows plus audit columns `SOURCE_FILE` and `LOADED_AT` | Write |
| `PIPE_YELLOW_TRIPS` | Snowflake | Pipe (auto-ingest) | Loads new files into `RAW_YELLOW_TRIPS` automatically | Read stage, write table |

## Step-by-step guide

### Step 1. Create the landing prefix and copy the January file

**Goal.** Put the January taxi file under a Snowflake-only prefix in the shared bucket.

**Why.** Each platform keeps its own copy under its own prefix. That way each platform's IAM role covers only its own prefix (`snowflake/*` or `databricks/*`), and each platform's S3 notifications fire only for its own files.

**Do it.** In the S3 console, create the prefix and copy the file into it:

| Item | Value |
| --- | --- |
| Landing prefix | `s3://de-use-cases/snowflake/01-load-from-s3/landing/yellow_trips/` |
| File | `yellow_tripdata_2025-01.parquet` |
| Copied from | `s3://de-use-cases/databricks/03-medallion-taxi/landing/yellow_trips/` |

**What each option means.**

- A prefix is the folder-like start of a file's name. S3 has no real folders.
- `landing/` holds raw files exactly as they arrive. `yellow_trips/` holds one dataset.

**Verify.** The owner confirmed on December 14, 2026 that the prefix exists and holds the file.

**If it fails.** No errors were hit.

### Step 2. Build the Snowflake foundation

**Goal.** A custom role, a small warehouse, a database and schema, and least-privilege grants.

**Why.** Each system role has one job, and daily work should run in a custom role with only the rights it needs. The warehouse is the compute that runs the loads; its settings control cost.

**Do it.** The owner ran this SQL in a Snowsight Workspace `.sql` file. `YOUR_USERNAME` stands for the owner's Snowflake user name.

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

**What each option means.**

- `USERADMIN` is used for creating users and roles.
- `SECURITYADMIN` is used for granting roles and managing grants; it inherits `USERADMIN`.
- `SYSADMIN` is used for creating and owning warehouses, databases, and schemas.
- `ACCOUNTADMIN` is the top role, reserved for account-level objects such as storage integrations (step 3). It is not for daily work.
- `GRANT ROLE DE_LOADER_ROLE TO ROLE SYSADMIN` rolls the custom role up into the system hierarchy. Snowflake recommends this, so `SYSADMIN` can see and manage every object the custom role creates.
- `WAREHOUSE_SIZE = 'XSMALL'` is the smallest size, 1 credit per hour while running; enough for these files.
- `AUTO_SUSPEND = 60` suspends the warehouse after 60 idle seconds. It is the most important cost setting: a warehouse that never suspends bills continuously.
- `AUTO_RESUME = TRUE` starts the warehouse automatically when a query needs it.
- `INITIALLY_SUSPENDED = TRUE` creates it suspended, so it costs nothing until first used.
- Grants: `DE_LOADER_ROLE` can use the warehouse and database. On the schema it can create only what this scenario needs: tables, stages, file formats, and pipes.
- Snowflake stores unquoted identifiers in uppercase, so `de_load_wh` and `DE_LOAD_WH` are the same object. This scenario writes them in uppercase to match.

**Verify.** The owner confirmed on December 14, 2026 that the SQL ran successfully, and verified it by switching to the new role and context:

```sql
USE ROLE DE_LOADER_ROLE;
USE WAREHOUSE DE_LOAD_WH;
USE SCHEMA DE_USE_CASES.SF_01_LOAD_FROM_S3;
SELECT CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_SCHEMA();
```

**If it fails.** No errors were hit.

### Step 3. Create the IAM role and storage integration

**Goal.** Let Snowflake read `snowflake/*` in the bucket without storing AWS keys.

**Why.** A storage integration holds the trust relationship with an IAM role, so stages need no access keys. This step equals Databricks' IAM role plus storage credential (scenario 02, step 2). `STORAGE_ALLOWED_LOCATIONS` plays the role of the external location's URL scope.

**Do it.**

1. In AWS IAM, create the policy `de-sf-s3-read-policy`:
   - `s3:GetObject` and `s3:GetObjectVersion` on `arn:aws:s3:::de-use-cases/snowflake/*`.
   - `s3:ListBucket` and `s3:GetBucketLocation` on `arn:aws:s3:::de-use-cases`. `ListBucket` is limited by `s3:prefix` to `snowflake` and `snowflake/*`.
2. Create the role `de-sf-s3-read-role`, with the policy attached. It was first created with a temporary trust policy: the owner's own AWS account root and External ID `0000`. Snowflake's identity is not known until the integration exists.
3. In Snowflake, as `ACCOUNTADMIN`, create the storage integration. `<de-sf-s3-read-role ARN>` stands for the role's ARN.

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

4. Update the trust policy. The owner replaced the temporary trust with the two values from `DESC INTEGRATION`:
   - `Principal` is `STORAGE_AWS_IAM_USER_ARN`, the AWS IAM user Snowflake uses for this account.
   - `sts:ExternalId` is `STORAGE_AWS_EXTERNAL_ID`.

   The values themselves are not recorded here.

**What each option means.**

- **Why `ACCOUNTADMIN`:** a storage integration is an account-level object, so it needs `ACCOUNTADMIN`, or a role granted `CREATE INTEGRATION`. Granting `USAGE` lets `DE_LOADER_ROLE` use it without any admin rights.
- `TYPE = EXTERNAL_STAGE` and `STORAGE_PROVIDER = 'S3'` say the integration serves stages on S3. `ENABLED = TRUE` turns it on.
- `STORAGE_AWS_ROLE_ARN` names the IAM role Snowflake assumes.
- **Two fences:** `STORAGE_ALLOWED_LOCATIONS` is a Snowflake-side limit on top of the IAM policy. A stage can point only at `s3://de-use-cases/snowflake/`, even if the IAM role allowed more.
- `DESC INTEGRATION` shows `STORAGE_AWS_IAM_USER_ARN` and `STORAGE_AWS_EXTERNAL_ID` for the trust policy.
- **No self-assume:** Databricks needed the role to trust itself (`de-dbx-allow-self-assume`); that is a Databricks-specific requirement. Snowflake only needs its own IAM user in the trust policy.

**Verify.** The owner confirmed on December 15, 2026 that the integration works. **No validate button:** unlike Databricks' **Validate Configuration**, Snowflake has no test at creation time. `LIST @stage` in step 4 is the first real test, and the successful `LIST @STG_YELLOW_TRIPS` there proves it.

**If it fails.** No errors were hit.

### Step 4. Create the external stage and file format

**Goal.** Point Snowflake at the landing prefix and see the January file.

**Why.** A stage is the named path that `COPY INTO` and Snowpipe read from. A file format tells them how to parse the files.

**Do it.**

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

**What each option means.**

- `FF_PARQUET` describes how to parse the files. Parquet needs no other options, because its schema is inside the file. Databricks equivalent: the `format => 'parquet'` option in `read_files`.
- `STG_YELLOW_TRIPS` points at the landing prefix through the storage integration, so no AWS keys are stored in Snowflake. Databricks equivalent: the external volume `landing`.
- `LIST @STG_YELLOW_TRIPS` lists the files. Databricks equivalent: listing the volume, or **Test connection** on the external location.
- `INFER_SCHEMA` reads the Parquet metadata and returns each column's name and type without loading any data. Databricks equivalent: schema inference in `read_files` and Auto Loader.

**Verify.** The owner confirmed on December 15, 2026 that the stage lists the January file. `LIST @STG_YELLOW_TRIPS` returned `yellow_tripdata_2025-01.parquet`. It is the first real connection test: Snowflake assumed the IAM role and listed the prefix. That also confirms step 3's integration and trust policy. `INFER_SCHEMA` showed the pickup and dropoff columns as `TIMESTAMP_NTZ`, as in Databricks.

**If it fails.** No errors were hit.

### Step 5. Load in batch with COPY INTO

**Goal.** Load January into a typed table with audit columns.

**Why.** `COPY INTO` is Snowflake's batch loader. An explicit table schema fixes the types, and audit columns record lineage. The load also shows how load metadata works.

**Do it.**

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

**What each option means.**

- `USE_LOGICAL_TYPE = TRUE` honors Parquet logical types, so timestamps and other annotated types load as their real types instead of raw numbers.
- The explicit `CREATE TABLE` defines the types, which match the `INFER_SCHEMA` output from step 4. `SOURCE_FILE` and `LOADED_AT` are audit columns.
- `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` maps each Parquet column to the table column of the same name, ignoring case and position.
- `INCLUDE_METADATA` fills audit columns from file metadata: `METADATA$FILENAME` (the file name) and `METADATA$START_SCAN_TIME` (when the file was read). This works only with `MATCH_BY_COLUMN_NAME`.
- `ON_ERROR = ABORT_STATEMENT` stops the whole load at the first bad row and loads nothing. This is the default for `COPY INTO`. Other choices:
  - `CONTINUE` loads the good rows and skips the bad ones.
  - `SKIP_FILE` skips any file that has an error and loads the rest.

  `ABORT_STATEMENT` suits a first load, where any error should be seen and fixed.

**Verify.** The owner confirmed on December 15, 2026 that January loaded into `RAW_YELLOW_TRIPS`. Check it with:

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

**If it fails.** No errors were hit.

### Step 6. Set up Snowpipe auto-ingest through SNS

**Goal.** Load new files automatically as they land, starting with February.

**Why.** Snowpipe runs the same `COPY INTO` on serverless compute whenever S3 reports a new file. The chain is: S3 event notification → SNS topic → Snowflake's Snowpipe SQS queue → pipe → `COPY INTO RAW_YELLOW_TRIPS`.

Snowflake creates its Snowpipe SQS queue in the bucket's region, so S3 could notify that queue directly. SNS is used because the bucket is shared. Databricks file events also rely on bucket notifications, and SNS lets several consumers receive the same events without overlapping notification configurations conflicting. Snowflake's docs recommend this when other applications use the bucket's notifications.

This step equals Databricks scenario 02's managed file events plus file arrival trigger. Databricks creates the notification, topic, and queue itself. In Snowflake, the owner creates the SNS topic, its policy, and the S3 notification.

**Do it.** `<topic-arn>` stands for the topic's ARN.

#### 6a. Create the SNS topic

Create the Standard topic `de-sf-snowpipe-topic` in `us-east-1`, the bucket's region.

#### 6b. Get Snowflake's subscribe statement

```sql
USE ROLE ACCOUNTADMIN;
SELECT SYSTEM$GET_AWS_SNS_IAM_POLICY('<topic-arn>');
```

This returns a complete policy document. Only its inner statement, which lets Snowflake's AWS user subscribe to the topic, goes into the topic policy.

#### 6c. Set the topic access policy

The topic's access policy holds three statements:

| Sid | Grants |
| --- | --- |
| `OwnerDefault` | The topic owner's default rights, limited by `AWS:SourceOwner` to the owner's account |
| `AllowS3Publish` | `SNS:Publish` for the service `s3.amazonaws.com`, limited by `ArnLike aws:SourceArn` to bucket `de-use-cases` and by `StringEquals aws:SourceAccount` to the owner's account |
| `AllowSnowflakeSubscribe` | `sns:Subscribe` for Snowflake's AWS IAM user |

#### 6d. Create the S3 event notification

On bucket `de-use-cases`, under **Properties > Event notifications**:

| Setting | Value |
| --- | --- |
| Prefix | `snowflake/01-load-from-s3/landing/yellow_trips/` |
| Suffix | `.parquet` |
| Event types | All object create events |
| Destination | SNS topic `de-sf-snowpipe-topic` |

The same list also shows two notifications that Databricks created automatically, one each for scenarios 02 and 03. Setting **File events** to **Automatic** on an external location makes Databricks create the bucket notification, SNS topic, and SQS queue itself, using the `de-dbx-s3-file-events-policy` permissions. Leave them in place. S3 rejects notifications whose prefixes overlap for the same event types, so each platform keeps its own prefix.

#### 6e. Create the pipe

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

**What each option means.**

- A Standard SNS topic delivers each message to every subscriber. It lives in `us-east-1`, the bucket's region.
- `SYSTEM$GET_AWS_SNS_IAM_POLICY` returns the policy statement Snowflake needs on the topic. It runs as `ACCOUNTADMIN`.
- `OwnerDefault`, `AllowS3Publish`, and `AllowSnowflakeSubscribe` are the `Sid` labels of the three topic policy statements. `aws:SourceArn` and `aws:SourceAccount` make sure only this bucket in the owner's account can publish.
- The notification's **Prefix** and **Suffix** limit events to `.parquet` files in this scenario's landing prefix, so it does not overlap the Databricks notifications.
- `AUTO_INGEST = TRUE` loads files when notifications arrive.
- `AWS_SNS_TOPIC` makes Snowflake subscribe its own SQS queue to the topic.
- The `COPY INTO` is the same as step 5. A pipe's default `ON_ERROR` is `SKIP_FILE`, not `ABORT_STATEMENT`.
- `ALTER PIPE ... REFRESH` queues files staged in the last 7 days that have not been loaded. It checks both the pipe's and the table's load metadata.

**Verify.** The owner confirmed on December 15, 2026 that Snowpipe loaded February into `RAW_YELLOW_TRIPS`.

- The subscription shows **Confirmed** in SNS.
- `SYSTEM$PIPE_STATUS('PIPE_YELLOW_TRIPS')` showed `executionState` `RUNNING`.
- `ALTER PIPE PIPE_YELLOW_TRIPS REFRESH` returned `yellow_tripdata_2025-02.parquet` with status `SENT`. January was skipped, because `REFRESH` checks both the pipe's and the table's load metadata.
- **Result:** `RAW_YELLOW_TRIPS` had two source files, January (3,475,226 rows) and February.
- **End-to-end automatic test:** the owner uploaded `yellow_tripdata_2025-03.parquet` to the landing prefix and ran no command. Snowpipe loaded it on its own, and `RAW_YELLOW_TRIPS` now holds three source files: January, February, and March. This proves the full chain S3 → SNS → SQS → Snowpipe.
- **Not reported:** the exact February and March row counts, and the result of the step 5 `COPY INTO` rerun.

**If it fails.**

- **6c, saving the topic policy failed.** A policy has exactly one `Version` and `Statement` wrapper, so pasting Snowflake's whole output next to the existing policy is invalid JSON. **Fix:** merge the statements into one `Statement` list, each with a unique `Sid`, and replace the editor's whole content.
- **6e, February was not loaded.** February had been uploaded before the S3 event notification existed, so S3 sent no event. The pipe status showed it was polling its queue but had no `lastReceivedMessageTimestamp`. **Fix:** created the notification, then caught up with:

```sql
ALTER PIPE PIPE_YELLOW_TRIPS REFRESH;
```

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

## Troubleshooting summary

| Error or symptom | Cause | Fix |
| --- | --- | --- |
| Saving the SNS topic access policy failed (step 6c) | Snowflake's whole `SYSTEM$GET_AWS_SNS_IAM_POLICY` output was pasted next to the existing policy. A policy has exactly one `Version` and `Statement` wrapper, so the result was invalid JSON. | Merge the statements into one `Statement` list, each with a unique `Sid`, and replace the editor's whole content |
| February was not loaded by the pipe; `SYSTEM$PIPE_STATUS` showed polling but no `lastReceivedMessageTimestamp` (step 6e) | February was uploaded before the S3 event notification existed, so S3 sent no event | Create the notification, then run `ALTER PIPE PIPE_YELLOW_TRIPS REFRESH;` to queue unloaded files from the last 7 days |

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

## Cleanup and cost

**What keeps costing money:**

- **Warehouse `DE_LOAD_WH`:** 1 credit per hour, but only while running. `AUTO_SUSPEND = 60` stops it after 60 idle seconds, so it costs nothing while idle.
- **Snowpipe:** the pipe stays active and listens for new files. Each file it loads is charged on serverless compute, with a per-file charge.
- **Storage:** `RAW_YELLOW_TRIPS` holds three months of taxi rows in Snowflake storage, and the three Parquet files stay in S3.
- **Cross-region transfer:** every load reads from `us-east-1` into `ap-southeast-1`, so AWS charges for data transfer out of `us-east-1`.

IAM roles and policies, the storage integration, the stage, and the file format are free.

**How to pause:** stop the pipe from loading new files:

```sql
ALTER PIPE PIPE_YELLOW_TRIPS SET PIPE_EXECUTION_PAUSED = TRUE;
```

The warehouse needs no action; it auto-suspends after 60 idle seconds.

**How to remove the objects, if you ever want to.** This is documentation only, not an instruction. Remove them in dependency order, from the consumers down to storage:

1. Pipe `PIPE_YELLOW_TRIPS`. This stops new loads.
2. The S3 event notification on `snowflake/01-load-from-s3/landing/yellow_trips/`, then SNS topic `de-sf-snowpipe-topic`. Leave the two Databricks notifications in place; scenarios 02 and 03 use them.
3. Table `RAW_YELLOW_TRIPS`, stage `STG_YELLOW_TRIPS`, and file format `FF_PARQUET`.
4. Schema `DE_USE_CASES.SF_01_LOAD_FROM_S3`. Drop database `DE_USE_CASES` only if no other scenario uses it.
5. Warehouse `DE_LOAD_WH`.
6. Storage integration `DE_S3_SF_INT`, as `ACCOUNTADMIN`, then role `DE_LOADER_ROLE`.
7. In AWS: role `de-sf-s3-read-role`, then policy `de-sf-s3-read-policy`.
8. The `snowflake/01-load-from-s3/` prefix. Keep bucket `de-use-cases`; the Databricks scenarios and other scenarios share it.

## Self-check questions

<details>
<summary>1. Why does the storage integration need `ACCOUNTADMIN`, and how does `DE_LOADER_ROLE` use it?</summary>

A storage integration is an account-level object, so it needs `ACCOUNTADMIN` or a role granted `CREATE INTEGRATION`. `GRANT USAGE ON INTEGRATION DE_S3_SF_INT TO ROLE DE_LOADER_ROLE` lets the custom role use it without any admin rights.
</details>

<details>
<summary>2. What are the "two fences" on S3 access?</summary>

The IAM policy `de-sf-s3-read-policy` limits the role to `snowflake/*`. `STORAGE_ALLOWED_LOCATIONS` is a second, Snowflake-side limit: a stage can point only at `s3://de-use-cases/snowflake/`, even if the IAM role allowed more.
</details>

<details>
<summary>3. What would a second run of the step 5 `COPY INTO` do, and why?</summary>

It is expected to report that the file was already loaded and load 0 rows, because the table's load metadata records loaded files for 64 days. The result of that rerun was not reported.
</details>

<details>
<summary>4. Why was February not loaded at first, and how was it fixed?</summary>

February was uploaded before the S3 event notification existed, so S3 sent no event. After creating the notification, `ALTER PIPE PIPE_YELLOW_TRIPS REFRESH` queued it. `REFRESH` covers files staged in the last 7 days and skipped January, because it checks both the pipe's and the table's load metadata.
</details>

<details>
<summary>5. Why use an SNS topic instead of notifying Snowflake's SQS queue directly?</summary>

The bucket is shared with Databricks file events. S3 rejects notifications whose prefixes overlap for the same event types, and SNS lets several consumers receive the same events without conflicts. Snowflake's docs recommend it when other applications use the bucket's notifications.
</details>

## Next scenario

[Scenario 01: Iceberg interoperability between Databricks and Snowflake](../../databricks-x-snowflake/01-iceberg-interop/README.md)

## Documentation approach

Add setup steps to the completed log only after the owner executes them successfully and confirms the result. Explain new commands, options, arguments, and settings before execution. Proceed one step at a time.
