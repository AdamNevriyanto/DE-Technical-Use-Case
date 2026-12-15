# Scenario 01: Read files from Amazon S3 using Databricks

**Status:** Completed in December 2026. Step 1 was confirmed on December 8, 2026.

## TL;DR

- **What you build:** a read-only, governed path from a private S3 bucket into Databricks. Unity Catalog controls it, and a notebook job running as a service principal reads a small CSV file.
- **What you learn:** IAM roles and trust policies, Unity Catalog storage credentials, external locations and volumes, `read_files` with an explicit schema, service principals, and least-privilege grants.
- **Cost and time:** about 1 to 2 hours. The cost is close to zero: one tiny file in S3 and a few minutes of Serverless compute.

AWS supplies the storage, but Databricks does the processing, so this scenario lives under `databricks/`.

## Flow diagram

```mermaid
flowchart LR
  subgraph AWS
    S3["S3: databricks/01-read-from-s3/input/orders.csv"]
    ROLE["IAM role de-dbx-01-s3-read-role"]
  end
  subgraph DBX["Databricks / Unity Catalog"]
    CRED["Storage credential de_dbx_01_s3_read_credential"]
    LOC["External location de_dbx_01_s3_read_location"]
    VOL["External volume raw_input"]
    NB["Notebook 01_read_from_s3"]
    JOB["Job de-dbx-01-read-from-s3-job"]
    SP["Service principal de-dbx-01-s3-reader-sp"]
  end
  CRED -->|"assumes"| ROLE
  ROLE -->|"read-only access"| S3
  LOC -->|"uses"| CRED
  VOL -->|"governed by"| LOC
  NB -->|"read_files"| VOL
  JOB -->|"runs"| NB
  SP -->|"run as"| JOB
  SP -.->|"USE CATALOG, USE SCHEMA, READ VOLUME"| VOL
```

## Prerequisites

This is the first scenario, so it builds everything it needs. You need:

- A Databricks workspace on AWS with Unity Catalog enabled. Step 1 confirms this.
- An AWS account where you can create S3 buckets and IAM roles and policies.
- Account admin access in Databricks, to create a service principal (step 13).

## Key concepts

| Concept | Simple explanation | Analogy | Snowflake equivalent |
| --- | --- | --- | --- |
| S3 bucket and prefix | A bucket is a storage container. A prefix is the folder-like start of a file's name, such as `databricks/01-read-from-s3/`. | A warehouse building and an aisle inside it | Same S3 bucket |
| IAM policy | A JSON document that lists allowed actions on resources | A list of rooms a key can open | Same IAM policy |
| IAM role | An AWS identity that a trusted caller can temporarily become, to get the role's permissions | A visitor badge handed out at reception | Same IAM role |
| Trust policy | The part of a role that says who may assume it | The reception desk's guest list | Same trust policy |
| External ID | A shared secret value that the caller must present when assuming the role. It stops other customers of the same service from using your role. | A password on the guest list | `STORAGE_AWS_EXTERNAL_ID` |
| Metastore | The top-level Unity Catalog container for metadata and access rules in a region | The head office that keeps all the records | Snowflake account |
| Storage credential | A Unity Catalog object that registers an IAM role, so Databricks can use it | A badge registered with security | Storage integration |
| External location | A storage path paired with a storage credential, so Unity Catalog can govern that path | A signed lease for one aisle | External stage, as the URL scope |
| Volume | A Unity Catalog object for non-table files under a path, read as `/Volumes/...` | A labeled shelf in the aisle | External stage |
| Three-level namespace | Every object is named `catalog.schema.object` | Building, floor, room | `database.schema.object` |
| Serverless compute | Compute that Databricks starts for you; you pay only while code runs | A taxi instead of owning a car | Virtual warehouse with auto-suspend |
| `_rescued_data` | A column where `read_files` puts values that do not fit the schema | A lost-and-found box | No direct equivalent; `ON_ERROR` options |
| Service principal | A non-human identity for jobs and automation | A robot employee with its own badge | Service user |
| Least privilege | Grant only the exact rights a job needs | Give the cleaner a key to one floor, not the whole building | Same principle |

## Objects created

| Name | Platform | Type | Purpose | Read/write |
| --- | --- | --- | --- | --- |
| `de-use-cases` | AWS | S3 bucket | Shared storage for all platforms and scenarios | Not applicable |
| `databricks/01-read-from-s3/input/` | AWS | S3 prefix | Holds this scenario's input file | Not applicable |
| `de-dbx-01-s3-read-policy` | AWS | IAM policy | Read and list only this scenario's prefix | Read |
| `de-dbx-01-s3-read-role` | AWS | IAM role | The identity Unity Catalog assumes | Read |
| `de-dbx-01-allow-self-assume` | AWS | Inline IAM policy | Lets the role assume itself | Not applicable |
| `de_dbx_01_s3_read_credential` | Databricks | Storage credential | Registers the IAM role in Unity Catalog | Read-only |
| `de_dbx_01_s3_read_location` | Databricks | External location | Governs `s3://de-use-cases/databricks/01-read-from-s3/` | Read-only |
| `de_use_cases` | Databricks | Catalog (Standard) | Groups all use cases | Not applicable |
| `de_use_cases.dbx_01_read_from_s3` | Databricks | Schema | Holds this scenario's objects | Not applicable |
| `de_use_cases.dbx_01_read_from_s3.raw_input` | Databricks | External volume | Exposes `input/` as `/Volumes/...` | Read |
| `01_read_from_s3` | Databricks | Notebook | Reads the CSV | Read |
| `de-dbx-01-s3-reader-sp` | Databricks | Service principal | Runs the job | Read |
| `de-dbx-01-read-from-s3-job` | Databricks | Job | Runs the notebook as the service principal | Read |

## Step-by-step guide

### Step 1. Confirm the workspace region and Unity Catalog assignment

**Goal.** Know where the workspace runs and that Unity Catalog is attached to it.

**Why.** Storage should be in the same region as the workspace, to avoid cross-region cost and latency. A metastore is the top-level Unity Catalog container for data metadata and access rules. Without one assigned, none of the later steps work.

**Do it.** In the Databricks account console, open the workspace and the metastore pages and note the values below.

**Verify.** The owner confirmed these values on December 8, 2026:

| Item | Confirmed value |
| --- | --- |
| Databricks edition | Enterprise |
| Workspace | `dbx-workspace` |
| Cloud | AWS |
| Workspace region | `us-east-1` |
| Unity Catalog metastore | `metastore_aws_us_east_1` |
| Metastore region | `us-east-1` |
| Workspace assigned to metastore | Yes |

The final region confirmation replaces an earlier report of `us-east-2`. The owner confirmed these settings; they were not independently inspected. The existing assignment means no new metastore is needed.

**If it fails.** No errors were hit. Check the region carefully: an early report said `us-east-2`.

### Step 2. Create the shared S3 bucket

**Goal.** One bucket for every platform and scenario in this repository.

**Why.** A shared bucket keeps all use cases in one place, with platform and scenario prefixes inside it that mirror this repository's folders. Folder names alone do not isolate access. IAM policies must limit each workload to its own prefix, as step 4 does.

**Do it.** In the S3 console, create the bucket:

| Item | Value |
| --- | --- |
| Bucket name | `de-use-cases` |
| Region | `us-east-1` |
| Purpose | Shared storage for multiple platforms and scenarios |

**Verify.** The owner confirmed the bucket exists in `us-east-1`. Individual bucket security settings were not separately confirmed. All prefixes in this bucket share its region.

**If it fails.** No errors were hit.

### Step 3. Create the scenario prefix

**Goal.** A folder for this scenario's input files.

**Why.** S3 has no real folders. A "folder" is a prefix, the start of each file's key, and the console shows prefixes as folders. Creating them grants no access.

**Do it.** In the S3 console, use **Objects > Create folder** to create:

```text
s3://de-use-cases/databricks/01-read-from-s3/input/
```

**What each part means.**

- `databricks/` groups scenarios whose main processing platform is Databricks.
- `01-read-from-s3/` isolates this scenario's files.
- `input/` holds the source files to read.

**Verify.** The owner confirmed the nested folders exist. The data file is uploaded later, in step 11.

**If it fails.** No errors were hit.

### Step 4. Create the S3 read permission policy

**Goal.** An IAM policy that can only read and list this scenario's prefix.

**Why.** An IAM permission policy defines allowed actions and their scope. Creating it grants nothing yet. It takes effect once it is attached to an identity, such as the role in step 5.

**Do it.** In **IAM > Policies > Create policy > JSON**, create the customer-managed policy `de-dbx-01-s3-read-policy`. This is the initial version; step 9 corrects the `s3:prefix` path in `ListScenarioFiles`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "GetBucketRegion",
      "Effect": "Allow",
      "Action": "s3:GetBucketLocation",
      "Resource": "arn:aws:s3:::de-use-cases"
    },
    {
      "Sid": "ListScenarioFiles",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::de-use-cases",
      "Condition": {
        "StringLike": {
          "s3:prefix": [
            "databricks/01-read-from-s3/",
            "databricks/01-read-from-s3/*"
          ]
        }
      }
    },
    {
      "Sid": "ReadScenarioFiles",
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::de-use-cases/databricks/01-read-from-s3/*"
    }
  ]
}
```

**What each option means.**

- `Version` is the AWS policy language version, not a creation date.
- `Statement` holds the permission rules. `Sid` is an optional label for each rule.
- `Effect: Allow` permits the listed `Action` on the `Resource` when every `Condition` matches.
- An ARN (Amazon Resource Name) identifies an AWS resource. `arn:aws:s3:::de-use-cases` is the bucket; adding `/...` targets objects inside it.
- `StringLike` matches a text pattern, where `*` means any characters.
- `s3:GetBucketLocation` reads the bucket's region.
- `s3:ListBucket` lists file names, but only for the allowed prefixes.
- `s3:GetObject` reads files under the scenario path.

The policy grants no write or delete actions.

**Verify.** The owner confirmed the policy was created.

**If it fails.** This exact policy later made the external location's **Read** check fail; step 9 has the fix.

### Step 5. Create the initial IAM role

**Goal.** A role that Unity Catalog can assume to read the bucket.

**Why.** An IAM role is an identity that a trusted caller can assume to get temporary credentials. Its permission policy says what it may do. Its trust policy says who may assume it.

**Do it.** In the bucket's AWS account, open **IAM > Roles > Create role > Custom trust policy**. Create `de-dbx-01-s3-read-role`, attach `de-dbx-01-s3-read-policy`, and use this initial trust policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::414351767826:role/unity-catalog-prod-UCMasterRole-14S5ZJVKOTYTL"
      },
      "Action": "sts:AssumeRole",
      "Condition": {
        "StringEquals": {
          "sts:ExternalId": "0000"
        }
      }
    }
  ]
}
```

**What each option means.**

- `Principal` is the trusted Databricks Unity Catalog role. This ARN is Databricks' own, published in its setup docs; it is not this project's account.
- `sts:AssumeRole` asks AWS Security Token Service (STS) for temporary role credentials.
- `StringEquals` on `sts:ExternalId` requires an exact External ID match. `0000` is a placeholder; Databricks only generates the real value in step 6.

**Verify.** The owner confirmed the role exists with the policy attached.

**If it fails.** No errors were hit. Step 7 replaces `0000` and lets the role assume itself.

Reference: [Databricks manual S3 connection setup](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual).

### Step 6. Create the Databricks storage credential

**Goal.** Register the IAM role in Unity Catalog.

**Why.** A storage credential tells Unity Catalog which IAM role to use. It holds no data. Creating it also generates the External ID that the trust policy needs.

**Do it.** In `dbx-workspace`, open **Catalog > Connect > Credentials > Create credential**:

| Setting | Value |
| --- | --- |
| Name | `de_dbx_01_s3_read_credential` |
| Credential type | AWS IAM Role |
| IAM role | `de-dbx-01-s3-read-role`, using its ARN copied from AWS |
| Limit to read-only use | Enabled |
| Comment | Read-only access for the S3 reading scenario |

Save the generated External ID for step 7. Its value is not recorded here.

**Verify.** The owner confirmed the credential was created and the External ID saved. Step 8 validates it.

**If it fails.** No errors were hit.

### Step 7. Finish the IAM role configuration

**Goal.** Make the trust policy match Databricks' real External ID, and let the role assume itself.

**Why.** Databricks requires the role to trust itself as well as the Unity Catalog role. The trust policy says who may assume the role; the inline policy gives the role permission to do so.

**Do it.** In AWS IAM, on `de-dbx-01-s3-read-role`:

1. Under **Trust relationships > Edit trust policy**, replace `0000` with the External ID from `de_dbx_01_s3_read_credential`. Keep the Unity Catalog role as a trusted principal, and add the role's own ARN to the same statement.
2. Under **Permissions > Add permissions > Create inline policy**, create `de-dbx-01-allow-self-assume`. It allows `sts:AssumeRole` on the role's own ARN only. `de-dbx-01-s3-read-policy` still defines the S3 read permissions.

**Verify.** The owner confirmed both updates.

**If it fails.** No errors were hit. A wrong External ID shows up as a failed **External ID** check in step 8 or 9.

### Step 8. Validate the storage credential

**Goal.** Check that Unity Catalog can assume the role.

**Why.** It catches trust policy mistakes before any data is read.

**Do it.** In **Catalog > Connect > Credentials**, open `de_dbx_01_s3_read_credential` and click **Validate Configuration**.

**Verify.** The owner confirmed validation passed. This checks the credential's configuration only; reading data is tested in steps 9 and 11.

**If it fails.** No errors were hit.

### Step 9. Create the external location

**Goal.** Let Unity Catalog govern the scenario's S3 path.

**Why.** An external location pairs a storage path with a storage credential. Unity Catalog then controls who may use that path.

**Do it.** Open **Catalog > Connect > External locations > Create external location**:

| Setting | Value |
| --- | --- |
| Name | `de_dbx_01_s3_read_location` |
| URL | `s3://de-use-cases/databricks/01-read-from-s3/` |
| Storage credential | `de_dbx_01_s3_read_credential` (read-only) |
| File events | Disabled |

**What each option means.**

- **URL** is the path this location governs, including everything below it.
- **File events** let Databricks learn about new files from S3 notifications. They stay off here on purpose: the read-only role lacks `s3:GetBucketNotification` and SNS/SQS permissions. [Scenario 02](../02-autoloader-bronze/README.md) adds them.

**Verify.** **Test connection** passed for Read, List, Path Exists, Assume Role, Self Assume Role, and External ID.

**If it fails.** The first **Read** check failed. The `s3:prefix` path in the `ListScenarioFiles` statement of `de-dbx-01-s3-read-policy` was wrong. Correcting it fixed the check. Step 4 shows the initial version.

### Step 10. Create the catalog and schema

**Goal.** A place in Unity Catalog for this scenario's objects.

**Why.** Unity Catalog names every object as `catalog.schema.object`. The catalog groups all use cases, and the schema isolates this scenario.

**Do it.** Create:

| Object | Name |
| --- | --- |
| Catalog | `de_use_cases` (Standard) |
| Schema | `de_use_cases.dbx_01_read_from_s3` |

**Verify.** The owner confirmed both exist.

**If it fails.** No errors were hit.

### Step 11. Upload the sample file and create the external volume

**Goal.** Expose the input files through Unity Catalog.

**Why.** A volume governs access to non-table files under a path. Code reads it with a simple `/Volumes/...` path, and grants such as `READ VOLUME` control who may read it.

**Do it.** In the AWS console, upload the sample file:

```text
s3://de-use-cases/databricks/01-read-from-s3/input/orders.csv
```

It holds 3 rows with columns `order_id`, `customer`, `amount`, and `order_date`.

Then create an external volume over `input/`:

| Setting | Value |
| --- | --- |
| Volume | `de_use_cases.dbx_01_read_from_s3.raw_input` |
| Type | External |
| Storage path | `s3://de-use-cases/databricks/01-read-from-s3/input/` |
| Access path | `/Volumes/de_use_cases/dbx_01_read_from_s3/raw_input/` |

**What each option means.** An **External** volume points at a path you own; dropping the volume does not delete the files. The **access path** is the name code uses.

**Verify.** The owner confirmed `orders.csv` is visible in Catalog Explorer.

**If it fails.** No errors were hit.

### Step 12. Read the data from a notebook

**Goal.** Read the CSV with correct column types.

**Why.** This is the first real read through the governed path. It also shows why explicit schemas beat inference.

**Do it.** Create the notebook `/Workspace/Shared/de-use-cases/databricks/01-read-from-s3/01_read_from_s3` and run it on **Serverless** compute. Serverless was chosen over a classic cluster: there is no cluster to manage, and cost accrues only while code runs.

The notebook first read the file with `spark.read` (CSV, `header`, `inferSchema`) and with SQL `read_files`. The final version reads the folder with an explicit schema and a rescue column:

```sql
SELECT *
FROM read_files(
  '/Volumes/de_use_cases/dbx_01_read_from_s3/raw_input/',
  format => 'csv',
  header => true,
  schema => 'order_id INT, customer STRING, amount DOUBLE, order_date DATE',
  rescuedDataColumn => '_rescued_data'
);
```

**What each option means.**

- `format => 'csv'` sets the file format.
- `header => true` takes column names from the first line.
- `schema => '...'` fixes the column types instead of guessing them.
- `rescuedDataColumn => '_rescued_data'` names the column for values that do not fit. `read_files` adds a `_rescued_data` column by default.

**Verify.** The query returns the 3 rows with the declared types.

**If it fails.** Schema inference picks the narrowest type that fits every sampled value. A test file, `orders_bad.csv`, with `amount` set to `not_a_number`, widened `amount` to `STRING` for the whole read. An explicit schema keeps the intended types, and values that do not fit go to `_rescued_data`. The test file was deleted afterwards.

### Step 13. Create the service principal

**Goal.** A non-human identity to run the job.

**Why.** Jobs should not run as a person. A service principal keeps working when people change roles, and gets only the rights the job needs.

**Do it.** In the account console, create `de-dbx-01-s3-reader-sp` and assign it to `dbx-workspace` with **User** permission.

**What each option means.**

- SQL grants identify a service principal by its UUID (Application ID), not its display name or numeric ID.
- No OAuth secret was created. A secret is only needed when something outside Databricks logs in as the service principal.

**Verify.** The owner confirmed the service principal exists and is assigned to the workspace.

**If it fails.** No errors were hit.

### Step 14. Grant least-privilege access

**Goal.** Let the service principal read the volume and nothing else.

**Why.** Least privilege limits the damage if a job or identity is misused.

**Do it.** Run these grants, with `<sp-application-id>` standing for the service principal's Application ID:

```sql
GRANT USE CATALOG ON CATALOG de_use_cases TO `<sp-application-id>`;
GRANT USE SCHEMA ON SCHEMA de_use_cases.dbx_01_read_from_s3 TO `<sp-application-id>`;
GRANT READ VOLUME ON VOLUME de_use_cases.dbx_01_read_from_s3.raw_input TO `<sp-application-id>`;
```

Then share the notebook with the service principal as **Can View**.

**What each option means.**

- `USE CATALOG` and `USE SCHEMA` let it see inside the catalog and schema. They grant no data access on their own.
- `READ VOLUME` lets it read the volume's files.
- The Application ID is in backticks because the UUID contains hyphens.
- Deliberately not granted: `READ FILES` on the external location, `WRITE VOLUME`, and `CREATE TABLE`.

**Verify.** The owner checked the grants with `SHOW GRANTS`.

**If it fails.** No errors were hit.

### Step 15. Run the notebook as a job

**Goal.** Run the notebook unattended, as the service principal.

**Why.** This proves the least-privilege setup works for automation, not just for the owner.

**Do it.** Create the job `de-dbx-01-read-from-s3-job`:

| Setting | Value |
| --- | --- |
| Task | `read_orders` |
| Type | Notebook, Workspace source |
| Compute | Serverless |
| Schedule | None |
| Run as | `de-dbx-01-s3-reader-sp` |

**What each option means.** **Run as** is the identity the job's code runs under. Setting it to a service principal requires the **Use** permission (Service Principal User) on that service principal.

**Verify.** **Run now** succeeded. The output showed the 3 rows, and the run details show the service principal as **Run as**.

**If it fails.** Setting **Run as** needed the owner to be granted **Use** on the service principal. **Manage** alone does not allow running as it.

## Troubleshooting summary

| Error or symptom | Cause | Fix |
| --- | --- | --- |
| External location **Test connection**: Read check failed | Wrong `s3:prefix` path in the `ListScenarioFiles` statement of `de-dbx-01-s3-read-policy` | Correct the prefix path in the policy |
| `amount` inferred as `STRING` | Schema inference widened the type because of a bad value (`not_a_number` in `orders_bad.csv`) | Use an explicit schema with `rescuedDataColumn` |
| Cannot set the job's **Run as** to the service principal | The owner had **Manage** but not **Use** on the service principal | Grant the owner **Use** (Service Principal User) |

## Production notes

This scenario is a learning setup. These notes record what would change in production.

**Access and identity**

- Grant access to groups, not individual users. Give Unity Catalog grants and the service principal's **Use** permission to a group such as `data-engineers`. Access then survives people joining or leaving, and you change one membership instead of many grants.
- **Manage** and **Use** on a service principal are separate. **Manage** administers it: permissions, rename, delete. **Use** (Service Principal User) allows acting as it, such as setting a job's **Run as**. Manage does not imply Use, so managing a service principal does not let anyone borrow its identity.
- `USE CATALOG`, `USE SCHEMA`, and `READ VOLUME` are enough to read files through a volume. `READ FILES` on the external location is not needed.

**Code and deployment**

- The workspace `Shared` folder is fine for learning only. In production, keep notebooks and code in Git. Set the job's source to **Git provider**, or deploy with Databricks Asset Bundles from CI/CD running as the service principal. This gives version history, code review, and a record of the exact code each run used.

**Data quality**

- Prefer an explicit schema to inference in pipelines. Inference picks the narrowest type that fits every sampled value, so one bad value widens the column. Step 12 shows `amount` becoming `STRING`.
- `read_files` and Auto Loader infer from a sample: by default up to 50 GB or 1,000 files. Bad data outside the sample is not seen at inference time.
- Keep `_rescued_data` in the raw (bronze) layer and alert when it is not null.

**Storage**

- File events are disabled because the role is read-only. Enabling them needs S3 bucket-notification and SNS/SQS permissions; a later Auto Loader scenario will add them.
- One IAM role and storage credential per scenario is fine for learning, but it leads to role sprawl. In production, prefer one credential per bucket or domain prefix, with one external location per use case.
- The bucket and workspace are both in `us-east-1`. Other platforms in this repository run elsewhere: Snowflake in AWS `ap-southeast-1` and Confluent Cloud in AWS `ap-southeast-3`. If they read this bucket, they pay cross-region transfer cost and add latency.
- If S3 versioning is enabled on the bucket, noncurrent object versions keep costing storage. Add a lifecycle rule to expire them.

## Cleanup and cost

**What keeps costing money:** almost nothing. The job has no schedule, and Serverless compute bills only while it runs. S3 storage for one small file is negligible. IAM roles, policies, and Unity Catalog objects are free.

**How to pause:** nothing to pause. Keep the job unscheduled.

**How to remove the objects, if you ever want to.** This is documentation only, not an instruction. Remove them in dependency order, from the consumers down to storage:

1. Job `de-dbx-01-read-from-s3-job`, then notebook `01_read_from_s3`.
2. Grants on the service principal, then service principal `de-dbx-01-s3-reader-sp`.
3. Volume `raw_input`, then schema `dbx_01_read_from_s3`. Keep catalog `de_use_cases`; other scenarios use it.
4. External location `de_dbx_01_s3_read_location`, then storage credential `de_dbx_01_s3_read_credential`.
5. In AWS: role `de-dbx-01-s3-read-role` with its inline policy, then policy `de-dbx-01-s3-read-policy`.
6. The `databricks/01-read-from-s3/` prefix. Keep bucket `de-use-cases`; other scenarios use it.

## Self-check questions

<details>
<summary>1. Why does the IAM role need a trust policy as well as a permission policy?</summary>

The permission policy says what the role may do. The trust policy says who may assume the role. Without trust for the Unity Catalog role and a matching External ID, Databricks cannot use the role at all.
</details>

<details>
<summary>2. What is the difference between a storage credential and an external location?</summary>

A storage credential registers an IAM role. An external location pairs that credential with a specific S3 path, so Unity Catalog can govern access to that path.
</details>

<details>
<summary>3. Why did `amount` become `STRING`, and how was it fixed?</summary>

Inference picks the narrowest type that fits every value. One value, `not_a_number`, only fits `STRING`. An explicit schema keeps `amount` as `DOUBLE`, and bad values go to `_rescued_data`.
</details>

<details>
<summary>4. Which grants does the service principal need to read the volume, and which were left out?</summary>

`USE CATALOG`, `USE SCHEMA`, and `READ VOLUME`. Left out on purpose: `READ FILES` on the external location, `WRITE VOLUME`, and `CREATE TABLE`.
</details>

<details>
<summary>5. Why did setting the job's Run as fail at first?</summary>

**Manage** on a service principal lets you administer it, but not act as it. Acting as it needs **Use** (Service Principal User).
</details>

## Next scenario

[Scenario 02: Ingest order files into a bronze table with Auto Loader](../02-autoloader-bronze/README.md)

## Documentation approach

Add setup steps to the completed log only after the owner executes them successfully and confirms the result. Explain new commands, options, arguments, and settings before execution. Proceed one step at a time.
