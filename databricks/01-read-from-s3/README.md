# Scenario 01: Read files from Amazon S3 using Databricks

Objective: read a small dummy dataset from a private S3 bucket using Databricks and Unity Catalog access controls. AWS supplies storage for this scenario, so it belongs under `databricks/`.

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

## Completed steps

### 1. Confirm the workspace region and Unity Catalog assignment

The owner inspected the account console and confirmed these details on December 8, 2026:

| Item | Confirmed value |
| --- | --- |
| Databricks edition | Enterprise |
| Workspace | `dbx-workspace` |
| Cloud | AWS |
| Workspace region | `us-east-1` |
| Unity Catalog metastore | `metastore_aws_us_east_1` |
| Metastore region | `us-east-1` |
| Workspace assigned to metastore | Yes |

The final region confirmation supersedes the earlier report of `us-east-2`. These settings were confirmed by the owner, not independently inspected through a connected account.

A metastore is the top-level Unity Catalog container for data metadata and access governance. The workspace's existing assignment allows us to proceed with configuring governed storage access without creating another metastore.

### 2. Create the shared S3 bucket

The owner confirmed successful creation of bucket `de-use-cases` in AWS region `us-east-1`.

| Item | Confirmed value |
| --- | --- |
| Bucket name | `de-use-cases` |
| Region | `us-east-1` |
| Purpose | Shared storage for multiple platforms and scenarios |

The owner chose a shared bucket instead of a Databricks-specific bucket. Platform and scenario prefixes organize objects inside it, following the repository's platform grouping. Individual bucket security settings have not yet been separately confirmed.

Future access policies should restrict this workload to its scenario prefix; folder naming alone does not enforce access isolation. All prefixes in this bucket share its `us-east-1` region.

### 3. Create the scenario prefix

The owner confirmed successful creation of the following nested folders through the S3 console's **Objects > Create folder** action:

```text
s3://de-use-cases/databricks/01-read-from-s3/input/
```

- `databricks/` groups scenarios whose primary processing platform is Databricks.
- `01-read-from-s3/` isolates this scenario's files.
- `input/` holds the source files to be read.

S3 represents these folders as object-key prefixes. Creating the structure does not grant Databricks access. No dataset upload has been confirmed yet.

### 4. Create the S3 read permission policy

The owner confirmed successful creation of the customer-managed IAM policy `de-dbx-01-s3-read-policy` through **IAM > Policies > Create policy > JSON**.

An IAM permission policy defines allowed actions and their resource scope. Creating this policy alone does not grant access; it must later be attached to an identity such as an IAM role.

The policy created was:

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

- `Version` identifies the AWS policy language version, not the creation date.
- `Statement` contains permission rules, each optionally labeled by `Sid`.
- `Effect: Allow` permits the listed `Action` on the specified `Resource` when any `Condition` matches.
- An ARN (Amazon Resource Name) identifies an AWS resource.
- `StringLike` matches a text pattern; `*` matches any sequence of characters.
- `s3:GetBucketLocation` reads the region; `s3:ListBucket` lists names only for allowed request prefixes; `s3:GetObject` reads objects under the scenario path.

This policy grants no write or delete actions.

### 5. Create the initial IAM role

The owner confirmed successful creation of `de-dbx-01-s3-read-role` in the bucket's AWS account through **IAM > Roles > Create role > Custom trust policy**, with `de-dbx-01-s3-read-policy` attached.

An IAM role provides an identity that a trusted caller can assume using temporary credentials. Its permission policy defines allowed operations; its trust policy defines who may assume it.

The initial trust policy used was:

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

`Principal` identifies the trusted Databricks Unity Catalog role. `sts:AssumeRole` requests temporary role credentials from AWS Security Token Service. `StringEquals` requires an exact external-ID match.

This was the initial configuration. Step 7 records how the owner replaced `0000` with the generated External ID and configured the role to assume itself.

Reference: [Databricks manual S3 connection setup](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/s3/s3-external-location-manual).

### 6. Create the Databricks storage credential

The owner confirmed successful creation of `de_dbx_01_s3_read_credential` in `dbx-workspace` through **Catalog > Connect > Credentials > Create credential**.

| Setting | Value |
| --- | --- |
| Credential type | AWS IAM Role |
| IAM role | `de-dbx-01-s3-read-role`, using its ARN copied from AWS |
| Limit to read-only use | Enabled, per the completed instructions |
| Comment | Read-only access for the S3 reading scenario |

A storage credential registers the AWS role with Unity Catalog. It does not store dataset files. The owner confirmed completion of the instruction to save the generated External ID; its value has not been supplied in this chat.

Credential creation registered the role with Unity Catalog. Step 8 records the connection validation.

### 7. Finish the IAM role configuration

The owner confirmed both updates to `de-dbx-01-s3-read-role` in AWS IAM.

1. Under **Trust relationships > Edit trust policy**, replaced the temporary `0000` with the External ID from `de_dbx_01_s3_read_credential`. Kept the Databricks Unity Catalog role as a trusted principal and added the scenario role's own ARN to the same statement.
2. Under **Permissions > Add permissions > Create inline policy**, created `de-dbx-01-allow-self-assume`. It allows `sts:AssumeRole` on the scenario role's own ARN only. The existing `de-dbx-01-s3-read-policy` defines the separate S3 read permissions.

The trust policy identifies who can assume the role. The inline policy gives the role permission to assume itself.

### 8. Validate the Databricks storage credential

The owner confirmed that **Validate Configuration** passed for `de_dbx_01_s3_read_credential` in **Catalog > Connect > Credentials** in `dbx-workspace`. This records the credential configuration check. Reading a dataset is a separate verification step.

### 9. Create the external location

The owner confirmed successful creation of the external location through **Catalog > Connect > External locations > Create external location**.

| Setting | Value |
| --- | --- |
| Name | `de_dbx_01_s3_read_location` |
| URL | `s3://de-use-cases/databricks/01-read-from-s3/` |
| Storage credential | `de_dbx_01_s3_read_credential` (read-only) |
| File events | Disabled |

An external location pairs a cloud storage path with a storage credential, so Unity Catalog can govern access to that path.

**Test connection** passed for Read, List, Path Exists, Assume Role, Self Assume Role, and External ID.

The initial Read check failed. The fix was to correct the `s3:prefix` path in the `ListScenarioFiles` statement of `de-dbx-01-s3-read-policy`. The policy shown in step 4 is the initial version.

File events stay disabled on purpose. The read-only role lacks `s3:GetBucketNotification` and SNS/SQS permissions. A later Auto Loader scenario will add them.

### 10. Create the catalog and schema

The owner confirmed successful creation of:

| Object | Name |
| --- | --- |
| Catalog | `de_use_cases` (Standard) |
| Schema | `de_use_cases.dbx_01_read_from_s3` |

Unity Catalog uses a three-level namespace: `catalog.schema.object`. The catalog groups all use cases; the schema isolates this scenario's objects.

### 11. Create the external volume

The owner uploaded a sample file through the AWS console:

```text
s3://de-use-cases/databricks/01-read-from-s3/input/orders.csv
```

It holds 3 rows with columns `order_id`, `customer`, `amount`, and `order_date`.

The owner then created an external volume over the `input/` folder:

| Setting | Value |
| --- | --- |
| Volume | `de_use_cases.dbx_01_read_from_s3.raw_input` |
| Type | External |
| Storage path | `s3://de-use-cases/databricks/01-read-from-s3/input/` |
| Access path | `/Volumes/de_use_cases/dbx_01_read_from_s3/raw_input/` |

A volume governs access to non-tabular files under a path. The owner verified that `orders.csv` is visible in Catalog Explorer.

### 12. Read the data from a notebook

The owner created the notebook `/Workspace/Shared/de-use-cases/databricks/01-read-from-s3/01_read_from_s3` and ran it on **Serverless** compute. Serverless was chosen over a classic cluster: there is no cluster to manage, and cost accrues only while code runs.

The notebook read the file two ways: with `spark.read` (CSV, `header`, `inferSchema`) and with SQL `read_files`. The final version reads the folder with an explicit schema and a rescue column:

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

- `read_files` adds a `_rescued_data` column by default.
- Schema inference picks the narrowest type that fits every sampled value. A test file, `orders_bad.csv`, with `amount` set to `not_a_number`, widened `amount` to `STRING`.
- An explicit schema keeps the intended types. Values that do not fit go to `_rescued_data` instead of changing the column type.

The test file `orders_bad.csv` was deleted afterwards.

### 13. Create the service principal

The owner created the service principal `de-dbx-01-s3-reader-sp` in the account console and assigned it to `dbx-workspace` with **User** permission.

A service principal is a non-human identity for jobs and automation. SQL grants identify it by its UUID (Application ID), not by its display name or numeric ID. No OAuth secret was created; one is only needed when something outside Databricks authenticates as the service principal.

### 14. Grant least-privilege access

The owner ran these grants, with `<sp-application-id>` standing for the service principal's Application ID:

```sql
GRANT USE CATALOG ON CATALOG de_use_cases TO `<sp-application-id>`;
GRANT USE SCHEMA ON SCHEMA de_use_cases.dbx_01_read_from_s3 TO `<sp-application-id>`;
GRANT READ VOLUME ON VOLUME de_use_cases.dbx_01_read_from_s3.raw_input TO `<sp-application-id>`;
```

The Application ID is in backticks because the UUID contains hyphens. The owner verified the grants with `SHOW GRANTS` and shared the notebook with the service principal as **Can View**.

Deliberately not granted: `READ FILES` on the external location, `WRITE VOLUME`, and `CREATE TABLE`. The service principal can read the volume's files and nothing else.

### 15. Run the notebook as a job

The owner created the job `de-dbx-01-read-from-s3-job`:

| Setting | Value |
| --- | --- |
| Task | `read_orders` |
| Type | Notebook, Workspace source |
| Compute | Serverless |
| Schedule | None |
| Run as | `de-dbx-01-s3-reader-sp` |

Setting **Run as** to the service principal required granting the owner the **Use** permission (Service Principal User) on it. **Manage** alone does not allow running as it.

**Run now** succeeded. The output showed the 3 rows, and the run details show the service principal as **Run as**.

## Documentation approach

Add setup steps to the completed log only after the owner executes them successfully and confirms the result. Explain new commands, options, arguments, and settings before execution. Proceed one step at a time.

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
