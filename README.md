# DE-Technical-Use-Case

A collection of data engineering, data architecture, AI engineering, and solution architecture scenarios. Each scenario will live in its own subfolder within this single Git repository.

## Learning path

Follow the scenarios in this order. Each builds on objects from the earlier ones.

| # | Scenario | Platform(s) | What you learn | Status | Link |
| --- | --- | --- | --- | --- | --- |
| 1 | Read files from Amazon S3 | Databricks, AWS | IAM roles, storage credentials, external locations and volumes, explicit schemas, service principals, least-privilege grants | Completed | [databricks/01-read-from-s3](databricks/01-read-from-s3/README.md) |
| 2 | Auto Loader into a bronze table | Databricks, AWS | Incremental ingestion, checkpoints, schema evolution, `_rescued_data`, file events, file arrival triggers | Completed | [databricks/02-autoloader-bronze](databricks/02-autoloader-bronze/README.md) |
| 3 | Medallion pipeline on NYC taxi data | Databricks, AWS | Lakeflow Declarative Pipelines, streaming tables vs materialized views, expectations, reconciling counts, pipeline permissions | Completed | [databricks/03-medallion-taxi](databricks/03-medallion-taxi/README.md) |
| 4 | Load NYC taxi data from S3 into Snowflake | Snowflake, AWS | RBAC roles, warehouses, storage integrations, stages, `COPY INTO`, load metadata, Snowpipe with SNS | Completed | [snowflake/01-load-from-s3](snowflake/01-load-from-s3/README.md) |
| 5 | Iceberg interoperability | Databricks, Snowflake, AWS | Apache Iceberg, Iceberg REST catalog, credential vending, catalog integrations, one copy of data for two engines | Planned | [databricks-x-snowflake/01-iceberg-interop](databricks-x-snowflake/01-iceberg-interop/README.md) |

## Concept map: Databricks and Snowflake

The same idea often has a different name on each platform.

| Idea | Databricks | Snowflake |
| --- | --- | --- |
| Trust an AWS IAM role for storage access | Storage credential | Storage integration |
| A governed S3 path | External location | External stage, scoped by `STORAGE_ALLOWED_LOCATIONS` |
| Files you read by path | Volume (`/Volumes/...`) | Stage (`@stage`) |
| Load new files incrementally | Auto Loader | Snowpipe |
| Remember which files were loaded | Checkpoint | Load metadata |
| Detect new files from S3 events | File events (managed SNS and SQS) | Auto-ingest through SQS, or SNS fan-out |
| Declarative pipeline that keeps tables fresh | Lakeflow Declarative Pipelines | Dynamic Tables |
| Non-human identity for automation | Service principal | Service user |
| Governance and catalog layer | Unity Catalog | Horizon |

## Completed setup log

Recorded on December 8, 2026 (Asia/Jakarta). The repository owner confirmed the initial Git setup was completed without issues. Commands below document the setup procedure; they are not a captured terminal history. Personal identity values remain placeholders.

### 1. Create the GitHub repository

Created `DE-Technical-Use-Case` as a public repository on GitHub Free, as confirmed by the owner.

Repository: https://github.com/AdamNevriyanto/DE-Technical-Use-Case

### 2. Open the local repository folder

Used Git Bash in the repository root:

```bash
cd /d/solo-leveling-data-engineer/DE-Technical-Use-Case
```

### 3. Initialize Git and configure commit identity

Initialized a single repository at the root with the `main` branch and configured a commit identity:

```bash
git init -b main
git config user.name "Your Name"
git config user.email "YOUR_GITHUB_EMAIL"
```

The `.git` directory belongs at the repository root. Scenario folders do not need separate Git repositories. Commit identity and GitHub authentication serve different purposes.

### 4. Create the initial ignore rules

Added `.gitignore` with these rules:

```gitignore
# Local environment files and secrets
.env
.env.*
!.env.example

# Python environments and caches
.venv/
venv/
__pycache__/
*.py[cod]
.pytest_cache/

# Local logs
*.log
```

Environment examples may be tracked; they should contain placeholders rather than credentials.

### 5. Create the initial commit

```bash
git add .gitignore
git status
git commit -m "chore: initialize repository"
```

Locally verified initial commit: `696cb43` (`chore: initialize repository`).

### 6. Connect the remote and push

```bash
git remote add origin https://github.com/AdamNevriyanto/DE-Technical-Use-Case.git
git remote -v
git push -u origin main
```

The owner confirmed successful setup, including the push. Local inspection verified the expected `origin` URL and that `main` tracks `origin/main` at the initial commit. The authentication method was not independently inspected.

### 7. Protect the main branch

The owner confirmed successful completion of the following GitHub ruleset setup on December 8, 2026. This records the owner's confirmation; the remote settings were not independently inspected.

In repository **Settings > Rules > Rulesets**, created a branch ruleset with:

| Setting | Value |
| --- | --- |
| Name | `protect-main` |
| Enforcement | Active |
| Target | Default branch (`main`) |
| Restrict deletions | Enabled |
| Block force pushes | Enabled |
| Require a pull request before merging | Enabled |
| Required approvals | 0 |
| Required status checks | Disabled until a working CI workflow exists |

Changes to `main` now follow a pull request workflow. Zero required approvals allows the repository owner to merge their own pull requests while working alone.

### 8. Publish documentation through a pull request

The owner confirmed that creating the documentation branch, committing and pushing the README, merging the pull request, and updating local `main` all succeeded. Local inspection verified merge commit `bbba419` for pull request #1 and a clean working tree before this log update.

The completed workflow used the following commands. These explanations describe their purpose before showing the commands; this is a record, not an instruction to repeat them.

`git switch` changes the current branch. `-c` is short for `--create`: it creates a new branch from the current commit and switches to it. Without `-c`, Git switches to an existing branch (and may create a tracking branch if a matching remote branch can be inferred). `docs/repository-setup` is a branch name; the slash is a naming convention, not a filesystem folder.

```bash
git switch -c docs/repository-setup
```

`git add` stages the current contents of the named file for the next commit. `git diff --cached` shows the staged changes compared with the last commit. `--cached` is a long option, also called `--staged`. Without it, `git diff` normally shows unstaged changes to tracked files.

```bash
git add README.md
git diff --cached
```

`git commit` records the staged snapshot in local history. `-m`, short for `--message`, supplies the commit message. Without `-m`, Git normally opens an editor for the message. The `docs:` prefix is a human-readable convention, not a Git requirement.

```bash
git commit -m "docs: document repository setup and branch rules"
```

`git push` sends local commits and updates a branch on the remote. `-u` is short for `--set-upstream`: it records a tracking relationship after a successful push (or when already up to date). `origin` is the local nickname configured for the GitHub repository URL. `docs/repository-setup` identifies the branch to push. Without `-u`, an explicit push still works, but does not establish that tracking relationship. Once tracking is configured, plain `git push` normally works for this branch under default Git settings.

```bash
git push -u origin docs/repository-setup
```

On GitHub, created and merged pull request #1 from `docs/repository-setup` into `main`. A pull request proposes changes from one branch into another and provides a place to review them before merging.

`git switch main` returns to the existing local `main` branch. It does not download remote changes. `git pull` fetches remote history and integrates it into the current branch. `--ff-only` means fast-forward only: allow the update only when the local branch can move forward without combining divergent histories. If local and remote history have diverged, integration stops rather than creating a merge commit. Without this option, behavior depends on Git's version and pull configuration. `origin` names the remote and `main` names the remote branch to fetch and integrate. `--ff-only` is a command-line option, not a variable.

```bash
git switch main
git pull --ff-only origin main
```

`git status` reports the current branch and staged, unstaged, and untracked files. It does not change files. The owner confirmed the resulting working tree was clean.

```bash
git status
```

## Documentation policy

Record a setup step as completed only after the owner has executed it and confirmed it finished without issues. Recommendations are not completed work. Add scenario documentation when the owner requests it for a defined use case.

Explain each newly introduced command before asking the owner to execute it. Describe its purpose, each option and argument, the effect of omitting an option, and the expected result using beginner-friendly language.

Each scenario README includes a Mermaid flow diagram near the top, which GitHub renders as a picture.
