# DE-Technical-Use-Case

A collection of data engineering, data architecture, AI engineering, and solution architecture scenarios. Each scenario will live in its own subfolder within this single Git repository.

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

## Documentation policy

Record a setup step as completed only after the owner has executed it and confirmed it finished without issues. Recommendations are not completed work. Add scenario documentation when the owner requests it for a defined use case.
