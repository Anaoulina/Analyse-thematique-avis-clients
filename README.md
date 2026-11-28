# Customer Reviews – Thematic Analysis

## 1. Project Overview

This project aims to build a Big Data pipeline for customer reviews analysis using the Amazon Reviews 2023 dataset (Electronics category).

The project covers:
- Data ingestion and streaming.
- Distributed data processing.
- Data cleaning and transformation.
- Sentiment analysis.
- Topic modeling.
- Data visualization and reporting.

## 2. Git Branching Strategy


### Main branches

| Branch | Purpose |
|---|---|
| `main` | Stable and validated version of the project |
| `dev` | Integration branch for all new features |
| `feature/*` | Individual branches for developing specific features |
| `fix/*` | Branches for bug fixes |

**Important rules:**
- Never work directly on `main`.
- Never push directly to `dev`.
- Each team member must create a separate branch for their task.
- All feature branches must be merged into `dev` through Pull Requests.
- Only tested and validated versions of `dev` can be merged into `main`.

## 3. Getting Started

### Step 1: Clone the repository

```bash
git clone https://github.com/Anaoulina/Analyse-thematique-avis-clients.git
cd Analyse-thematique-avis-clients
```

### Step 2: Get the latest development version

```bash
git switch dev
git pull origin dev
```

### Step 3: Create your feature branch

Each member must create a branch dedicated to their task.

Example:

```bash
git switch -c feature/sentiment-analysis
```

Use clear branch names:
- `feature/data-ingestion`
- `feature/data-cleaning`
- `feature/sentiment-analysis`
- `feature/topic-modeling`
- `feature/dashboard`
- `fix/kafka-consumer`

## 4. Working on Your Feature

Once your branch is created:

1. Implement your assigned task.
2. Test your code locally.
3. Check the files you modified:

```bash
git status
```

4. Add your changes:

```bash
git add .
```

5. Commit your changes:

```bash
git commit -m "feat: add sentiment analysis module"
```

6. Push your branch:

```bash
git push -u origin feature/sentiment-analysis
```

Replace the branch name with your own.

## 5. Creating a Pull Request

After pushing your branch:

1. Open the repository on GitHub.
2. Click **Compare & Pull Request**.
3. Select the correct branches:

| Field | Branch |
|---|---|
| Base | `dev` |
| Compare | Your feature branch |

4. Add a clear title and description.
5. Assign reviewers from the team.
6. Wait for review and approval.
7. Merge the Pull Request into `dev` once approved.

**Do not create feature Pull Requests directly into `main`.**

## 6. Keeping Your Branch Updated

Before starting new work, always update your local `dev` branch:

```bash
git switch dev
git pull origin dev
```

If you are already working on a feature branch and want to integrate the latest development changes:

```bash
git switch feature/your-feature
git merge dev
```

Resolve any conflicts, test your code, and push the updated feature branch.

## 7. Commit Message Convention

Use clear and consistent commit messages:

| Prefix | Usage | Example |
|---|---|---|
| `feat:` | New feature | `feat: implement review ingestion` |
| `fix:` | Bug fix | `fix: handle Kafka connection errors` |
| `docs:` | Documentation | `docs: update project README` |
| `refactor:` | Code improvement | `refactor: improve data processing` |
| `test:` | Tests | `test: add consumer unit tests` |
| `chore:` | Configuration or maintenance | `chore: update Docker configuration` |

## 8. Project Configuration and Security

- Never commit `.env` files or passwords.
- Keep sensitive credentials out of the repository.
- Use `.env.example` to share required environment variable names with the team.
- Make sure `.gitignore` excludes `.env`, virtual environments, and temporary files.
- Do not delete Docker volumes without team approval, as they may contain project data.

## 9. Releasing a Stable Version

When the development work is complete:

1. Test the complete application on `dev`.
2. Review the integrated code.
3. Create a Pull Request from `dev` into `main`.
4. Review and approve the Pull Request.
5. Merge only after validation.


---

*Customer Reviews – Thematic Analysis | Big Data Project*
