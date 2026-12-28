# HN Pulse (Hacker News Trends Explorer)

Pulls Hacker News stories and comments from the HN Algolia API, saves the raw JSON locally, loads it into a DuckDB **bronze** table, and uses dbt to build **silver** tables and **gold** marts for a trends dashboard. Airflow runs the whole flow once a day.

> Only what exists in the code is described here. Anything not built yet is marked **TODO**.

## Overview

```
HN Algolia API
     |  data_acquisition/hist_data_pull.py     (Airflow task: fetch_hacker_news_raw_files)
     v
Local JSON files   data_acquisition/raw_data/<YYYY-MM-DD>/{story,comment}/
     |  data_load/bronze_load.py               (Airflow task: load_bronze_tables)
     v
DuckDB   bronze.raw_data
     |  dbt project: hn_trends/                (Airflow tasks: dbt_pkgs_sync,
     v                                          schema_drift_checks, dbt_build_models)
silver._stg_hn_stories, silver._stg_hn_comments
     |
     v
gold marts: mart_daily_summary, mart_domain_stats, mart_story_posting_stats,
            mart_top_stories, mart_topic_trends
     |
     v
dashboard (TODO: not built)
```

| Step | Status |
|---|---|
| API pull to local JSON | Built (`data_acquisition/hist_data_pull.py`) |
| Bronze load into DuckDB | Built (`data_load/bronze_load.py`) |
| Silver models and schema drift tests (dbt) | Built, see [hn_trends/README.md](hn_trends/README.md) |
| Gold marts and their data tests (dbt) | Built, see [hn_trends/README.md](hn_trends/README.md#gold-layer) |
| Airflow orchestration | Built (`dags/hn_trends_dag.py`), see [Orchestration](#4-orchestration-airflow) |
| Failure email alerts | Built. Needs an SMTP connection and a real address before emails send (see [airflow/README.md](../../airflow/README.md#failure-email-alerts)) |
| Dashboard | TODO |
| Raw files in cloud storage | TODO (files are saved locally for now) |

## Folder structure

```
hn_trends_explorer/
├── README.md
├── requirements.txt
├── dags/
│   └── hn_trends_dag.py         # Airflow DAG: populate_hn_trends
├── data_acquisition/
│   ├── hist_data_pull.py        # pulls stories and comments from the API
│   └── raw_data/                # output: one folder per date (git-ignored)
├── data_load/
│   ├── bronze_load.py           # loads a range of dates of raw JSON into DuckDB
│   ├── bronze_ddl.sql           # creates schema bronze and table bronze.raw_data
│   ├── bronze_cleanup_dml.sql   # deletes existing rows for a date
│   └── bronze_dml.sql           # inserts one row per JSON file
├── hn_trends/                   # dbt project (silver models, gold marts, seeds, tests, profiles.yml)
└── archive/                     # earlier versions of the pull script (v1, v2), git-ignored
```

`CLAUDE.md` (project instructions) is at the repository root, not in this folder.

## Prerequisites

This project uses `uv` as its package manager. To install it:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

By default, `uv` is installed at `~/.local/bin/uv`.

## Local setup

1. Go to the project directory:
   ```bash
   cd projects/hn_trends_explorer
   ```
2. Create a virtual environment with Python 3.13, the same version the Airflow image uses:
   ```bash
   uv venv --python 3.13
   ```
3. Activate it:
   ```bash
   source .venv/bin/activate
   ```
4. Install the Python dependencies:
   ```bash
   uv pip install -r requirements.txt
   ```
5. Install dbt 2.0.12 on your Mac. In Docker, the Airflow image installs it with the official install script and pins the same version (see `airflow/Dockerfile`).
6. The dbt project was created with `dbt init --skip-profile-setup`. Its profile is in `hn_trends/profiles.yml`, not `~/.dbt/`, so Airflow can use the same file.

`requirements.txt` contains `requests` and `duckdb` (pinned to `1.5.4`, the same version dbt uses). It does **not** include dbt.

The dbt package `dbt_utils` (used by the gold data tests) is declared in `hn_trends/packages.yml`. Install it once with `dbt deps` from `hn_trends/`. The Airflow DAG also runs `dbt deps` automatically when `dbt_packages/` is missing.

## How it works

### 1. Pull from the API: `data_acquisition/hist_data_pull.py`

Entry point: **`initiate_pull(execution_dt, lookback_window)`**

- `execution_dt` is a `YYYY-MM-DD` string. `lookback_window` is the number of UTC days to pull, counting back from and including `execution_dt`. For example, `("2026-12-20", 3)` pulls Dec 20, 19 and 18.
- `lookback_window` must be **less than 7**. Otherwise the function logs an error and raises a `RuntimeError`.
- Calls the HN Algolia API (`search_by_date` for stories, `items/<story_id>` for each story's comment tree).
- The API returns at most 1000 stories per request, so the script pages through a day by moving the timestamp filter back.
- Calls to the comments endpoint are throttled to one every 0.5 seconds.
- Requests go through one `requests.Session`, which reuses connections. A retry policy is mounted on it: up to 4 retries with exponential backoff (`backoff_factor=1`) on GET requests that get a 429, 500, 502, 503 or 504, or that time out. Timeouts are 5 seconds to connect and 30 seconds to read. The session is closed when the function finishes (`DataLoad` is a context manager).
- Failure handling:
  - If a **story** page still fails after all retries, the run stops with a `RuntimeError`.
  - If a **comment tree** fails after all retries, the error is logged and the story id is recorded per day in memory (`DataLoad.get_failed_comments`). The list is printed in the log after each day. It isn't saved to disk, and the task still **succeeds**. TODO: add a way to re-pull these stories.
  - If a day has no stories, the script logs "No stories were posted for -> <day>" and moves on.
- Output goes to `data_acquisition/raw_data/<YYYY-MM-DD>/`:
  - `story/<story_id>_<created_ts>.json`: one file per page of story results.
  - `comment/<story_id>_<created_ts>.json`: comment trees for up to 250 stories per file.
- Re-running a date deletes that date's folder first, then recreates it.

To run it outside Airflow, from the `projects/` folder with the virtual environment active:

```bash
cd projects
python hn_trends_explorer/data_acquisition/hist_data_pull.py --exec-date 2026-12-20 --lookback-days 2
# or, calling the function directly:
python -c "from hn_trends_explorer.data_acquisition.hist_data_pull import initiate_pull; initiate_pull('2026-12-20', 2)"
```

Both CLI arguments are required; with none, the script prints its usage and exits. Logging is set up only in `main()` (the CLI path); under Airflow, Airflow's own logging is used.

### 2. Load into bronze: `data_load/bronze_load.py`

Entry point: **`loader(execution_dt, lookback_window, dag_id=None, task_id=None)`**. It takes the same date arguments as the pull and builds the same list of dates. `dag_id` and `task_id` are optional: the Airflow DAG passes its own ids, and they are stored on every inserted row (see the columns table below). For **each date** it:

1. Checks that `raw_data/<date>/` exists. If it doesn't, the function logs a message and raises a `RuntimeError`, which stops the whole run.
2. Creates schema `bronze` and table `bronze.raw_data` if they don't exist (`bronze_ddl.sql`).
3. Deletes existing rows for that date (`bronze_cleanup_dml.sql`).
4. Inserts one row per JSON file found under `raw_data/<date>/` (`bronze_dml.sql`). The row's type is `story` or `comment`, taken from the file path.
5. Prints the row count of `bronze.raw_data`.

Errors inside steps 2 to 4 (for example a bad file) are caught and logged, and the run continues. Only a missing date folder stops it.

`bronze.raw_data` columns:

| Column | Filled by the load? |
|---|---|
| `dt` | Yes, the processing date |
| `type` | Yes, `story` or `comment` |
| `raw_payload` | Yes, the full JSON file as `json` |
| `src_file` | Yes, the source file path |
| `loaded_at` | Yes, `current_timestamp` |
| `loaded_by_dag` | Yes, the Airflow `dag_id` (`populate_hn_trends`). `NULL` for manual runs |
| `dag_task_name` | Yes, the Airflow `task_id` (`load_bronze_tables`). `NULL` for manual runs |

Rows loaded before this change have `NULL` in both columns until their date is loaded again.

Where the DuckDB file lives: `hn_trends.duckdb` inside the folder given by the `DATA_DIR` environment variable. If `DATA_DIR` isn't set, the loader uses `data/` at the repository root. The dbt profile (`hn_trends/profiles.yml`) uses the same `DATA_DIR` variable and falls back to `../../../data`, which is the same folder when dbt is run from `hn_trends/`. In Docker, `DATA_DIR` is `/opt/airflow/data`, which is mounted from the repo-root `data/` folder.

To run it outside Airflow (from `projects/`):

```bash
python hn_trends_explorer/data_load/bronze_load.py --exec-date 2026-12-20 --lookback-days 2
# or, calling the function directly:
python -c "from hn_trends_explorer.data_load.bronze_load import loader; loader('2026-12-20', 2)"
```

Manual runs leave `loaded_by_dag` and `dag_task_name` as `NULL`.

### 3. Transform with dbt: `hn_trends/`

Builds `silver._stg_hn_stories` and `silver._stg_hn_comments` from `bronze.raw_data`, then five gold marts from the silver tables, and runs data tests and schema drift checks. See [hn_trends/README.md](hn_trends/README.md) for models, tests, drift checks and design decisions.

From `hn_trends/`:

```bash
dbt deps --profiles-dir .                 # first time only: installs dbt_utils
dbt build --full-refresh --select tag:schema_drift --profiles-dir . \
          --vars '{start_date: "YYYY-MM-DD", end_date: "YYYY-MM-DD"}'    # seeds + schema drift tests
dbt build --exclude tag:schema_drift --profiles-dir . \
          --vars '{start_date: "YYYY-MM-DD", end_date: "YYYY-MM-DD"}'    # silver + gold models and tests
```

The silver models only read the `start_date` to `end_date` range (inclusive) on incremental runs, so pass the dates you just loaded into bronze, with `start_date` as the **earlier** date.

### 4. Orchestration: Airflow

DAG **`populate_hn_trends`** in [dags/hn_trends_dag.py](dags/hn_trends_dag.py). It runs in the shared Airflow setup described in [airflow/README.md](../../airflow/README.md).

**Tasks** (they run in this order):

| Task id | Operator | What it does |
|---|---|---|
| `fetch_hacker_news_raw_files` | `PythonOperator` | Calls `initiate_pull` |
| `load_bronze_tables` | `PythonOperator` | Calls `loader`, passing `{{ dag.dag_id }}` and `{{ task.task_id }}` so each bronze row records which DAG and task loaded it |
| `dbt_pkgs_sync` | `BashOperator` | Runs `dbt deps` only if `hn_trends/dbt_packages/` is missing or empty, otherwise skips |
| `schema_drift_checks` | `BashOperator` | `dbt build --full-refresh --select tag:schema_drift` (seeds + drift tests). Has `retries = 0`, because a drift failure is a data problem and retrying won't fix it |
| `dbt_build_models` | `BashOperator` | `dbt build --exclude tag:schema_drift` (silver + gold models and their tests) |

All dbt commands run from `hn_trends/` with `--profiles-dir` set to that folder.

**Schedule and dates**

- Runs daily at **07:00 UTC** (`0 7 * * *`), with `catchup=False` and `max_active_runs=1` so two runs never write to DuckDB at the same time.
- **Run date** = `params.custom_date` if given, otherwise `ds - 1`. In Airflow 3, `ds` is the day the run fires, so `ds - 1` is the last *complete* UTC day.
- The pull and the bronze load cover the run date and the `lk_bk_window - 1` days before it. dbt gets the same range as `--vars '{start_date: <run date - (lk_bk_window - 1)>, end_date: <run date>}'`. For example, the Dec 21 run with the default window of 3 covers **Dec 18–20** in all three steps.

**Params** (shown in the "Trigger DAG" form):

| Param | Default | Rules | Use |
|---|---|---|---|
| `custom_date` | none | `YYYY-MM-DD` date picker, optional | Backfill or re-run a specific day |
| `lk_bk_window` | `3` | Integer, 1 to 6 | Number of days to pull, load and build |

Templates render params as strings, so the DAG wraps both Python callables in small helpers (`_pull_raw_data`, `_load_bronze`) that convert `lk_bk_window` to `int`.

**Retries and timeouts**

| Setting | Value |
|---|---|
| `retries` / `retry_delay` (every task) | 2 / 5 minutes (`schema_drift_checks`: 0 retries) |
| `execution_timeout` (every task) | 1 hour per attempt |
| `dagrun_timeout` | 3 hours 30 minutes for the whole run |

Both Python steps can be re-run safely: the pull rebuilds each day's folder, and the bronze load deletes that day's rows before inserting.

**Failure alerts**

A DAG-level `on_failure_callback` (`SmtpNotifier`) sends one email per failed run. That covers a task failing after all its retries, and the run hitting `dagrun_timeout`. The address in `ALERT_EMAIL` is a **placeholder**. Setup steps are in [airflow/README.md](../../airflow/README.md#failure-email-alerts).

## Known issues and TODOs

- The alert email address is a placeholder, and the `smtp_default` connection must be created before emails send.
- Failed comment pulls are kept in memory only, and the task still succeeds. Failure alerts won't report them.
- An interrupted pull can leave a date folder with an empty `story/` folder behind.
- `bronze.raw_data` records the DAG and task that loaded a row, but not the run (`run_id`), so two runs that load the same date can't be told apart.
- Silver and gold windows (7 to 90 days) only fill out as daily history accumulates in bronze.
- The dashboard and cloud storage for raw files are not built. Slack alerts are not built.

## Versions

Per CLAUDE.md, keep these in sync:

- dbt 2.0.12 (Mac and Docker)
- DuckDB 1.5.4 (bundled with dbt) and Python `duckdb==1.5.4`
- Python 3.13
- Airflow 3.3.1
