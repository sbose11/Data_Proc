# Hacker News Trends Explorer

Pulls Hacker News stories and comments from the HN Algolia API, saves the raw JSON locally, loads it into a DuckDB **bronze** table, and uses dbt to build **silver** tables and **gold** marts for a trends dashboard.

> Only what exists in the code is described here. Anything not built yet is marked **TODO**.

## Overview

```
HN Algolia API
     |  data_acquisition/hist_data_pull.py
     v
Local JSON files   data_acquisition/raw_data/<YYYY-MM-DD>/{story,comment}/
     |  data_load/bronze_load.py
     v
DuckDB   bronze.raw_data
     |  dbt project: hn_trends/
     v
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
| Dashboard | TODO |
| Airflow orchestration | TODO. Container setup lives in the repo-root `airflow/` folder, but no DAGs are written yet (`airflow/dags/` only has a `.gitkeep`). |
| Raw files in cloud storage | TODO (files are saved locally for now) |

## Folder structure

```
hn_trends_explorer/
├── README.md
├── requirements.txt
├── data_acquisition/
│   ├── hist_data_pull.py        # pulls stories and comments from the API
│   └── raw_data/                # output: one folder per date (git-ignored)
├── data_load/
│   ├── bronze_load.py           # loads a range of dates of raw JSON into DuckDB
│   ├── bronze_ddl.sql           # creates schema bronze and table bronze.raw_data
│   ├── bronze_cleanup_dml.sql   # deletes existing rows for a date
│   └── bronze_dml.sql           # inserts one row per JSON file
├── hn_trends/                   # dbt project (silver models, gold marts, seeds, tests)
├── dags/                        # empty. TODO: Airflow DAGs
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
2. Create a virtual environment with Python 3.13:
   ```bash
   uv venv --python 3.13
   ```
   TODO: confirm this matches the container's Python version. CLAUDE.md lists 3.13, but no Dockerfile is in this folder.
3. Activate it:
   ```bash
   source .venv/bin/activate
   ```
4. Install the Python dependencies:
   ```bash
   uv pip install -r requirements.txt
   ```

5. dbt is installed in the container using the curl. Version pinned to 2.0.12

6. To initialize dbt folder structure for our project in the project, run 
   ```bash
   dbt init --skip-profile-setup
   ```
7. Write own profile file at the projects/hn_trend_explorer_root so that it can be seen by airflow as well. 

`requirements.txt` contains `requests` and `duckdb` (pinned to `1.5.4`, the same version as dbt uses). It does **not** include dbt. 

The dbt package `dbt_utils` (used by the gold data tests) is declared in `hn_trends/packages.yml`. Install it once with `dbt deps` from `hn_trends/`.

## How it works

### 1. Pull from the API: `data_acquisition/hist_data_pull.py`

- Calls the HN Algolia API (`search_by_date` for stories, `items/<story_id>` for each story's comment tree).
- The pull is driven by an **execution date** and `delta_days`, both set in `main()`. `DataLoad(exec_dt)` takes the execution date, and the script pulls `delta_days` days counting back from it, including the execution date itself (UTC days). Currently `exec_dt = 2026-12-09` and `delta_days = 2`, which pulls 2026-12-09 and 2026-12-08. The value must be **less than 7**. Otherwise the script logs an error and raises a `RuntimeError`. TODO: make both values a command-line argument or Airflow parameter.
- The API returns at most 1000 stories per request, so the script pages through a day by moving the timestamp filter back.
- Calls to the comments endpoint are throttled to one every 0.5 seconds.
- Requests go through one `requests.Session`, which reuses connections. A retry policy is mounted on it: up to 4 retries with exponential backoff (`backoff_factor=1`) on GET requests that get a 429, 500, 502, 503 or 504, or that time out. Timeouts are 5 seconds to connect and 30 seconds to read. The session is closed when the script finishes (`DataLoad` is a context manager).
- Failure handling:
  - If a **story** page still fails after all retries, the run stops with a `RuntimeError`.
  - If a **comment tree** fails after all retries, the error is logged and the story id is recorded per day in memory (`DataLoad.get_failed_comments`). The list is printed in the log after each day. It is not saved to disk. TODO: add a way to re-pull these stories.
  - If a day has no stories, the script logs "No stories were posted for -> <day>" and moves on.
- Output goes to `data_acquisition/raw_data/<YYYY-MM-DD>/`:
  - `story/<story_id>_<created_ts>.json`: one file per page of story results.
  - `comment/<story_id>_<created_ts>.json`: comment trees for up to 250 stories per file.
- Re-running a date deletes that date's folder first, then recreates it.

```bash
python data_acquisition/hist_data_pull.py
```

### 2. Load into bronze: `data_load/bronze_load.py`

`LoadBronzeData(start_dt, tdelta)` takes an execution date and a number of days, and builds the list of dates the same way the pull does (`start_dt` and the `tdelta - 1` days before it). For **each date** it:

1. Checks that `raw_data/<date>/` exists. If it does not, the script logs a message and raises a `RuntimeError`, which stops the whole run.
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
| `loaded_by_dag` | No. TODO: will be set once Airflow is in place |
| `dag_task_name` | No. TODO: same as above |

Where the DuckDB file lives: `hn_trends.duckdb` inside the folder given by the `DATA_DIR` environment variable. If `DATA_DIR` is not set, the loader uses `data/` at the repository root. The dbt profile (`hn_trends/profiles.yml`) uses the same `DATA_DIR` variable, and falls back to `../../../data`, which is the same folder when dbt is run from `hn_trends/`.

The execution date and number of days are currently hard-coded in `main()` of `bronze_load.py` (`2026-12-09` and `2`), matching the pull script. They have to be changed in both files together. TODO: take them from one place (command-line arguments or Airflow).

```bash
python data_load/bronze_load.py
```

### 3. Transform with dbt: `hn_trends/`

Builds `silver._stg_hn_stories` and `silver._stg_hn_comments` from `bronze.raw_data`, then five gold marts from the silver tables, and runs data tests and schema drift checks. See [hn_trends/README.md](hn_trends/README.md) for models, tests, drift checks and design decisions.

From `hn_trends/`:

```bash
dbt deps                                  # first time only: installs dbt_utils
dbt seed                                  # expected-key tables and the tech_keywords list
dbt build --vars '{start_date: "YYYY-MM-DD", end_date: "YYYY-MM-DD"}'
```

The silver models only read the `start_date` to `end_date` range on incremental runs, so pass the dates you just loaded into bronze.

### 4. Orchestration

TODO: the plan (in CLAUDE.md) is to run the whole flow from Airflow. No DAGs exist yet.

## Known issues and TODOs

- The execution date and `delta_days` are hard-coded in both Python scripts and must be kept in sync by hand.
- The pull script keeps failed comment pulls in memory only, so they are lost when the script ends.
- Gold marts use the `front_page` tag, which reflects when a story was last pulled, not whether it ever reached the front page. See the gold notes in [hn_trends/README.md](hn_trends/README.md#known-issues-and-todos).
- Silver and gold windows (7 to 90 days) only fill out as daily history accumulates in bronze.
- The dashboard, Airflow DAGs and cloud storage for raw files are not built.

## Versions

Per CLAUDE.md, keep these in sync:

- dbt 2.0.12 (Mac and Docker)
- DuckDB 1.5.4 (bundled with dbt) and Python `duckdb==1.5.4`
- Python 3.13
