# data_proc

A personal data engineering repo. Each project under `projects/` is a self-contained pipeline, and one shared Airflow setup (in `airflow/`) runs their DAGs in Docker.

> Only what exists in the code is described here. Anything not built yet is marked **TODO**.

## Projects

| Project | What it does | Status |
|---|---|---|
| [HN Pulse (`hn_trends_explorer`)](projects/hn_trends_explorer/README.md) | Pulls Hacker News stories and comments for recent days from the HN Algolia API, loads them into DuckDB, and builds silver and gold layers with dbt to power a trends dashboard. Orchestrated daily by Airflow. | Pipeline and DAG built. Dashboard is **TODO**. |

## How the pieces fit

```
                 ┌──────────────────── Airflow (Docker, airflow/) ────────────────────┐
                 │  DAG: populate_hn_trends  (projects/hn_trends_explorer/dags/)      │
                 │                                                                    │
HN Algolia API ──┼─▶ raw JSON files ──▶ DuckDB bronze ──▶ dbt silver ──▶ dbt gold ───┼─▶ dashboard (TODO)
                 │   (local disk)       data/hn_trends.duckdb                         │
                 └────────────────────────────────────────────────────────────────────┘
```

- **Project code** (`projects/`) is mounted into the Airflow containers at `/opt/airflow/projects` and is on `PYTHONPATH`, so DAGs import it as `hn_trends_explorer.<module>`.
- **Each project keeps its own DAGs** in `projects/<project>/dags/`. The compose file mounts that folder into Airflow's DAG folder. See [airflow/README.md](airflow/README.md).
- **Data** (`data/`) holds the DuckDB files. It's shared between your machine and the containers, and git-ignored.

## Repository layout

```
data_proc/
├── README.md               # this file
├── CLAUDE.md               # project instructions and version pins
├── .dockerignore           # limits what the Docker build can see (build context is the repo root)
├── .gitignore
├── airflow/                # shared Airflow setup: Dockerfile, docker-compose, config
├── data/                   # DuckDB database files (git-ignored)
└── projects/
    └── hn_trends_explorer/ # HN Pulse: data acquisition, bronze load, dbt project, DAGs
```

## Tech stack and versions

Keep these in sync between your Mac and Docker (from `CLAUDE.md`):

| Tool | Version |
|---|---|
| Python | 3.13 |
| Airflow | 3.3.1 (`apache/airflow:3.3.1` base image) |
| dbt | 2.0.12 (Mac and Docker) |
| DuckDB | v1.5.4, bundled with dbt. Python package pinned to `duckdb==1.5.4`. |
| Package manager | `uv` (don't use `pip` directly for local environments) |

## Getting started

1. **Install `uv`** and set up a project's virtual environment. See that project's README, e.g. [hn_trends_explorer](projects/hn_trends_explorer/README.md#local-setup).
2. **Start Airflow** from the `airflow/` folder:
   ```bash
   cd airflow
   docker compose build
   docker compose up -d
   ```
   The UI runs at http://localhost:8080. Full setup, including the `.env` file and email alerts, is in [airflow/README.md](airflow/README.md).
3. **Unpause the DAG** in the UI. New DAGs start paused.

## Adding a new project

1. Create `projects/<new_project>/` with its own `requirements.txt` and `dags/` folder.
2. In `airflow/Dockerfile`, copy and install the new `requirements.txt`. Then rebuild the image.
3. In `airflow/docker-compose.yaml`, add a mount: `../projects/<new_project>/dags:/opt/airflow/dags/<new_project>`.
4. Import project code in DAGs as `from <new_project>.<module> import ...`.
