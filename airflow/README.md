# Airflow setup

A shared Airflow 3.3.1 environment, run with Docker Compose, that orchestrates the pipelines under `projects/`. It's a local, non-production setup.

> Only what exists in the code is described here. Anything not built yet is marked **TODO**.

## What's in this folder

| File / folder | Purpose |
|---|---|
| `Dockerfile` | Custom image: `apache/airflow:3.3.1` plus dbt 2.0.12 and each project's Python requirements |
| `docker-compose.yaml` | Services, environment variables and volume mounts |
| `.env` | Local secrets and settings (git-ignored, see below) |
| `config/airflow.cfg` | Airflow config, mounted at `/opt/airflow/config/airflow.cfg` |
| `dags/` | Airflow's base DAG folder. Project DAGs are mounted into it (see below) |
| `logs/` | Task and DAG processor logs (git-ignored) |
| `plugins/` | Empty, for future Airflow plugins |

## Design choices

1. **LocalExecutor, not CeleryExecutor.** This isn't a production workload, so there's no Redis or Celery worker. The Redis and Flower services are commented out in the compose file.
2. **Custom image with dbt.** The `Dockerfile` installs dbt with the official install script and pins it to **2.0.12**, the same version used on the Mac.
3. **Build context is the repo root (`..`), not `airflow/`.** This lets the Dockerfile copy `projects/<project>/requirements.txt`, so each project's Python dependencies get installed into the image. The repo-root `.dockerignore` keeps data, virtual environments, raw files and dbt build output out of the build context. That keeps builds fast and stops data from ending up in the image by accident.
4. **Project DAGs live with their project.** A project's DAG files stay in `projects/<project>/dags/` and are mounted into Airflow's DAG folder:
   ```yaml
   - ${AIRFLOW_PROJ_DIR:-.}/dags:/opt/airflow/dags                                  # base DAG folder (airflow/dags)
   - ../projects/hn_trends_explorer/dags:/opt/airflow/dags/hn_trends_explorer        # project DAGs
   ```
   `${AIRFLOW_PROJ_DIR:-.}` falls back to `.`, which Compose resolves against this folder.

   `airflow/dags/` itself only holds a `.gitkeep`. Inside the container, `/opt/airflow/dags/hn_trends_explorer/` is filled by the second mount.

   > **Note:** put HN Pulse DAG files in `projects/hn_trends_explorer/dags/`, not in `airflow/dags/`. If you ever create `airflow/dags/hn_trends_explorer/` on your Mac, the mount hides its contents from Airflow. Docker may also create that folder, empty, as the mount point when the containers start. That's harmless.

## Mounts and environment

| Host path | Container path | Why |
|---|---|---|
| `../projects` | `/opt/airflow/projects` | Project code. It's on `PYTHONPATH`, so DAGs can `import hn_trends_explorer...` |
| `../data` | `/opt/airflow/data` | DuckDB files, shared with your Mac |
| `../projects/hn_trends_explorer/dags` | `/opt/airflow/dags/hn_trends_explorer` | HN Pulse DAG files |
| `./logs`, `./config`, `./plugins` | `/opt/airflow/...` | Standard Airflow folders |

Environment variables set for every Airflow service:

| Variable | Value | Used by |
|---|---|---|
| `PYTHONPATH` | `/opt/airflow/projects` | DAG imports of project code |
| `DATA_DIR` | `/opt/airflow/data` | `bronze_load.py` and the dbt profile, so both use the same DuckDB file |
| `AIRFLOW__CORE__EXECUTOR` | `LocalExecutor` | |
| `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION` | `true` | New DAGs must be unpaused in the UI |
| `AIRFLOW__CORE__LOAD_EXAMPLES` | `true` | Airflow's example DAGs also show up in the UI. Set to `false` to hide them. |

## The `.env` file

`airflow/.env` is git-ignored, so create it yourself. It needs:

| Key | What it's for |
|---|---|
| `AIRFLOW_UID` | Your user id (`id -u`), so files the containers write to mounted folders are owned by you |
| `FERNET_KEY` | Lets Airflow encrypt credentials (e.g. connection passwords) stored in its Postgres metadata database |

The web UI admin user defaults to `airflow` / `airflow`. Override it with `_AIRFLOW_WWW_USER_USERNAME` and `_AIRFLOW_WWW_USER_PASSWORD`.

## Running it

From this folder:

```bash
docker compose build      # build the custom image (needed after Dockerfile or requirements changes)
docker compose up -d      # start all services in the background
docker compose down       # stop and remove the containers
```

The UI runs at **http://localhost:8080**.

## DAGs

| DAG | Project | Schedule | Docs |
|---|---|---|---|
| `populate_hn_trends` | hn_trends_explorer | Daily at 07:00 **UTC** | [Orchestration section](../projects/hn_trends_explorer/README.md#4-orchestration-airflow) |

## Failure email alerts

The `populate_hn_trends` DAG sends one email per failed run using `SmtpNotifier` from the `apache-airflow-providers-smtp` package. That package (3.0.3) already ships in the base image, so nothing extra is installed.

To make the emails actually send:

1. In the Airflow UI, go to **Admin → Connections** and create a connection with id **`smtp_default`**, type **SMTP**. Fill in the host, port, login, password and **From email**. The notifier doesn't set a sender itself, so it needs this.
2. Replace the placeholder `ALERT_EMAIL` in `projects/hn_trends_explorer/dags/hn_trends_dag.py` with a real address.

Store the SMTP password in the connection, never in the DAG file.

## Known issues and TODOs

- **TODO:** the alert address in the DAG is still a placeholder, and the `smtp_default` connection must be created by hand.
- `.dockerignore` has a typo: `**/hn_trends/dbt_paackages`. This means `dbt_packages/` isn't excluded from the build context. It doesn't break anything, but it makes the context larger.
- Slack alerts: **TODO**.
