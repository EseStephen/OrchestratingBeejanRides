# BeejanRide Data Platform — Orchestration with Apache Airflow

This README covers the orchestration layer added on top of the existing BeejanRide ELT platform (Airbyte + dbt + BigQuery). The goal was simple: make the whole pipeline run itself every day without anyone pressing a button.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Project Structure](#project-structure)
- [How the DAG Works](#how-the-dag-works)
- [Scheduling](#scheduling)
- [Task Dependencies](#task-dependencies)
- [Failure Handling & Retries](#failure-handling--retries)
- [Monitoring & Alerting](#monitoring--alerting)
- [Backfills](#backfills)
- [Idempotency](#idempotency)
- [How to Run Locally](#how-to-run-locally)

---

## Architecture Overview

```
PostgreSQL (Source)
        │
        ▼
    Airbyte  ──────────────────── Orchestrated by Airflow
        │                                    │
        ▼                                    │
  BigQuery (raw dataset)                     │
        │                                    │
        ▼                                    │
      dbt (staging → intermediate → marts)   │
        │                                    │
        ▼                                    │
   dbt Tests                                 │
        │                                    │
        ▼                                    │
  Email Alerts  ◄──────────────────────────── 
```

The complete ELT flow is:

**Airbyte sync** → **Row count validation** → **dbt source freshness check** → **dbt transformations** → **dbt docs generation** → **dbt tests** → **Success/failure email alert**

---

## Project Structure

```
Airflow/
├── dags/
│   └── airbyte_dbt_orchestration/
│       ├── orchestration.py       # Main DAG definition
│       └── callbacks.py           # Email alert callbacks
├── config/
│   └── airflow.cfg                # Airflow configuration
├── docker-compose.yaml            # Docker Compose setup
├── Dockerfile                     # Custom image (Airflow + dbt + Airbyte provider)
├── requirements.txt               # Python dependencies
└── .env                           # Environment variables (not committed)

BeejanRides/
└── BeejanRides/                   # dbt project
    ├── models/
    │   ├── staging/
    │   ├── intermediate/
    │   └── marts/
    ├── tests/
    ├── macros/
    └── dbt_project.yml
```

---

## How the DAG Works

The DAG is named `beejanride_elt`. It runs daily and is broken into three task groups that execute in order.

### Task Group 1 — Ingestion

| Task | What it does |
|---|---|
| `check_airbyte_health` | Pings the Airbyte API health endpoint before doing anything. If Airbyte is down, the pipeline fails fast instead of hanging. |
| `airbyte_sync_bigquery` | Triggers the Airbyte connection that syncs data from PostgreSQL into BigQuery's raw dataset. Times out after 30 minutes. |
| `validate_row_counts` | Queries BigQuery after the sync and raises an error if any raw table comes back empty. This is a lightweight sanity check to confirm data actually landed. |

### Task Group 2 — Transformation

| Task | What it does |
|---|---|
| `dbt_source_freshness` | Checks if the raw data sources are fresh. Won't block the run if slightly stale (a warning is logged instead). |
| `dbt_run_transformations` | Runs all dbt models (staging → intermediate → marts). Passes the logical run date as a variable so incremental models know their window. |
| `dbt_generate_docs` | Generates the dbt documentation site. This is non-critical — a failure here won't block or alert on the pipeline. |

### Task Group 3 — Testing

| Task | What it does |
|---|---|
| `dbt_test` | Runs all dbt tests across staging, intermediate, and marts layers. |

### Start / End

- `start` — an empty marker task that kicks everything off
- `end` — an empty marker task that fires the success email when everything passes

---

## Scheduling

The DAG is scheduled with `@daily` (midnight UTC). In West Africa Time, that's **1:00 AM WAT**

To change the schedule, update the `schedule` parameter in `orchestration.py`:

```python
schedule="0 6 * * *"   # 6:00 AM UTC = 8:00 AM WAT
```

---

## Task Dependencies

The full dependency chain looks like this:

```
start
  └── ingestion
        ├── check_airbyte_health
        │       └── airbyte_sync_bigquery
        │               └── validate_row_counts
  └── transformation
        ├── dbt_source_freshness
        │       └── dbt_run_transformations
        │               └── dbt_generate_docs
  └── testing
        ├── dbt_test
  └── end
```

Each group only starts after the previous group fully succeeds. Within the testing group, both test tasks run at the same time.

---

## Failure Handling & Retries

Every task in the pipeline inherits these defaults from `default_args`:

| Setting | Value | Why |
|---|---|---|
| `retries` | 2 | Most transient failures (network timeouts, brief Airbyte hiccups) clear up on a second or third attempt |
| `retry_delay` | 5 minutes | Gives external services time to recover |
| `retry_exponential_backoff` | True | Retry intervals grow: 5 min → 10 min → 20 min |
| `on_failure_callback` | `on_failure_callback` | Fires an email alert on every task failure |

The `check_airbyte_health` task has only 1 retry (it's a quick ping — if Airbyte is down, retrying many times wastes time).

`dbt_generate_docs` has 0 retries and no failure callback — it's a nice-to-have step and shouldn't wake anyone up if it fails.

---

## Monitoring & Alerting

Alerting is handled in `callbacks.py` using Airflow's built-in email system.

**On any task failure**, `on_failure_callback` sends an HTML email that includes:
- Which DAG and task failed
- The run ID and timestamp
- The error message (first 500 characters)
- A direct link to the task logs in the Airflow UI

**On a successful full pipeline run**, `on_success_callback` fires on the `end` task and sends a clean summary email.

To set the alert email address, go to **Airflow UI → Admin → Variables** and create a variable:

| Key | Value |
|---|---|
| `alert_email` | `your@email.com` |

Multiple addresses are supported, comma-separated.

---

## Backfills

Backfilling is built into the DAG design, not bolted on.

Two key settings make this work:

```python
catchup=True        # Airflow creates a run for every missed day since start_date
max_active_runs=1   # Only one run executes at a time — prevents BigQuery race conditions
```

The `start_date` is set to `2026-04-01`. When the DAG was first enabled, Airflow automatically queued one run per day from April 1st to the present.

To trigger a manual backfill for a specific date range from the CLI:

```bash
airflow dags backfill beejanride_elt \
  --start-date 2026-04-01 \
  --end-date 2026-04-30
```

Each backfill run is independent and safe to re-run.

---

## Idempotency

The pipeline is designed so that running it multiple times for the same date produces the same result — no duplicates, no corruption.

Here's how each layer handles this:

**Airbyte sync** — Airbyte handles deduplication at the connector level. Re-triggering the same sync overwrites existing rows using the connection's sync mode.

**Row count validation** — The `validate_row_counts` task checks that data actually landed before dbt runs. If the sync silently produced nothing, the pipeline stops here instead of running dbt on an empty dataset.

**dbt transformations** — dbt models use `CREATE OR REPLACE` semantics by default. Re-running `dbt run` for the same date rewrites the output tables cleanly. The `run_date` variable is passed to every run so incremental models know exactly which date window to process:

```bash
dbt run --vars '{"run_date": "{{ ds }}"}'
```

**max_active_runs=1** — Only one DAG run executes at any point, preventing two runs from writing to BigQuery at the same time.

**depends_on_past=False** — Each daily run is completely independent. A failure on Monday doesn't block Tuesday's run.

---

## How to Run Locally

### Prerequisites

- Docker and Docker Compose installed
- A Google Cloud service account JSON key with BigQuery access
- An Airbyte instance running and accessible

### Steps

1. Clone the repository and navigate to the `Airflow/` folder.

2. Copy the environment file and fill in your values:
   ```bash
   cp .env.example .env
   ```

3. Place your BigQuery service account JSON at:
   ```
   BeejanRides/BeejanRides/beejanride-47eac0bd8ea1.json
   ```

4. Build and start the stack:
   ```bash
   docker compose up --build
   ```

5. Open the Airflow UI at `http://localhost:8080` (default credentials: `airflow` / `airflow`).

6. Add the Airbyte connection under **Admin → Connections**:
   - Connection ID: `airbyte_conn`
   - Host: your Airbyte URL

7. Add the alert email under **Admin → Variables**:
   - Key: `alert_email`
   - Value: `your@email.com`

8. Enable the `beejanride_elt` DAG. Airflow will automatically start backfilling from April 1, 2026.

### Dependencies

The custom Docker image extends `apache/airflow:3.1.8` and installs:

```
apache-airflow-providers-airbyte
dbt-bigquery
dbt-core
```