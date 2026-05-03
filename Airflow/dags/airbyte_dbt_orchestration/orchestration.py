from __future__ import annotations

import logging
from datetime import timedelta

from airflow.sdk import DAG
from airflow.operators.empty import EmptyOperator
from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
from pendulum import datetime

from airbyte_dbt_orchestration.callbacks import on_failure_callback, on_success_callback

log = logging.getLogger(__name__)


DBT_PROJECT_DIR  = "/opt/dbt"
DBT_PROFILES_DIR = "/opt/dbt"

# Airflow Connection ID pointing to your Airbyte instance (set in UI or env)
AIRBYTE_CONN_ID = "airbyte_conn"

# UUID of the Airbyte connection (Postgres → BigQuery)
AIRBYTE_CONNECTION_ID = "b9388109-7b74-47f9-9871-8a59d2ad7c8f"

# BigQuery raw dataset to sanity-check after sync
BQ_RAW_DATASET  = "raw"
BQ_PROJECT      = "beejanride"

default_args = {
    "owner":              "Eseosa Isidahomhen",
    "depends_on_past":    False,           # each daily run is independent
    "retries":            2,
    "retry_delay":        timedelta(minutes=5),
    "retry_exponential_backoff": True,     # 5 min → 10 min → 20 min
    "on_failure_callback": on_failure_callback,
    "email_on_failure":   False,           # handled inside on_failure_callback
    "email_on_retry":     False,
}

# Helpers used in PythonOperator tasks

def _validate_row_counts(**context) -> None:
    """
    Lightweight post-sync sanity check.
    Queries BigQuery and raises if any raw table is empty.
    Keeps ingestion idempotent – we only proceed if data landed.
    """
    from google.cloud import bigquery
    from google.oauth2 import service_account

    client = bigquery.Client(
    project=BQ_PROJECT,
    credentials=service_account.Credentials.from_service_account_file(
        "/opt/dbt/beejanride-47eac0bd8ea1.json"
    )
)
    tables  = [row.table_id for row in client.list_tables(f"{BQ_PROJECT}.{BQ_RAW_DATASET}")]

    if not tables:
        raise ValueError(f"No tables found in {BQ_PROJECT}.{BQ_RAW_DATASET} after Airbyte sync")

    empty = []
    for table in tables:
        result = client.query(
            f"SELECT COUNT(*) AS n FROM `{BQ_PROJECT}.{BQ_RAW_DATASET}.{table}`"
        ).result()
        count = next(result).n
        if count == 0:
            empty.append(table)

    if empty:
        raise ValueError(f"Empty tables after sync: {empty}")

    log.info("Row-count validation passed for %d tables", len(tables))
    context["ti"].xcom_push(key="validated_tables", value=tables)


def _check_airbyte_health(**kwargs) -> None:
    """
    Ping the Airbyte API health endpoint before triggering a sync.
    Raises on non-200 so the ingestion group fails fast instead of
    timing out inside AirbyteTriggerSyncOperator.
    """
    import requests
    from airflow.hooks.base import BaseHook

    # REPLACE WITH — use urlparse to cleanly extract scheme, host, port
    from urllib.parse import urlparse
    conn   = BaseHook.get_connection(AIRBYTE_CONN_ID)
    parsed = urlparse(conn.host)
    url    = f"{parsed.scheme}://{parsed.netloc}/api/v1/health"

    resp = requests.get(url, timeout=15)
    if resp.status_code != 200:
        raise ConnectionError(f"Airbyte health check failed: {resp.status_code} {resp.text[:200]}")
    log.info("Airbyte healthy: %s", resp.text)



# DAG definition

with DAG(
    dag_id="beejanride_elt",
    description=(
        "Daily ELT for BeejanRide: Airbyte ingestion → dbt transformation → "
        "dbt tests → Slack/email alerts"
    ),
    # Run at midnight UTC every day.
    schedule="@daily",
    start_date=datetime(2026, 4, 1, tz="UTC"),
    catchup=True,
    max_active_runs=1,          # no parallel runs – prevents BigQuery race conditions
    default_args=default_args,
    tags=["beejanride", "airbyte", "dbt", "elt", "production"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(
    task_id="end",
    trigger_rule="none_failed_min_one_success",
    on_success_callback=on_success_callback,
)

    # GROUP 1 – Ingestion
    with TaskGroup(group_id="ingestion") as ingestion_group:

        check_airbyte_health = PythonOperator(
            task_id="check_airbyte_health",
            python_callable=_check_airbyte_health,
            retries=1,
            sla=timedelta(minutes=5),
        )

        airbyte_sync = AirbyteTriggerSyncOperator(
            task_id="airbyte_sync_bigquery",
            airbyte_conn_id=AIRBYTE_CONN_ID,
            connection_id=AIRBYTE_CONNECTION_ID,
            asynchronous=False,
            timeout=1800,        # abort if sync exceeds 30 minutes
            wait_seconds=10,     # polling interval
            sla=timedelta(minutes=30),
        )

        validate_row_counts = PythonOperator(
            task_id="validate_row_counts",
            python_callable=_validate_row_counts,
            sla=timedelta(minutes=35),
        )

        check_airbyte_health >> airbyte_sync >> validate_row_counts

    # GROUP 2 – Transformation
    with TaskGroup(group_id="transformation") as transformation_group:

        dbt_source_freshness = BashOperator(
            task_id="dbt_source_freshness",
            # Warn rather than block the run if a source is slightly stale.
            # Remove '|| true' in strict mode.
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                f"dbt source freshness --profiles-dir {DBT_PROFILES_DIR} || true"
            ),
            sla=timedelta(minutes=10),
)

        dbt_run = BashOperator(
            task_id="dbt_run_transformations",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                f"dbt run --profiles-dir {DBT_PROFILES_DIR} "
                # Pass logical date so incremental models know their window.
                f'--vars \'{{"run_date": "{{{{ ds }}}}"}}\' '
                f"--target dev"
            ),
            sla=timedelta(minutes=45),
        )

        dbt_generate_docs = BashOperator(
            task_id="dbt_generate_docs",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                f"dbt docs generate --profiles-dir {DBT_PROFILES_DIR}"
            ),
            # Non-critical: docs failure should not fail the pipeline.
            retries=0,
            on_failure_callback=None,   # suppress alert for this task only
        )

        dbt_source_freshness >> dbt_run >> dbt_generate_docs


    # GROUP 3 – Testing  (run staging and mart tests in parallel)
    with TaskGroup(group_id="testing") as testing_group:
        
        dbt_test = BashOperator(
            task_id="dbt_test",
            bash_command=(
                f"cd {DBT_PROJECT_DIR} && "
                f"dbt test --profiles-dir {DBT_PROFILES_DIR}"
            ),
            sla=timedelta(minutes=20),
        )

    # -----------------------------------------------------------------------
    # Wire up task groups
    # -----------------------------------------------------------------------
    # on_success_callback on the DAG sends the success email automatically.
    # on_failure_callback in default_args sends the failure email from any task.
    # No separate alerting TaskGroup needed.
    (
        start
        >> ingestion_group
        >> transformation_group
        >> testing_group
        >> end
    )