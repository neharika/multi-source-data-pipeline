from datetime import timedelta
from pathlib import Path
import pendulum

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

from airflow.sdk import (
    DeadlineAlert,
    DeadlineReference,
    SyncCallback,
)

from deadline_callbacks import pipeline_deadline_callback


# --------------------------------------------------
# Project configuration
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

VENV_BIN = PROJECT_ROOT / "venv" / "bin"
PYTHON_EXECUTABLE = VENV_BIN / "python"
DBT_EXECUTABLE = VENV_BIN / "dbt"


# --------------------------------------------------
# Default task configuration
# --------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
}


# --------------------------------------------------
# DAG definition
# --------------------------------------------------

with DAG(
    dag_id="multi_source_data_pipeline",
    description=(
        "Orchestrates incremental ingestion, transformations, "
        "dbt, and data quality checks."
    ),
    default_args=default_args,
    start_date=pendulum.datetime(
        2026, 11, 1, tz="Asia/Kolkata"
    ),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["data-pipeline", "ecommerce", "saas"],

    # --------------------------------------------------
    # DAG-level deadline alert
    # --------------------------------------------------

    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=60),
        callback=SyncCallback(
            pipeline_deadline_callback
        ),
        name="pipeline_completion_deadline",
    ),

) as dag:

    # --------------------------------------------------
    # Task 1: Incremental ingestion
    # --------------------------------------------------

    ingest = BashOperator(
        task_id="ingest",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"PYTHONPATH={PROJECT_ROOT} "
            f"{PYTHON_EXECUTABLE} -c "
            "'from src.ingest.cdc import run_incremental_ingestion; "
            "run_incremental_ingestion()'"
        ),
    )

    # --------------------------------------------------
    # Task 2: Drain transformation queue
    # --------------------------------------------------

    transform = BashOperator(
        task_id="transform",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"PYTHONPATH={PROJECT_ROOT} "
            f"{PYTHON_EXECUTABLE} "
            "scripts/airflow_drain_transform_queue.py"
        ),
    )

    # --------------------------------------------------
    # Task 3: dbt build
    # --------------------------------------------------

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            "set -a && "
            "source .env && "
            "set +a && "
            f"{DBT_EXECUTABLE} build "
            "--project-dir dbt "
            "--profiles-dir dbt"
        ),
    )

    # --------------------------------------------------
    # Task 4: Data quality validation
    # --------------------------------------------------

    data_quality = BashOperator(
        task_id="data_quality",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"PYTHONPATH={PROJECT_ROOT} "
            f"{PYTHON_EXECUTABLE} "
            "scripts/airflow_data_quality.py"
        ),
    )

    # --------------------------------------------------
    # Task 5: Documentation
    # --------------------------------------------------

    documentation = BashOperator(
        task_id="documentation",
        bash_command=(
            f"cd {PROJECT_ROOT} && "
            f"PYTHONPATH={PROJECT_ROOT} "
            f"{PYTHON_EXECUTABLE} "
            "scripts/airflow_documentation.py"
        ),
    )

    # --------------------------------------------------
    # Task dependencies
    # --------------------------------------------------

    ingest >> transform
    transform >> dbt_build
    dbt_build >> data_quality
    data_quality >> documentation
