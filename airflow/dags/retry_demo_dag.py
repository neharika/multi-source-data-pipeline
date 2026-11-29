
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ROOT = Path(
    "/Users/neharika/Python_Projects/multi-source-data-pipeline"
)

MARKER_FILE = PROJECT_ROOT / "airflow_home" / "retry_demo_marker.txt"

with DAG(
    dag_id="retry_demo",
    description="Demonstrates an automatic Airflow task retry.",
    start_date=pendulum.datetime(2026, 11, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=1),
    },
    tags=["testing", "reliability"],
) as dag:

    fail_once_then_succeed = BashOperator(
        task_id="fail_once_then_succeed",
        bash_command=f"""
        if [ ! -f "{MARKER_FILE}" ]; then
            echo "First attempt: deliberately failing."
            touch "{MARKER_FILE}"
            exit 1
        else
            echo "Retry attempt: marker found. Succeeding."
            rm "{MARKER_FILE}"
            exit 0
        fi
        """,
    )
