
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

from airflow.sdk import (
    DeadlineAlert,
    DeadlineReference,
    SyncCallback,
)

from deadline_callbacks import pipeline_deadline_callback


with DAG(
    dag_id="deadline_demo",
    description="Tests Airflow deadline alerting.",
    start_date=pendulum.datetime(
        2026, 11, 1, tz="Asia/Kolkata"
    ),
    schedule=None,
    catchup=False,
    tags=["testing", "reliability"],
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(seconds=20),
        callback=SyncCallback(
            pipeline_deadline_callback
        ),
        name="deadline_demo_alert",
    ),
) as dag:

    simulate_slow_task = BashOperator(
        task_id="simulate_slow_task",
        bash_command="echo 'Starting slow task...' && sleep 60 && echo 'Task completed.'",
    )
