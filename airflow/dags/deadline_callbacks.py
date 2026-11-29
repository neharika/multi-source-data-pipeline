
import logging


logger = logging.getLogger(__name__)


def pipeline_deadline_callback(**kwargs):
    """
    Log an operational alert when the pipeline misses its deadline.
    """

    context = kwargs.get("context", kwargs)
    dag_run = context.get("dag_run", {}) if isinstance(context, dict) else {}

    if isinstance(dag_run, dict):
        dag_id = dag_run.get("dag_id", "unknown")
        run_id = dag_run.get("dag_run_id", "unknown")
    else:
        dag_id = getattr(dag_run, "dag_id", "unknown")
        run_id = getattr(dag_run, "run_id", "unknown")

    logger.error(
        "PIPELINE DEADLINE MISSED | DAG: %s | RUN: %s",
        dag_id,
        run_id,
    )
