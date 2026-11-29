# Pipeline Reliability and Orchestration

## 1. Overview

This milestone introduces Apache Airflow orchestration and reliability controls for the multi-source data pipeline.

The objective is to coordinate incremental ingestion, transformations, dbt model builds, data quality validation, and execution documentation while introducing automatic retries and deadline monitoring.

## 2. Pipeline Orchestration

The production DAG, `multi_source_data_pipeline`, coordinates five sequential tasks:

1. **Ingestion:** Executes incremental ingestion from the e-commerce and SaaS source systems.
2. **Transformations:** Drains the transformation queue in batches until no pending events remain.
3. **dbt Build:** Executes `dbt build` to run models and associated tests.
4. **Data Quality:** Compares source and raw landing row counts and writes a validation manifest.
5. **Documentation:** Appends a pipeline execution record to `logs/pipeline_runs.md`.

Tasks execute sequentially so downstream processing begins only after the preceding task succeeds.

The DAG uses `max_active_runs=1` to prevent overlapping pipeline executions.

## 3. Automatic Retry Strategy

The production DAG uses the following retry configuration:

- Maximum retries: 2
- Initial retry delay: 2 minutes
- Exponential backoff: Enabled
- Maximum retry delay: 10 minutes

A separate `retry_demo` DAG was created to validate retry behaviour.

The test deliberately fails on its first attempt by creating a marker file. On the subsequent attempt, the marker is detected, the task succeeds, and the marker is removed.

**Observed result:** The first attempt failed and the automatic retry succeeded. The Airflow task reached the `success` state.

This confirms that Airflow can recover from a transient task failure without requiring manual intervention.

## 4. Deadline Monitoring

Airflow 3.4 deadline monitoring is implemented using `DeadlineAlert` instead of the deprecated SLA mechanism.

The production DAG uses:

- Reference: `DAGRUN_QUEUED_AT`
- Deadline interval: 60 minutes
- Callback: `pipeline_deadline_callback`
- Callback type: `SyncCallback`

The callback records deadline violations at error level, including the DAG ID and DAG run ID.

A separate `deadline_demo` DAG was used to validate the behaviour with a 20-second deadline and a 60-second task.

**Observed result:** The task continued running beyond the deadline, and the callback executed successfully.

The final verified log recorded:

```text
PIPELINE DEADLINE MISSED |
DAG: deadline_demo |
RUN: manual__2026-11-29T21:14:50.862088+00:00
```

The callback context was inspected and corrected to extract `dag_run_id` from Airflow's serialized DAG-run dictionary.

**Limitation:** The current callback writes to Airflow logs only. Email, Slack, and external on-call notifications have not been configured.

## 5. Operational Response

When a task fails, the operator should:

1. Inspect the failed task and its attempt logs.
2. Identify whether the failure is transient or caused by data, configuration, or code.
3. Allow configured retries to execute.
4. If retries are exhausted, investigate the root cause before manually clearing or rerunning the task.
5. For a deadline violation, inspect the DAG-run timeline and task logs to identify the bottleneck.
6. Confirm data reconciliation and quality checks before considering the pipeline recovered.

Deadline alerts should be treated as operational warnings requiring investigation, even when the DAG eventually succeeds.

## 6. Validation Summary

| Reliability control | Validation result |
|---|---|
| Production DAG parsing | Passed |
| Sequential task dependencies | Passed |
| Automatic retry | Passed |
| Retry followed by success | Passed |
| Deadline detection | Passed |
| Synchronous callback execution | Passed |
| DAG ID and run ID logging | Passed |

## 7. Conclusion

Airflow orchestration now provides a structured execution layer for the multi-source pipeline. Automatic retries support recovery from transient failures, while deadline monitoring identifies executions that exceed their expected completion window.

The retry and deadline mechanisms were independently tested using dedicated demonstration DAGs. The production pipeline remains separate from these tests and should be kept paused until an intentional production execution is approved.