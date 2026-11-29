# Airflow Backfill Execution and Reconciliation

## 1. Overview

A historical Airflow backfill was executed for the `multi_source_data_pipeline` DAG using the logical date November 1, 2026.

The objective was to validate orchestration, task execution, and data reconciliation across the raw and mart layers.

## 2. Backfill Command

```bash
airflow backfill create \
  --dag-id multi_source_data_pipeline \
  --from-date "2026-11-01T00:00:00+05:30" \
  --to-date "2026-11-01T00:00:00+05:30" \
  --max-active-runs 1 \
  --reprocess-behavior none
```

The command was initially validated using `--dry-run` before execution.

## 3. Execution Results

| Metric | Result |
|---|---|
| DAG ID | `multi_source_data_pipeline` |
| Logical date | 2026-11-01 00:00 Asia/Kolkata |
| Run type | Backfill |
| Final state | Success |
| Duration | 20 minutes 49 seconds |
| Deadline | Met |

### Task execution

| Task | Final state | Attempts |
|---|---|---:|
| ingest | Success | 1 |
| transform | Success | 1 |
| dbt_build | Success | 1 |
| data_quality | Success | 1 |
| documentation | Success | 3 |

The documentation task initially failed because `pendulum` was unavailable in the project Python environment. The script was updated to use Python's built-in `datetime` and `zoneinfo` modules. It subsequently succeeded on its third attempt.

## 4. Raw Layer Reconciliation

Source and landing table row counts were compared after the backfill.

| Source | Table | Source rows | Landing rows | Result |
|---|---|---:|---:|---|
| E-commerce | orders | 40,000 | 40,000 | PASS |
| E-commerce | order_items | 81,806 | 81,806 | PASS |
| E-commerce | order_status_history | 158,414 | 158,414 | PASS |
| E-commerce | customers | 10,000 | 10,000 | PASS |
| E-commerce | products | 4,000 | 4,000 | PASS |
| E-commerce | payment_transactions | 40,034 | 40,034 | PASS |
| E-commerce | shipments | 32,089 | 32,089 | PASS |
| E-commerce | sessions | 100,000 | 100,000 | PASS |
| E-commerce | session_events | 292,903 | 292,903 | PASS |
| E-commerce | attribution_touches | 100,000 | 100,000 | PASS |
| E-commerce | devices | 85,168 | 85,168 | PASS |
| SaaS | events | 53,534 | 53,534 | PASS |
| SaaS | subscriptions | 2,113 | 2,113 | PASS |
| SaaS | subscription_events | 3,741 | 3,741 | PASS |
| SaaS | invoices | 4,201 | 4,201 | PASS |
| SaaS | users | 2,556 | 2,556 | PASS |
| SaaS | accounts | 1,250 | 1,250 | PASS |

**Result:** All 17 raw-layer table reconciliations passed.

## 5. Mart Layer Reconciliation

Post-backfill mart counts were compared with the previously recorded baseline.

| Mart table | Before | After | Result |
|---|---:|---:|---|
| dim_customer | 11,250 | 11,250 | PASS |
| fact_orders | 40,000 | 40,000 | PASS |
| fact_subscription_events | 3,722 | 3,722 | PASS |

**Result:** All three mart table counts matched the previous baseline.

## 6. Important Backfill Limitation

The ingestion implementation performs full-snapshot reconciliation against the current source tables. It does not filter extraction by the Airflow logical date or maintain historical source snapshots.

Therefore, this backfill demonstrates successful orchestration and replay of the pipeline for a historical logical date. It does not reconstruct the source data as it existed on November 1, 2026.

The row-count reconciliation confirms consistency between the current source, raw landing, and previously recorded mart counts.

## 7. Conclusion

The backfill completed successfully. All five Airflow tasks succeeded, the DAG met its configured deadline, all 17 raw-layer tables passed reconciliation, and all three mart table counts matched their previous baseline.

The execution demonstrates successful Airflow orchestration, task dependency management, retry recovery, and post-execution data validation.