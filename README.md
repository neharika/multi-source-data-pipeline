# Multi-Source Data Engineering Pipeline

![CI](https://github.com/neharika/multi-source-data-pipeline/actions/workflows/ci.yml/badge.svg)

## Project at a Glance

An end-to-end data engineering pipeline that integrates E-commerce and SaaS data from two PostgreSQL source systems into a centralized Neon PostgreSQL warehouse.

The project demonstrates how to build a reliable data platform using Python, PostgreSQL, SQLAlchemy, dbt, and Apache Airflow.

### Key Engineering Capabilities

- **Multi-source ingestion:** Extracts data from 17 source tables using keyset pagination and batch loading.
- **Incremental processing:** Detects INSERT, UPDATE, and DELETE changes using row-hash-based snapshot reconciliation.
- **Historical modelling:** Maintains customer history through Slowly Changing Dimension Type II (SCD Type II).
- **Transformation orchestration:** Uses a durable transformation queue to process affected customer and fact records selectively.
- **Analytics engineering:** Implements dbt staging models, analytical marts, model contracts, and automated SQL tests.
- **Workflow orchestration:** Coordinates ingestion, transformations, dbt builds, data quality, and documentation through Apache Airflow.
- **Observability:** Tracks ingestion freshness, row-count discrepancies, and historical row-count trends.
- **Continuous integration:** Uses GitHub Actions to validate Python quality, dbt models, and Airflow DAG imports.

### Architecture

```mermaid
flowchart TD
    A[E-commerce PostgreSQL] --> C[Python Extraction]
    B[SaaS PostgreSQL] --> C
    C --> D[Raw Warehouse Schemas]
    D --> E[Snapshot Reconciliation]
    E --> F[Transformation Queue]
    F --> G[Python SCD Type II and Fact Processing]
    D --> H[dbt Staging Models]
    G --> I[Python-managed Marts]
    H --> J[dbt-managed Marts]
    I --> K[Neon PostgreSQL Warehouse]
    J --> K
    K --> L[Data Quality and Monitoring]
    M[Apache Airflow] --> C
    M --> F
    M --> H
    M --> L
    N[GitHub Actions CI] --> O[Python, dbt and DAG Validation]
```

### Validated Project Baseline

| Metric | Validated result |
|---|---:|
| Source tables | 17 |
| Raw records ingested | 1,011,809 |
| Python-managed mart records | 54,972 |
| dbt-managed mart records | 54,972 |
| dbt data tests passed | 22 |
| dbt build resources passed | 29 |

*These figures represent the documented warehouse baseline, not a claim about the latest live database state.*



## 1. Project Overview

An end-to-end Python data engineering project that integrates data from two PostgreSQL source databases (E-commerce and SaaS) into a centralized PostgreSQL data warehouse hosted on Neon.

The project demonstrates modular ETL development, efficient data extraction, warehouse modelling, incremental loading, SQL-based transformations, workflow orchestration, source freshness monitoring, and data quality validation using Python, SQLAlchemy, Pandas, PostgreSQL, dbt, and Apache Airflow.

## 2. Project Objectives

- Connect to multiple PostgreSQL source databases.
- Extract data from E-commerce and SaaS systems efficiently.
- Build a centralized PostgreSQL data warehouse.
- Develop a modular and reusable ETL pipeline.
- Implement data transformations and warehouse modelling.
- Implement data quality checks and pipeline monitoring.
- Handle larger datasets through chunked extraction and batch loading.
- Maintain customer history using Slowly Changing Dimension Type II (SCD Type II).
- Implement incremental ingestion and downstream transformation processing.
- Build an independent SQL transformation and testing layer using dbt.
- Monitor source freshness and generate model documentation.
- Orchestrate pipeline execution using Apache Airflow.
- Implement task retries, execution deadlines, and backfill validation.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.13 | ETL pipeline development |
| PostgreSQL | Source databases and target warehouse |
| Neon | Hosted PostgreSQL data warehouse |
| SQLAlchemy | Database connectivity and SQL execution |
| Pandas | Data extraction and transformation |
| psycopg2 | PostgreSQL bulk loading |
| python-dotenv | Environment variable management |
| dbt Core | SQL-based data transformation, testing, and documentation |
| dbt-postgres | dbt adapter for PostgreSQL |
| Apache Airflow 3.4.0 | Workflow orchestration and scheduling |
| Airflow Standard Provider 1.21.0 | Standard operators and task execution |
| Git & GitHub | Version control |

## 4. Architecture Overview

### Source Systems

- E-commerce PostgreSQL database
- SaaS PostgreSQL database

### ETL Pipeline

1. Extract source data using keyset pagination.
2. Load source records into raw warehouse schemas using staging tables and batch insertion.
3. Validate source and target row counts.
4. Transform customer records into a consolidated customer dimension.
5. Build fact tables for orders and subscription events.
6. Validate warehouse data quality and referential integrity.
7. Reconcile source snapshots to detect inserted, updated, and deleted records.
8. Capture changes for mapped source tables in a durable transformation queue.
9. Process affected customer dimension and fact records selectively.
10. Acknowledge transformation events only after successful processing.

### dbt Transformation Layer

dbt provides a separate SQL-based transformation and data quality layer on top of the raw warehouse and Python-managed customer dimension.

The responsibilities are divided as follows:

**Python**

- Owns full-refresh and incremental ingestion.
- Maintains customer history using SCD Type II.
- Maintains the operational order and subscription event fact tables.
- Handles incremental transformation orchestration.

**dbt**

- Standardizes raw E-commerce and SaaS data through staging models.
- Builds independently materialized analytical fact tables.
- Enriches facts using temporally valid customer dimension records.
- Enforces model contracts and automated data quality tests.
- Monitors source freshness and generates model documentation.

The dbt models use separate output relations in the `mart` schema to avoid overwriting Python-managed operational tables.

### Workflow Orchestration

Apache Airflow orchestrates the pipeline through a scheduled DAG.

The orchestration layer coordinates:

1. Incremental ingestion and source reconciliation.
2. Downstream transformation queue processing.
3. dbt model builds and automated tests.
4. Source-to-landing data quality validation.
5. Pipeline execution documentation.

### Operational Monitoring and Observability

The pipeline includes a monitoring layer implemented in `src/monitoring.py` and integrated into the Airflow data quality task.

**1. Source Freshness Monitoring**

- Monitors ingestion watermarks for all 17 configured source tables.
- Calculates elapsed hours since the last successful load.
- Classifies freshness using operational thresholds:

| Freshness age | Status |
|---|---|
| Up to 26 hours | PASS |
| More than 26 and up to 30 hours | WARNING |
| More than 30 hours | FAIL |
| Missing watermark | MISSING |

WARNING statuses are reported without failing the task. FAIL and MISSING statuses fail the data quality task.

**2. Row-Count Validation**

- Compares source and warehouse row counts.
- Reports source rows, target rows, and validation status.
- Identifies discrepancies between source and landing tables.

**3. Historical Trend Monitoring**

- Records per-table monitoring snapshots in `control.monitoring_snapshots`.
- Stores source and target row counts, row-count differences, load age, and freshness status.
- Compares current row counts with previous snapshots.
- Classifies trends as BASELINE, INCREASED, DECREASED, or UNCHANGED.

**4. Monitoring Persistence**

Each monitoring execution generates a run identifier and stores 17 table-level monitoring records in the warehouse. This creates a historical record for investigating freshness and row-count changes.

The monitoring layer complements dbt source freshness checks: Python monitoring covers all 17 configured ingestion tables, while dbt source freshness is configured for four selected raw tables.

### Continuous Integration

GitHub Actions provides automated validation through `.github/workflows/ci.yml`.

The workflow defines three jobs:

1. **Python Quality:** Runs Ruff lint checks and the pytest test suite.
2. **dbt Quality:** Runs dbt models and data tests against a temporary PostgreSQL service.
3. **Airflow DAG Validation:** Initializes Airflow, checks for DAG import errors, and validates task registration.

The workflow is configured to run on pushes and pull requests targeting the repository's main branch.

CI validation is designed to catch Python quality issues, dbt transformation failures, and Airflow DAG import errors before changes are merged.

Reliability features include task retries, exponential backoff, a maximum active run limit, and DAG-run deadline monitoring.

### Target System

Neon PostgreSQL warehouse with four logical schemas:

| Schema | Purpose |
|---|---|
| `raw_ecom` | Raw E-commerce source tables |
| `raw_saas` | Raw SaaS source tables |
| `mart` | Python-managed and dbt-managed analytical dimension and fact tables |
| `control` | Ingestion row state, watermarks, and downstream transformation queue |

## 5. Repository Structure

```text
multi-source-data-pipeline/
│
├── .github/
│   └── workflows/
│       └── ci.yml
│
├── airflow/
│   ├── dags/
│   │   ├── deadline_callbacks.py
│   │   ├── deadline_demo_dag.py
│   │   ├── pipeline_dag.py
│   │   └── retry_demo_dag.py
│   └── BACKFILL.md
│
├── dbt/
│   ├── models/
│   │   ├── marts/
│   │   │   ├── dim_customer.sql
│   │   │   ├── fact_orders.sql
│   │   │   ├── fact_subscription_events.sql
│   │   │   └── schema.yml
│   │   ├── staging/
│   │   │   ├── stg_ecom_customers.sql
│   │   │   ├── stg_ecom_orders.sql
│   │   │   ├── stg_saas_accounts.sql
│   │   │   └── stg_saas_subscription_events.sql
│   │   └── sources.yml
│   ├── tests/
│   │   ├── assert_dim_customer_no_overlapping_versions.sql
│   │   ├── assert_dim_customer_unique_current_record.sql
│   │   ├── assert_dim_customer_validity.sql
│   │   ├── assert_fact_orders_customer_relationship.sql
│   │   ├── assert_fact_orders_grain.sql
│   │   ├── assert_fact_subscription_events_customer_relationship.sql
│   │   └── assert_fact_subscription_events_grain.sql
│   └── dbt_project.yml
│
├── scripts/
│   ├── airflow_data_quality.py
│   ├── airflow_documentation.py
│   ├── airflow_drain_transform_queue.py
│   └── check_saas_invoice_loader.py
│
├── data/
│   └── raw/
│       └── MANIFEST.md
│
├── findings/
│   ├── 00_executive_summary.md
│   ├── 02_ingestion.md
│   ├── 03_reliability.md
│   ├── 04_dbt_build.log
│   └── 04_dbt_transformation.md
│
├── src/
│   ├── extract/
│   │   ├── __init__.py
│   │   ├── ecom_extract.py
│   │   └── saas_extract.py
│   ├── ingest/
│   │   ├── __init__.py
│   │   ├── README.md
│   │   ├── cdc.py
│   │   ├── loaders.py
│   │   ├── reconciliation.py
│   │   └── watermark.py
│   ├── load/
│   │   ├── __init__.py
│   │   └── loaders.py
│   ├── transform/
│   │   ├── __init__.py
│   │   ├── consumer.py
│   │   ├── customers.py
│   │   ├── facts.py
│   │   ├── incremental.py
│   │   └── saas_facts.py
│   ├── __init__.py
│   ├── config.py
│   ├── db.py
│   ├── main.py
│   └── monitoring.py
│
├── tests/
│   ├── test_connections.py
│   ├── test_incremental_consumer.py
│   ├── test_incremental_customer_consumer.py
│   ├── test_incremental_customer_delete.py
│   ├── test_incremental_customer_scd2.py
│   ├── test_incremental_ecom_delete.py
│   ├── test_incremental_entrypoint.py
│   ├── test_incremental_fact_orders.py
│   ├── test_incremental_saas_consumer.py
│   ├── test_incremental_saas_delete.py
│   ├── test_monitoring.py
│   └── test_transformation_queue.py
│
├── .env.example
├── .gitignore
├── airflow-requirements.txt
├── requirements-dev.txt
├── requirements.txt
└── README.md
```

Local dbt configuration (`dbt/profiles.yml`), generated dbt artifacts under `dbt/target/`, Airflow runtime files under `airflow_home/`, and the dedicated Airflow virtual environment are excluded from Git.

## 6. Warehouse Data Model

The Python-managed warehouse contains three operational analytical tables.

### Dimension Table

**`mart.dim_customer`**

A consolidated customer dimension containing E-commerce customers and SaaS accounts.

- Uses a generated surrogate key (`customer_sk`).
- Identifies source records using `source_system` and `source_customer_id`.
- Maintains historical customer versions using SCD Type II.
- Tracks record validity through `valid_from`, `valid_to`, and `is_current`.

### Fact Tables

**`mart.fact_orders`**

Contains one record per E-commerce order.

- References the customer dimension through `customer_sk`.
- Preserves order-level financial and operational attributes.
- Uses `order_id` as its primary key.

**`mart.fact_subscription_events`**

Contains SaaS subscription lifecycle events.

- References the customer dimension through `customer_sk`.
- Captures subscription changes, event types, plans, MRR changes, and seat changes.
- Uses `event_id` as its primary key.

### dbt-Managed Analytical Relations

dbt builds separate relations without replacing the Python-managed operational tables.

| dbt model | Output relation | Materialization |
|---|---|---|
| `dim_customer` | `mart.dbt_dim_customer` | Table |
| `fact_orders` | `mart.dbt_fact_orders` | Table |
| `fact_subscription_events` | `mart.dbt_fact_subscription_events` | Table |

The dbt customer dimension is sourced from the Python-managed SCD Type II table. The two dbt fact models are transformed from staging models and enriched using temporally valid customer dimension records.

## 7. Pipeline Implementation

### Data Extraction

- Extracts 11 E-commerce tables and 6 SaaS tables.
- Uses keyset pagination based on source primary keys.
- Supports single-column and composite primary keys.
- Processes records in configurable chunks.

### Raw Data Loading

- Loads records into `raw_ecom` and `raw_saas`.
- Uses staging tables to protect existing target tables during loading.
- Performs batch insertion using `psycopg2.extras.execute_values`.
- Validates row counts before publishing loaded tables.

### Data Transformation

The Python pipeline supports both full-refresh and incremental transformation workflows.

**Customer Dimension**

- Consolidates E-commerce customers and SaaS accounts.
- Standardizes customer attributes.
- Generates surrogate keys.
- Implements SCD Type II processing.

**Order Fact**

- Transforms E-commerce order data.
- Associates orders with historically valid customer dimension records.
- Loads order facts using batch insertion and conflict handling.

**Subscription Event Fact**

- Transforms SaaS subscription events.
- Associates events with historically valid customer dimension records.
- Preserves unmatched events in the raw layer rather than assigning invalid customer keys.

### Incremental Ingestion and Transformation

**Incremental Ingestion**

- Performs snapshot-based reconciliation across the 11 E-commerce and 6 SaaS source tables.
- Uses row hashes to identify INSERT, UPDATE, and DELETE changes.
- Maintains persistent row state and successful scan watermarks.
- Uses keyset pagination to process large source tables.
- Captures changes for mapped source tables in `control.transformation_changes`.

**Incremental Transformations**

- Processes queued changes through a dedicated transformation consumer.
- Updates affected customer records using SCD Type II.
- Selectively upserts or deletes affected E-commerce order facts.
- Selectively upserts or deletes affected SaaS subscription event facts.
- Reprocesses related facts when customer dimension versions change.
- Acknowledges queue events only after successful transformation.
- Retains failed events for subsequent retry.

The downstream transformation queue currently captures changes from four source tables:

- `ecom.customers`
- `saas.accounts`
- `ecom.orders`
- `saas.subscription_events`

The other source tables continue to participate in incremental ingestion and reconciliation but are not currently mapped to downstream mart transformations.

**Implementation Note:** Incremental ingestion uses polling-based snapshot reconciliation rather than native database CDC. Source tables are scanned to identify changes because reliable update timestamps are not available across all source tables.

### dbt SQL Transformations

The dbt project provides a separate transformation layer within the warehouse.

**Staging Models**

Four staging views standardize the raw source data:

- `stg_ecom_customers`
- `stg_ecom_orders`
- `stg_saas_accounts`
- `stg_saas_subscription_events`

**Mart Models**

- `dim_customer` builds a dbt-managed table from the Python-managed SCD Type II dimension.
- `fact_orders` transforms staged orders and joins them to historically valid customer records.
- `fact_subscription_events` transforms staged SaaS subscription events and joins them to historically valid customer records.

The SaaS `event_time` source timestamp is interpreted as UTC when compared with the timezone-aware customer validity timestamps.

**Source Freshness**

The warehouse-managed `ingested_at` timestamp is used to monitor ingestion freshness for four raw source tables:

- `raw_ecom.customers`
- `raw_ecom.orders`
- `raw_saas.accounts`
- `raw_saas.subscription_events`

Configured freshness thresholds:

- Warning after 24 hours.
- Error after 48 hours.

These thresholds assume a daily ingestion schedule. Existing records received a migration-time baseline timestamp when the column was introduced; it does not represent their original historical ingestion time.

**Contracts and Data Quality**

- Enforces dbt model contracts with explicit column data types.
- Uses `NUMERIC(12,2)` for financial and monetary fact columns.
- Includes non-null and uniqueness tests.
- Includes singular SQL tests for SCD Type II integrity, fact grain, and customer relationships.
- Runs 22 data tests as part of the full dbt build.

**Documentation**

- Generates dbt model documentation and the catalog.
- Keeps generated artifacts under `dbt/target/`.
- Excludes generated artifacts and local credentials from Git.

## 8. Setup Instructions

### Prerequisites

- Python 3.13+
- PostgreSQL database access for both source systems
- Neon PostgreSQL target database access
- Git

### Clone the repository

```bash
git clone <repository-url>
cd multi-source-data-pipeline
```

### Create and activate virtual environment

```bash
python -m venv venv
source venv/bin/activate
```

### Install dependencies

```bash
python -m pip install -r requirements.txt
```

### Configure environment variables

Create a `.env` file using `.env.example` as a template.

Configure credentials for:

- E-commerce source database
- SaaS source database
- Neon target warehouse

Configure `TARGET_DB_SSLMODE=require` for the Neon target warehouse, as specified in `.env.example`.

Never commit `.env` or database credentials to GitHub.

### Configure dbt

The dbt project is located in the `dbt/` directory.

Create `dbt/profiles.yml` with the PostgreSQL connection profile expected by `dbt_project.yml`.

The profile reads the following environment variables:

- `TARGET_DB_HOST`
- `TARGET_DB_PORT`
- `TARGET_DB_USER`
- `TARGET_DB_PASS`
- `TARGET_DB_NAME`
- `TARGET_DB_SSLMODE` (defaults to `require`)

Keep `dbt/profiles.yml` local and do not commit database credentials.

Verify the dbt connection from the project root:

```bash
dbt debug --project-dir dbt --profiles-dir dbt
```

### Configure Apache Airflow

Airflow is installed in a separate virtual environment to isolate orchestration dependencies from the main ETL and dbt environment.

Create the Airflow virtual environment:

```bash
python3.13 -m venv airflow_venv
source airflow_venv/bin/activate
```

Install the pinned Airflow dependencies using the official constraints file:

```bash
python -m pip install -r airflow-requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.13.txt"
```

Configure the Airflow home and DAG directory from the repository root:

```bash
export AIRFLOW_HOME="$PWD/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
```

Initialize the Airflow metadata database:

```bash
airflow db migrate
```

The Airflow runtime directory and virtual environment are local environment resources and are excluded from Git.

## 9. Pipeline Execution

### 1. Activate the virtual environment

```bash
source venv/bin/activate
```

### 2. Verify database connections

```bash
python -m tests.test_connections
```

The script checks connectivity to the E-commerce source, SaaS source, and target warehouse.

### 3. Execute the ETL pipeline

Run commands from the project root.

**Full-refresh mode**

```bash
python -m src.main --mode full-refresh
```

Performs the full extraction, raw loading, validation, and warehouse transformation workflow.

The full-refresh pipeline performs:

1. Extraction of selected E-commerce and SaaS source tables.
2. Loading into raw warehouse schemas using staging tables and batch insertion.
3. Source-to-target row-count validation.
4. Generation of the raw data manifest.
5. Customer dimension transformation and SCD Type II loading.
6. E-commerce order fact transformation and loading.
7. SaaS subscription event fact transformation and loading.

**Incremental mode**

```bash
python -m src.main --mode incremental
```

Performs incremental source reconciliation followed by downstream incremental transformations.

The incremental workflow:

1. Scans E-commerce and SaaS source tables using keyset pagination.
2. Detects inserted, updated, and deleted records through row-state reconciliation.
3. Captures changes for mapped source tables in the transformation queue.
4. Processes affected customer dimension records using SCD Type II.
5. Updates or deletes affected E-commerce order facts.
6. Updates or deletes affected SaaS subscription event facts.
7. Marks successfully processed queue events as PROCESSED.

Failed transformation events remain available for retry.

**Important:** Incremental ingestion performs snapshot reconciliation across all 17 source tables. It should not be interpreted as scanning only recently modified source records.

The full-refresh and incremental workflows serve different purposes. Use full-refresh for complete raw-layer and mart-layer rebuilding, and incremental mode for ongoing source reconciliation and selective downstream processing.

### 4. Execute dbt transformations

Run dbt commands from the project root.

**Validate the dbt connection**

```bash
dbt debug --project-dir dbt --profiles-dir dbt
```

**Check source freshness**

```bash
dbt source freshness --project-dir dbt --profiles-dir dbt
```

**Build models and run data tests**

```bash
dbt build --project-dir dbt --profiles-dir dbt
```

**Generate documentation**

```bash
dbt docs generate --project-dir dbt --profiles-dir dbt
```

The dbt build creates the staging views and dbt-managed mart tables, then executes the configured data tests.

Source freshness is run separately from `dbt build`.

## 10. Airflow Orchestration and Reliability

Apache Airflow 3.4.0 orchestrates the multi-source data pipeline through the `multi_source_data_pipeline` DAG.

The DAG coordinates five sequential tasks:

1. **Ingest:** Executes incremental ingestion and source reconciliation.
2. **Transform:** Processes the downstream transformation queue.
3. **dbt Build:** Runs dbt models and configured data tests.
4. **Data Quality:** Validates source-to-landing row counts across 17 tables and generates the raw data manifest.
5. **Documentation:** Records pipeline execution details.

### Airflow Services

Run Airflow commands from the project root with the Airflow virtual environment activated.

Configure the environment variables in each terminal session:

```bash
source airflow_venv/bin/activate

export AIRFLOW_HOME="$PWD/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
```

Start the Airflow API server:

```bash
airflow api-server
```

Start the scheduler in another terminal:

```bash
airflow scheduler
```

Start the DAG processor separately when using a separate DAG processor service:

```bash
airflow dag-processor
```

The Airflow API server provides the web interface for monitoring DAGs, task instances, logs, and execution history.

### Trigger the Pipeline

The production DAG is configured with:

- Schedule: `@daily`
- Catchup: Disabled
- Maximum active DAG runs: 1
- Task retries: 2 retries
- Retry delay: 2 minutes
- Exponential retry backoff with a maximum retry delay of 10 minutes
- DAG-run deadline: 60 minutes from the queued time

Unpause the DAG when ready to enable scheduled execution:

```bash
airflow dags unpause multi_source_data_pipeline
```

Trigger a manual run:

```bash
airflow dags trigger multi_source_data_pipeline
```

The DAG can also be monitored through the Airflow UI.

### Retry and Deadline Handling

The pipeline includes reliability mechanisms to handle task failures and execution delays.

**Task Retries**

- Configures two retries for eligible tasks.
- Uses a two-minute initial retry delay.
- Applies exponential backoff.
- Limits the maximum retry delay to ten minutes.

**Retry Demonstration**

The separate `retry_demo` DAG demonstrates task retry behaviour by deliberately failing on its first attempt and succeeding on a subsequent attempt.

**Deadline Monitoring**

The production DAG has a configured 60-minute DAG-run deadline.

A separate `deadline_demo` DAG demonstrates deadline handling using a deliberately long-running task and a shorter deadline.

Deadline callbacks provide execution alerts through logging. External email or messaging integrations are not configured.

### Historical Backfill and Reconciliation

A historical backfill was executed for the production DAG using the logical date November 1, 2026.

The backfill completed successfully:

- All five pipeline tasks succeeded.
- The DAG run completed in 20 minutes and 49 seconds.
- The configured deadline was met.
- All 17 raw-layer table reconciliations passed.
- All three mart table counts matched their previously recorded baseline.

The backfill was executed with the Airflow UI's Drain option after the initial CLI-created backfill remained queued while the production DAG was paused.

Detailed execution evidence, commands, task attempts, row counts, and limitations are documented in:

`airflow/BACKFILL.md`

**Backfill limitation:** The ingestion implementation performs full-snapshot reconciliation against the current source tables. The backfill replays the pipeline for a historical Airflow logical date; it does not reconstruct the source data as it existed on November 1, 2026.

## 11. Current Warehouse Results

The following figures represent the validated warehouse baseline from the initial pipeline population. Subsequent incremental ingestion and transformation runs may change these counts.

The Neon warehouse has been populated and validated.

### Raw Layer

| Source | Tables | Expected Rows |
|---|---:|---:|
| E-commerce | 11 | 944,414 |
| SaaS | 6 | 67,395 |
| **Total** | **17** | **1,011,809** |

All 17 selected source tables passed source-to-target row-count validation.

### Python-Managed Mart Layer

| Table | Records |
|---|---:|
| `mart.dim_customer` | 11,250 |
| `mart.fact_orders` | 40,000 |
| `mart.fact_subscription_events` | 3,722 |
| **Total** | **54,972** |

### dbt-Managed Mart Layer

| Relation | Records |
|---|---:|
| `mart.dbt_dim_customer` | 11,250 |
| `mart.dbt_fact_orders` | 40,000 |
| `mart.dbt_fact_subscription_events` | 3,722 |
| **Total** | **54,972** |

### dbt Fact Reconciliation

**Orders**

- 40,000 dbt output rows.
- 40,000 distinct order IDs.
- Zero missing customer keys.
- Zero unmatched temporal customer joins.
- Financial measures reconcile exactly with the Python-managed order fact table.

**SaaS Subscription Events**

- 3,741 raw source events.
- 3,722 events matched to customer history.
- 19 unmatched events excluded from the fact output.
- 3,722 dbt output events.
- All output event IDs and compared attributes reconcile with the Python-managed fact table.

### Data Quality Validation

The following checks have been completed:

- Primary-key uniqueness and null checks.
- Foreign-key integrity checks.
- Required-column null checks.
- SCD Type II validity-period checks.
- Current customer record validation.
- Raw source-to-target row-count validation.
- dbt model contract validation.
- dbt staging and mart model tests.
- dbt source freshness checks.
- dbt fact reconciliation against Python-managed outputs.

All 22 dbt data tests passed.

The full dbt build completed successfully:

`PASS=29 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=29`

The 29 completed resources comprise four staging views, three mart tables, and 22 data tests. Source freshness is validated separately.

Raw-layer validation confirms source-to-target row-count equality. Mart-layer checks cover key uniqueness, referential integrity, required-column nulls, and SCD Type II validity; they do not constitute a full row-by-row comparison against the source systems.

**Documented exception:** 19 SaaS subscription events did not have a historically valid customer dimension match. These events remain available in `raw_saas.subscription_events` and were excluded from the Python-managed and dbt-managed subscription event fact tables.

## 12. Project Status and Next Steps

### Completed

- Repository setup and environment configuration.
- Multiple PostgreSQL source connections.
- Neon target warehouse configuration.
- Raw data extraction and loading.
- Keyset pagination and batch loading.
- Source-to-target row-count validation.
- Customer dimension modelling and SCD Type II loading.
- E-commerce order fact transformation and loading.
- SaaS subscription event transformation and loading.
- Mart-layer integrity validation.
- Snapshot-based incremental ingestion and row-state reconciliation.
- Persistent ingestion watermarks and row-hash tracking.
- Durable downstream transformation queue.
- Incremental customer SCD Type II processing.
- Incremental E-commerce order fact processing.
- Incremental SaaS subscription event fact processing.
- INSERT, UPDATE, and DELETE transformation handling.
- Transformation failure tracking and retry support.
- Incremental pipeline entrypoint integration.
- Integration tests covering ingestion orchestration and downstream transformations.
- dbt Core and PostgreSQL adapter configuration.
- Four dbt staging models.
- Three dbt-managed mart models.
- Temporal customer enrichment in dbt fact models.
- dbt model contracts and 22 passing data tests.
- Source freshness monitoring for four raw source tables.
- Fact reconciliation against Python-managed mart outputs.
- Successful full dbt build and documentation generation.
- M4 transformation findings and build log documentation.
- Airflow DAG orchestration and task dependencies.
- Task retry policies and exponential backoff.
- DAG-run deadline monitoring and demonstration DAGs.
- Successful historical backfill execution and reconciliation.
- Airflow setup, dependency, and backfill documentation.


### M6: Monitoring, CI, and Portfolio Readiness

- Freshness monitoring implemented for 17 source tables, with PASS, WARNING, FAIL, and MISSING classifications.
- Source-to-target row-count validation integrated into Airflow data quality checks.
- Historical monitoring snapshots persisted in `control.monitoring_snapshots`.
- Row-count trend analysis implemented using historical snapshots.
- Monitoring tests covering freshness thresholds, missing watermarks, and trend calculations.
- GitHub Actions CI workflow defined for Python quality, dbt validation, and Airflow DAG validation.
- Ruff checks passed across `src` and `tests`.
- Pytest suite passed: 15 tests.
- README updated with project overview, architecture, monitoring, and CI documentation.

### Remaining

- Execute and verify the CI workflow through GitHub Actions.
- Complete final repository-wide code and documentation review.
- Prepare and deliver the 30-minute live defense (10-minute walkthrough and 20-minute Q&A).
- Obtain reviewer sign-off.
- Complete final Git version control and remote synchronization.

## 13. Findings and Documentation

| File | Description |
|---|---|
| `findings/03_reliability.md` | Airflow orchestration, retry policies, deadline monitoring, and reliability findings |
| `airflow/BACKFILL.md` | Historical backfill execution, task results, row-count reconciliation, and limitations |
| `findings/04_dbt_transformation.md` | M4 dbt architecture, transformations, freshness, contracts, and reconciliation findings |
| `findings/04_dbt_build.log` | Complete output from the successful dbt build |

Additional architecture and warehouse implementation details are maintained under `docs/`.

## 14. Author

Neharika Mandhan