# M4 — Transform with dbt

## 1. Objective

Introduce dbt as a SQL modeling, documentation, source freshness, and data quality layer on top of the existing multi-source data pipeline.

Python remains responsible for operational ingestion, customer SCD Type 2 history, and operational fact table maintenance. dbt provides a separate, testable SQL modeling layer that builds transformed analytical relations without overwriting the Python-managed marts.

## 2. Architecture

The dbt project uses the existing Neon PostgreSQL database.

Sources are defined for:
- Raw E-commerce tables in `raw_ecom`
- Raw SaaS tables in `raw_saas`
- Python-managed operational marts in `mart`

The dbt project separates staging and mart models.

### Staging layer

Four staging views standardize source column names and expose relevant fields.

| Model | Source |
|---|---|
| `stg_ecom_customers` | `raw_ecom.customers` |
| `stg_ecom_orders` | `raw_ecom.orders` |
| `stg_saas_accounts` | `raw_saas.accounts` |
| `stg_saas_subscription_events` | `raw_saas.subscription_events` |

### Mart layer

The dbt mart layer contains three independently materialized tables.

| dbt model | Input | dbt output relation |
|---|---|---|
| `dim_customer` | `mart.dim_customer` | `mart.dbt_dim_customer` |
| `fact_orders` | `stg_ecom_orders`, `dim_customer` | `mart.dbt_fact_orders` |
| `fact_subscription_events` | `stg_saas_subscription_events`, `dim_customer` | `mart.dbt_fact_subscription_events` |

The customer dimension remains sourced from the Python-managed SCD Type 2 table. The raw source systems do not provide sufficient historical change information to reconstruct customer history independently in dbt.

The two fact models are transformed in dbt:
- `fact_orders` joins staged orders to the appropriate historical customer dimension record using the order creation timestamp.
- `fact_subscription_events` joins staged subscription events to the appropriate historical customer dimension record using the event timestamp.

SaaS `event_time` is stored without timezone information. The temporal join interprets this source timestamp as UTC using `AT TIME ZONE 'UTC'` to compare it with the timezone-aware SCD Type 2 validity timestamps.

Separate dbt aliases ensure that the dbt models do not overwrite the operational Python-managed tables.

## 3. Source freshness

Source freshness checks use a warehouse ingestion timestamp, `ingested_at`, rather than business timestamps such as `created_at` or `event_time`.

The column was added to four raw source tables:
- `raw_ecom.customers`
- `raw_ecom.orders`
- `raw_saas.accounts`
- `raw_saas.subscription_events`

The Python full-refresh and incremental ingestion loaders populate or refresh this timestamp.

Freshness thresholds are configured as:
- Warning after 24 hours
- Error after 48 hours

These thresholds assume a daily ingestion schedule.

The command `dbt source freshness` completed successfully for all four configured sources.

**Historical timestamp limitation:** Existing rows received a migration-time baseline timestamp when `ingested_at` was introduced. This is not their original historical ingestion time. Freshness measurements become representative of actual ingestion activity as subsequent pipeline runs populate or update the timestamp.

## 4. Contracts and data quality

Enforced model contracts are defined in `dbt/models/marts/schema.yml`, including explicit column data types.

Data tests cover:
- Required non-null fields
- Unique customer surrogate keys
- Unique order identifiers
- Unique subscription event identifiers

Seven singular SQL tests provide additional validation.

| Test | Validation |
|---|---|
| `assert_dim_customer_validity` | SCD Type 2 validity rules |
| `assert_dim_customer_no_overlapping_versions` | No overlapping customer versions |
| `assert_dim_customer_unique_current_record` | At most one current version per customer |
| `assert_fact_orders_grain` | One row per order |
| `assert_fact_subscription_events_grain` | One row per subscription event |
| `assert_fact_orders_customer_relationship` | No orphan customer keys in orders |
| `assert_fact_subscription_events_customer_relationship` | No orphan customer keys in subscription events |

### Numeric precision

Financial and monetary columns are explicitly cast to `NUMERIC(12,2)` in the dbt fact models.

The affected columns are:
- `subtotal`
- `discount`
- `tax`
- `shipping_fee`
- `total`
- `mrr_delta`

The contracts enforce the same precision and scale. PostgreSQL `information_schema` checks confirmed that all six output columns use precision 12 and scale 2.

This resolves the earlier numeric precision warnings while providing consistent monetary precision in the dbt outputs.

## 5. Transformation and reconciliation results

### E-commerce orders

The dbt fact model contains:

| Validation | Result |
|---|---:|
| Total rows | 40,000 |
| Distinct order IDs | 40,000 |
| Missing customer keys | 0 |
| Unmatched temporal customer joins | 0 |

Financial measures were reconciled against the Python-managed `mart.fact_orders` table.

| Measure | Python source | dbt output |
|---|---:|---:|
| Subtotal | 253,047,045.00 | 253,047,045.00 |
| Discount | 0.00 | 0.00 |
| Tax | 45,490,745.16 | 45,490,745.16 |
| Shipping fee | 216,356.00 | 216,356.00 |
| Total | 298,754,146.16 | 298,754,146.16 |

All financial measures reconciled exactly.

### SaaS subscription events

The dbt fact model contains:

| Validation | Result |
|---|---:|
| Raw subscription events | 3,741 |
| Distinct source event IDs | 3,741 |
| Events matched to customer history | 3,722 |
| Unmatched events | 19 |
| dbt output rows | 3,722 |
| Missing customer keys | 0 |

The 3,722 dbt output events were reconciled against the Python-managed `mart.fact_subscription_events` table.

The comparison found:
- 3,722 matching event IDs
- 0 missing events in the Python output
- 0 extra events in the Python output
- 0 mismatches in customer keys, MRR deltas, seat deltas, or event types

The 19 unmatched source events remain excluded, preserving the existing Python transformation behavior.

## 6. Build and validation results

The following dbt commands completed successfully:

- `dbt debug`
- `dbt parse`
- `dbt compile`
- `dbt ls --resource-type model`
- `dbt source freshness`
- `dbt build`
- `dbt docs generate`

### Full dbt build

The full build created four staging views and three dbt mart tables. All 22 data tests passed.

| Resource | Result |
|---|---:|
| Staging views | 4 |
| Mart tables | 3 |
| Data tests passed | 22 |
| Total resources completed | 29 |
| Warnings | 0 |
| Errors | 0 |
| Skipped resources | 0 |

The dbt-managed tables were populated with:

| Relation | Rows |
|---|---:|
| `mart.dbt_fact_orders` | 40,000 |
| `mart.dbt_dim_customer` | 11,250 |
| `mart.dbt_fact_subscription_events` | 3,722 |

The build completed successfully:

`PASS=29 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=29`

The complete build output is preserved in `findings/04_dbt_build.log`.

Source freshness was validated separately using `dbt source freshness`; it is not included in the `dbt build` resource count.

## 7. Documentation

`dbt docs generate` completed successfully and generated the documentation catalog.

Generated artifacts include:
- `catalog.json`
- `manifest.json`
- `run_results.json`
- `semantic_manifest.json`

These files are stored under `dbt/target/` and excluded from Git.

Local dbt credentials and user metadata are also excluded through `.gitignore`.

## 8. Outcome

M4 establishes dbt as a separate SQL transformation and data quality layer within the multi-source pipeline.

Python continues to own operational ingestion, SCD Type 2 customer history, and operational fact maintenance. dbt owns the staging models, transformed fact models, temporal customer enrichment, enforced contracts, source freshness checks, and automated data quality tests.

Both dbt fact outputs were reconciled against their Python-managed counterparts. The complete dbt build passed all 29 resources with zero warnings and zero errors.

The architecture preserves the existing operational pipeline while introducing a reproducible and independently testable dbt modeling layer.