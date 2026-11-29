# M4 — Transform with dbt

## 1. Objective

Introduce dbt as a SQL modeling, documentation, and data quality layer on top of the existing multi-source data pipeline.

Python remains responsible for operational transformations, including customer SCD Type 2 history and fact table maintenance. dbt provides a separate, testable modeling layer without replacing or overwriting the Python-managed marts.

## 2. Architecture

The dbt project uses the existing Neon PostgreSQL database.

Sources are defined for:
- Raw E-commerce tables in `raw_ecom`
- Raw SaaS tables in `raw_saas`
- Python-managed operational marts in `mart`

The dbt models are organized into staging and mart layers.

### Staging layer

Four staging views standardize source column names and expose relevant fields:

| Model | Source |
|---|---|
| `stg_ecom_customers` | `raw_ecom.customers` |
| `stg_ecom_orders` | `raw_ecom.orders` |
| `stg_saas_accounts` | `raw_saas.accounts` |
| `stg_saas_subscription_events` | `raw_saas.subscription_events` |

### Mart layer

Three dbt-managed tables provide read-through copies of the existing Python-owned marts.

| dbt model | Source relation | dbt output relation |
|---|---|---|
| `dim_customer` | `mart.dim_customer` | `mart.dbt_dim_customer` |
| `fact_orders` | `mart.fact_orders` | `mart.dbt_fact_orders` |
| `fact_subscription_events` | `mart.fact_subscription_events` | `mart.dbt_fact_subscription_events` |

Separate aliases ensure dbt does not overwrite the operational Python-managed tables.

## 3. Contracts and data quality

Enforced model contracts are defined in `dbt/models/marts/schema.yml`, including explicit column data types.

Schema tests cover:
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

## 4. Build and validation results

The following validation commands completed successfully:

- `dbt debug`
- `dbt parse`
- `dbt compile`
- `dbt ls --resource-type model`
- `dbt build`
- `dbt docs generate`

### dbt build results

| Resource | Result |
|---|---:|
| Staging views created | 4 |
| Mart tables created | 3 |
| Data tests passed | 22 |
| Total resources | 29 |
| Errors | 0 |
| Skipped resources | 0 |

The three dbt-managed tables were populated with:

| Relation | Rows |
|---|---:|
| `mart.dbt_fact_orders` | 40,000 |
| `mart.dbt_dim_customer` | 11,250 |
| `mart.dbt_fact_subscription_events` | 3,722 |

All 29 resources completed successfully.

## 5. Numeric precision

The build emitted informational warnings for numeric columns without specified precision and scale.

The existing Python-managed source tables were inspected through PostgreSQL's `information_schema.columns`. The affected columns use unrestricted PostgreSQL `NUMERIC` types, with no defined precision or scale.

The dbt contracts therefore retain `data_type: numeric` to accurately reflect the source definitions rather than imposing new precision or scale restrictions.

## 6. Documentation

`dbt docs generate` completed successfully and generated the documentation catalog.

Generated artifacts include:
- `catalog.json`
- `manifest.json`
- `run_results.json`
- `semantic_manifest.json`

These files are stored under `dbt/target/` and excluded from Git.

Local dbt credentials and user metadata are also excluded through `.gitignore`.

## 7. Outcome

M4 establishes dbt models, enforced contracts, automated data quality tests, and generated documentation on top of the existing Python transformation pipeline.

The operational Python marts remain independently maintained. The dbt-managed relations provide a separate SQL modeling and validation layer.

The full dbt build completed successfully with 29 of 29 resources passing.
