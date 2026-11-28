
import argparse

from src.extract.ecom_extract import extract_ecom_tables
from src.extract.saas_extract import extract_saas_tables
from src.load.loaders import load_chunks
from src.monitoring import validate_row_counts, write_manifest
from src.db import get_ecom_engine, get_saas_engine

from src.ingest.cdc import run_incremental_ingestion
from src.transform.consumer import run_incremental_transformations

from src.transform.customers import (
    read_customer_sources,
    standardize_customer_sources,
    load_incremental_customers
)

from src.transform.facts import (
    prepare_orders,
    select_fact_order_columns,
    load_fact_orders
)

from src.transform.saas_facts import (
    prepare_subscription_events,
    select_fact_subscription_event_columns,
    load_fact_subscription_events
)


def run_pipeline(mode="full-refresh"):
    """Run the pipeline using the selected ingestion mode."""

    # --------------------------------------------------
    # INCREMENTAL INGESTION MODE
    # --------------------------------------------------

    if mode == "incremental":

        print("\n========== INCREMENTAL INGESTION MODE ==========\n")

        # 1. Run incremental source ingestion.
        ingestion_summary = run_incremental_ingestion()

        print("\n========== INCREMENTAL INGESTION SUMMARY ==========\n")
        print(ingestion_summary)

        # 2. Run downstream incremental transformations.
        print("\n========== INCREMENTAL TRANSFORMATION MODE ==========\n")

        transformation_summary = run_incremental_transformations()

        print("\n========== INCREMENTAL TRANSFORMATION SUMMARY ==========\n")
        print(transformation_summary)

        print("\nIncremental ingestion and transformations completed successfully.")

        return {
            "ingestion": ingestion_summary,
            "transformations": transformation_summary
        }

    # --------------------------------------------------
    # FULL REFRESH INGESTION MODE
    # --------------------------------------------------

    print("\n========== FULL REFRESH MODE ==========\n")

    print("\n========== E-COMMERCE DATA PIPELINE ==========\n")

    ecom_engine = get_ecom_engine()

    try:
        ecom_counts = load_chunks(
            extract_ecom_tables(),
            target_schema="raw_ecom",
            source_engine=ecom_engine,
            source_schema="ecom"
        )

        print("\n========== E-COMMERCE VALIDATION ==========\n")

        ecom_validation = validate_row_counts(
            source_engine=ecom_engine,
            source_schema="ecom",
            target_schema="raw_ecom"
        )

    finally:
        ecom_engine.dispose()

    print("\n========== SAAS DATA PIPELINE ==========\n")

    saas_engine = get_saas_engine()

    try:
        saas_counts = load_chunks(
            extract_saas_tables(),
            target_schema="raw_saas",
            source_engine=saas_engine,
            source_schema="saas"
        )

        print("\n========== SAAS VALIDATION ==========\n")

        saas_validation = validate_row_counts(
            source_engine=saas_engine,
            source_schema="saas",
            target_schema="raw_saas"
        )

    finally:
        saas_engine.dispose()

    all_validation = ecom_validation + saas_validation

    passed = sum(
        result["status"] == "PASS"
        for result in all_validation
    )

    failed = len(all_validation) - passed

    print("\n========== FINAL PIPELINE SUMMARY ==========")
    print(f"E-commerce tables loaded: {len(ecom_counts)}")
    print(f"SaaS tables loaded: {len(saas_counts)}")
    print(f"Total tables validated: {len(all_validation)}")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")

    if failed:
        print("\nWARNING: Some row counts do not match.")
        raise RuntimeError(
            f"Pipeline validation failed for {failed} tables."
        )

    write_manifest(
        ecom_validation=ecom_validation,
        saas_validation=saas_validation
    )

    # --------------------------------------------------
    # CUSTOMER DIMENSION TRANSFORMATION
    # --------------------------------------------------

    print("\n========== CUSTOMER DIMENSION TRANSFORMATION ==========\n")

    ecom_customers, saas_accounts = read_customer_sources()

    customers = standardize_customer_sources(
        ecom_customers,
        saas_accounts
    )

    load_incremental_customers(customers)

    # --------------------------------------------------
    # ORDER FACT TRANSFORMATION
    # --------------------------------------------------

    print("\n========== ORDER FACT TRANSFORMATION ==========\n")

    orders = prepare_orders()

    fact_orders = select_fact_order_columns(orders)

    load_fact_orders(fact_orders)

    # --------------------------------------------------
    # SAAS SUBSCRIPTION EVENT FACT TRANSFORMATION
    # --------------------------------------------------

    print("\n========== SAAS SUBSCRIPTION EVENT FACT TRANSFORMATION ==========\n")

    events = prepare_subscription_events()

    fact_subscription_events = select_fact_subscription_event_columns(
        events
    )

    load_fact_subscription_events(fact_subscription_events)

    print("\nAll implemented transformations completed successfully.")
    print("\nAll raw source and target row counts match.")

    return {
        "ecom_counts": ecom_counts,
        "saas_counts": saas_counts,
        "validation": all_validation
    }


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Multi-Source Data Pipeline"
    )

    parser.add_argument(
        "--mode",
        choices=["full-refresh", "incremental"],
        default="full-refresh",
        help="Select full-refresh or incremental ingestion."
    )

    args = parser.parse_args()

    run_pipeline(mode=args.mode)
