
from src.db import get_ecom_engine, get_saas_engine
from src.monitoring import (
    check_freshness,
    check_trends,
    record_monitoring_snapshots,
    validate_row_counts,
    write_manifest,
)


def main():
    ecom_engine = get_ecom_engine()
    saas_engine = get_saas_engine()

    try:
        # 1. Validate source and target row counts.
        print("\nValidating e-commerce row counts...")

        ecom_validation = validate_row_counts(
            source_engine=ecom_engine,
            source_schema="ecom",
            target_schema="raw_ecom",
        )

        print("\nValidating SaaS row counts...")

        saas_validation = validate_row_counts(
            source_engine=saas_engine,
            source_schema="saas",
            target_schema="raw_saas",
        )

        all_results = ecom_validation + saas_validation

        # 2. Persist reconciliation results.
        write_manifest(
            ecom_validation,
            saas_validation,
        )

        # 3. Check ingestion freshness.
        print("\nChecking ingestion freshness...")

        freshness_results = check_freshness()

        # 4. Persist this monitoring run.
        run_id = record_monitoring_snapshots(
            ecom_validation,
            saas_validation,
            freshness_results,
        )

        # 5. Compare row counts with the previous monitoring run.
        print("\nChecking row-count trends...")

        trend_results = check_trends(run_id)

        # 6. Identify critical data-quality failures.
        failed_tables = [
            result
            for result in all_results
            if result["status"] != "PASS"
        ]

        failed_freshness = [
            result
            for result in freshness_results
            if result["status"] in ("FAIL", "MISSING")
        ]

        # Warnings are reported but do not fail the pipeline.
        warning_freshness = [
            result
            for result in freshness_results
            if result["status"] == "WARNING"
        ]

        print("\nMonitoring summary:")
        print(f"Row-count checks: {len(all_results)}")
        print(f"Freshness checks: {len(freshness_results)}")
        print(f"Trend checks: {len(trend_results)}")
        print(f"Freshness warnings: {len(warning_freshness)}")

        if failed_tables or failed_freshness:
            for result in failed_tables:
                print(f"ROW COUNT FAILED: {result}")

            for result in failed_freshness:
                print(f"FRESHNESS FAILED: {result}")

            raise RuntimeError(
                "Data quality validation failed: "
                f"{len(failed_tables)} row-count failure(s), "
                f"{len(failed_freshness)} freshness failure(s)."
            )

        print(
            "\nData quality and monitoring checks completed "
            f"successfully for {len(all_results)} tables."
        )

    finally:
        ecom_engine.dispose()
        saas_engine.dispose()


if __name__ == "__main__":
    main()
