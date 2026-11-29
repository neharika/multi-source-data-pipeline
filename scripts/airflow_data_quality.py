
from src.db import get_ecom_engine, get_saas_engine
from src.monitoring import validate_row_counts, write_manifest


def main():
    ecom_engine = get_ecom_engine()
    saas_engine = get_saas_engine()

    try:
        print("Validating e-commerce row counts...")

        ecom_validation = validate_row_counts(
            source_engine=ecom_engine,
            source_schema="ecom",
            target_schema="raw_ecom",
        )

        print("Validating SaaS row counts...")

        saas_validation = validate_row_counts(
            source_engine=saas_engine,
            source_schema="saas",
            target_schema="raw_saas",
        )

        # Persist reconciliation results.
        write_manifest(
            ecom_validation,
            saas_validation,
        )

        all_results = ecom_validation + saas_validation

        failed_tables = [
            result
            for result in all_results
            if result["status"] != "PASS"
        ]

        if failed_tables:
            for result in failed_tables:
                print(f"FAILED: {result}")

            raise RuntimeError(
                f"Data quality validation failed for "
                f"{len(failed_tables)} table(s)."
            )

        print(
            f"Data quality validation passed for "
            f"{len(all_results)} tables."
        )

    finally:
        ecom_engine.dispose()
        saas_engine.dispose()


if __name__ == "__main__":
    main()
