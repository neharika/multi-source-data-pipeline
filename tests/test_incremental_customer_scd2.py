
import pandas as pd
from sqlalchemy import text

from src.db import get_target_engine
from src.transform.incremental import apply_affected_customer_scd2_in_transaction

# Synthetic identities reserved for this rollback test.
NEW_ECOM_ID = 987654321
CHANGED_ECOM_ID = 987654323
UNCHANGED_SAAS_ID = 987654322
DELETED_SAAS_ID = 987654324


def insert_initial_customer(
    conn,
    source_system,
    source_customer_id,
    customer_name,
    country,
    valid_from
):
    """Insert a synthetic current dimension record."""

    conn.execute(
        text("""
            INSERT INTO mart.dim_customer (
                source_system,
                source_customer_id,
                customer_name,
                country,
                valid_from,
                is_current
            )
            VALUES (
                :source_system,
                :source_customer_id,
                :customer_name,
                :country,
                :valid_from,
                TRUE
            )
        """),
        {
            "source_system": source_system,
            "source_customer_id": source_customer_id,
            "customer_name": customer_name,
            "country": country,
            "valid_from": valid_from
        }
    )


def run_rollback_test():

    print("\nStarting customer SCD2 rollback test...")

    test_engine = get_target_engine()

    try:
        # Use one transaction for setup, transformation and verification.
        with test_engine.connect() as conn:

            transaction = conn.begin()

            try:
                test_valid_from = pd.Timestamp(
                    "2026-01-01",
                    tz="UTC"
                )

                # --------------------------------------------------
                # 1. Insert initial dimension records
                # --------------------------------------------------

                insert_initial_customer(
                    conn,
                    "ecom",
                    CHANGED_ECOM_ID,
                    "Original Ecom Customer",
                    "India",
                    test_valid_from
                )

                insert_initial_customer(
                    conn,
                    "saas",
                    UNCHANGED_SAAS_ID,
                    "Unchanged SaaS Account",
                    "India",
                    test_valid_from
                )

                insert_initial_customer(
                    conn,
                    "saas",
                    DELETED_SAAS_ID,
                    "Deleted SaaS Account",
                    "India",
                    test_valid_from
                )

                print("Initial test records inserted.")

                # Save the original surrogate key for the unchanged
                # customer so we can verify it remains unchanged.
                original_unchanged_sk = conn.execute(
                    text("""
                        SELECT customer_sk
                        FROM mart.dim_customer
                        WHERE source_system = 'saas'
                          AND source_customer_id = :customer_id
                          AND is_current = TRUE;
                    """),
                    {"customer_id": UNCHANGED_SAAS_ID}
                ).scalar_one()

                # --------------------------------------------------
                # 2. Prepare incoming customer scenarios
                # --------------------------------------------------

                incoming_customers = pd.DataFrame([
                    {
                        "source_system": "ecom",
                        "source_customer_id": NEW_ECOM_ID,
                        "customer_name": "New Test Customer",
                        "email": "new@example.com",
                        "country": "India",
                        "city": "Raipur",
                        "industry": None,
                        "employee_count": None,
                        "account_type": None,
                        "lifecycle_stage": "New",
                        "acquisition_channel": "Organic",
                        "valid_from": pd.Timestamp(
                            "2026-02-01",
                            tz="UTC"
                        ),
                        "valid_to": None,
                        "is_current": True
                    },
                    {
                        "source_system": "ecom",
                        "source_customer_id": CHANGED_ECOM_ID,
                        "customer_name": "Updated Ecom Customer",
                        "email": None,
                        "country": "India",
                        "city": None,
                        "industry": None,
                        "employee_count": None,
                        "account_type": None,
                        "lifecycle_stage": None,
                        "acquisition_channel": None,
                        "valid_from": test_valid_from,
                        "valid_to": None,
                        "is_current": True
                    },
                    {
                        "source_system": "saas",
                        "source_customer_id": UNCHANGED_SAAS_ID,
                        "customer_name": "Unchanged SaaS Account",
                        "email": None,
                        "country": "India",
                        "city": None,
                        "industry": None,
                        "employee_count": None,
                        "account_type": None,
                        "lifecycle_stage": None,
                        "acquisition_channel": None,
                        "valid_from": test_valid_from,
                        "valid_to": None,
                        "is_current": True
                    }
                ])

                deleted_identities = {
                    ("saas", DELETED_SAAS_ID)
                }

                print(
                    "Prepared NEW, CHANGED, UNCHANGED "
                    "and DELETED scenarios."
                )

                # --------------------------------------------------
                # 3. Execute the incremental SCD2 transformation
                # --------------------------------------------------

                transformation_result = (
                    apply_affected_customer_scd2_in_transaction(
                        conn,
                        incoming_customers,
                        deleted_identities=deleted_identities
                    )
                )

                key_changes = transformation_result["key_changes"]

                print("SCD2 transformation executed.")
                print(
                    f"NEW: {len(transformation_result['new'])}, "
                    f"CHANGED: {len(transformation_result['changed'])}, "
                    f"UNCHANGED: {len(transformation_result['unchanged'])}, "
                    f"DELETED: {len(transformation_result['deleted'])}"
                )
                print(
                    f"Surrogate-key changes recorded: {len(key_changes)}"
                )

                # --------------------------------------------------
                # 4. Verify the resulting dimension records
                # --------------------------------------------------

                result = conn.execute(
                    text("""
                        SELECT
                            source_system,
                            source_customer_id,
                            customer_sk,
                            customer_name,
                            valid_from,
                            valid_to,
                            is_current
                        FROM mart.dim_customer
                        WHERE
                            (source_system = 'ecom'
                             AND source_customer_id IN (
                                 :new_id, :changed_id
                             ))
                            OR
                            (source_system = 'saas'
                             AND source_customer_id IN (
                                 :unchanged_id, :deleted_id
                             ))
                        ORDER BY
                            source_system,
                            source_customer_id,
                            valid_from;
                    """),
                    {
                        "new_id": NEW_ECOM_ID,
                        "changed_id": CHANGED_ECOM_ID,
                        "unchanged_id": UNCHANGED_SAAS_ID,
                        "deleted_id": DELETED_SAAS_ID
                    }
                ).mappings().all()

                print("\nDimension records after transformation:")

                for row in result:
                    print(dict(row))

                # --------------------------------------------------
                # 5. Assert expected SCD2 outcomes
                # --------------------------------------------------

                new_rows = [
                    row for row in result
                    if row["source_system"] == "ecom"
                    and row["source_customer_id"] == NEW_ECOM_ID
                ]

                changed_rows = [
                    row for row in result
                    if row["source_system"] == "ecom"
                    and row["source_customer_id"] == CHANGED_ECOM_ID
                ]

                unchanged_rows = [
                    row for row in result
                    if row["source_system"] == "saas"
                    and row["source_customer_id"] == UNCHANGED_SAAS_ID
                ]

                deleted_rows = [
                    row for row in result
                    if row["source_system"] == "saas"
                    and row["source_customer_id"] == DELETED_SAAS_ID
                ]

                # NEW: one current record.
                assert len(new_rows) == 1
                assert new_rows[0]["is_current"] is True
                assert new_rows[0]["customer_name"] == "New Test Customer"

                # CHANGED: old version expired, new version current.
                assert len(changed_rows) == 2

                old_changed_rows = [
                    row for row in changed_rows
                    if row["is_current"] is False
                ]

                current_changed_rows = [
                    row for row in changed_rows
                    if row["is_current"] is True
                ]

                assert len(old_changed_rows) == 1
                assert len(current_changed_rows) == 1
                assert old_changed_rows[0]["customer_name"] == (
                    "Original Ecom Customer"
                )
                assert current_changed_rows[0]["customer_name"] == (
                    "Updated Ecom Customer"
                )
                assert old_changed_rows[0]["valid_to"] is not None
                assert (
                    old_changed_rows[0]["customer_sk"]
                    != current_changed_rows[0]["customer_sk"]
                )

                # UNCHANGED: existing record and surrogate key preserved.
                assert len(unchanged_rows) == 1
                assert unchanged_rows[0]["is_current"] is True
                assert (
                    unchanged_rows[0]["customer_sk"]
                    == original_unchanged_sk
                )

                # DELETED: existing version expired, not physically deleted.
                assert len(deleted_rows) == 1
                assert deleted_rows[0]["is_current"] is False
                assert deleted_rows[0]["valid_to"] is not None

                # Three identities should have surrogate-key changes:
                # NEW, CHANGED and DELETED. UNCHANGED should not.
                assert len(key_changes) == 3

                print("\nAll four SCD2 scenario assertions passed.")

            finally:
                # Always roll back synthetic setup and transformation data.
                if transaction.is_active:
                    transaction.rollback()

        # --------------------------------------------------
        # 6. Verify rollback outside the transaction
        # --------------------------------------------------

        with test_engine.connect() as conn:

            persisted_count = conn.execute(
                text("""
                    SELECT COUNT(*)
                    FROM mart.dim_customer
                    WHERE
                        (source_system = 'ecom'
                         AND source_customer_id IN (
                             :new_id, :changed_id
                         ))
                        OR
                        (source_system = 'saas'
                         AND source_customer_id IN (
                             :unchanged_id, :deleted_id
                         ));
                """),
                {
                    "new_id": NEW_ECOM_ID,
                    "changed_id": CHANGED_ECOM_ID,
                    "unchanged_id": UNCHANGED_SAAS_ID,
                    "deleted_id": DELETED_SAAS_ID
                }
            ).scalar_one()

        assert persisted_count == 0

        print("Rollback verified: no synthetic records persisted.")
        print("Customer SCD2 rollback test completed successfully.")

    finally:
        # Dispose of the engine even if a query or assertion fails.
        test_engine.dispose()


if __name__ == "__main__":
    run_rollback_test()
