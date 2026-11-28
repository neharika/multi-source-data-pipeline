
from contextlib import contextmanager

from sqlalchemy import text

from src.db import get_target_engine
import src.transform.consumer as consumer


engine = get_target_engine()

TEST_CUSTOMER_ID = 1
TEST_CUSTOMER_SK = 3878


@contextmanager
def existing_transaction(conn):
    """Let the consumer use the test's outer transaction."""
    yield conn


class TransactionBoundEngine:
    def __init__(self, conn):
        self.conn = conn

    def begin(self):
        return existing_transaction(self.conn)


def main():
    print("Starting E-commerce customer DELETE integration test...")

    with engine.connect() as conn:
        transaction = conn.begin()

        try:
            original_engine = consumer.engine
            consumer.engine = TransactionBoundEngine(conn)

            try:
                # 1. Delete the raw source customer.
                conn.execute(
                    text("""
                        DELETE FROM raw_ecom.customers
                        WHERE customer_id = :customer_id
                    """),
                    {"customer_id": TEST_CUSTOMER_ID}
                )

                print("Raw E-commerce customer deleted.")

                # 2. Insert the customer DELETE event.
                change_id = conn.execute(
                    text("""
                        INSERT INTO control.transformation_changes (
                            source_schema,
                            table_name,
                            primary_key,
                            change_type
                        )
                        VALUES (
                            'ecom',
                            'customers',
                            CAST(:primary_key AS jsonb),
                            'DELETE'
                        )
                        RETURNING change_id
                    """),
                    {
                        "primary_key": '{"customer_id": 1}'
                    }
                ).scalar_one()

                print(f"DELETE queue event inserted: {change_id}")

                # 3. Run the actual consumer.
                summary = consumer.run_incremental_transformations(
                    batch_size=100
                )

                print("\nConsumer summary:")
                print(summary)

                assert summary["queue_events"] == 1
                assert summary["customers"]["deleted"] == 1
                assert summary["customers"]["new"] == 0
                assert summary["customers"]["changed"] == 0

                print("Consumer summary assertions passed.")

                # 4. Verify the current dimension version was expired.
                dimension_rows = conn.execute(
                    text("""
                        SELECT
                            customer_sk,
                            valid_from,
                            valid_to,
                            is_current
                        FROM mart.dim_customer
                        WHERE source_system = 'ecom'
                          AND source_customer_id = :customer_id
                        ORDER BY valid_from
                    """),
                    {"customer_id": TEST_CUSTOMER_ID}
                ).mappings().all()

                assert len(dimension_rows) == 1
                assert dimension_rows[0]["customer_sk"] == TEST_CUSTOMER_SK
                assert dimension_rows[0]["is_current"] is False
                assert dimension_rows[0]["valid_to"] is not None

                print("Customer SCD2 expiration verified.")
                print(f"Dimension history preserved: {len(dimension_rows)} row.")

                # 5. Verify all existing fact orders remain.
                fact_result = conn.execute(
                    text("""
                        SELECT
                            COUNT(*) AS fact_order_count,
                            COUNT(DISTINCT customer_sk) AS distinct_customer_keys
                        FROM mart.fact_orders
                        WHERE customer_sk = :customer_sk
                    """),
                    {"customer_sk": TEST_CUSTOMER_SK}
                ).mappings().one()

                assert fact_result["fact_order_count"] == 7
                assert fact_result["distinct_customer_keys"] == 1

                print("Historical fact preservation verified.")

                # 6. Verify queue acknowledgement.
                queue_status = conn.execute(
                    text("""
                        SELECT
                            processing_status,
                            attempts,
                            last_error
                        FROM control.transformation_changes
                        WHERE change_id = :change_id
                    """),
                    {"change_id": change_id}
                ).mappings().one()

                assert queue_status["processing_status"] == "PROCESSED"
                assert queue_status["attempts"] == 0
                assert queue_status["last_error"] is None

                print("Queue acknowledgement verified.")

            finally:
                consumer.engine = original_engine

        finally:
            transaction.rollback()
            print("\nTest transaction rolled back.")

    # 7. Verify rollback restored the source and dimension.
    with engine.connect() as conn:
        raw_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM raw_ecom.customers
                WHERE customer_id = :customer_id
            """),
            {"customer_id": TEST_CUSTOMER_ID}
        ).scalar_one()

        dimension_state = conn.execute(
            text("""
                SELECT
                    COUNT(*) AS row_count,
                    BOOL_AND(is_current) AS is_current,
                    BOOL_AND(valid_to IS NULL) AS valid_to_is_null
                FROM mart.dim_customer
                WHERE source_system = 'ecom'
                  AND source_customer_id = :customer_id
            """),
            {"customer_id": TEST_CUSTOMER_ID}
        ).mappings().one()

        fact_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM mart.fact_orders
                WHERE customer_sk = :customer_sk
            """),
            {"customer_sk": TEST_CUSTOMER_SK}
        ).scalar_one()

        queue_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM control.transformation_changes
                WHERE source_schema = 'ecom'
                  AND table_name = 'customers'
                  AND primary_key = '{"customer_id": 1}'::jsonb
            """)
        ).scalar_one()

        assert raw_count == 1
        assert dimension_state["row_count"] == 1
        assert dimension_state["is_current"] is True
        assert dimension_state["valid_to_is_null"] is True
        assert fact_count == 7
        assert queue_count == 0

        print("Rollback verified: raw customer restored.")
        print("Rollback verified: current dimension version restored.")
        print("Rollback verified: all seven fact orders preserved.")
        print("Rollback verified: queue event absent.")

    engine.dispose()
    print("\nCustomer DELETE integration test completed.")


if __name__ == "__main__":
    main()
