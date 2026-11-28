from contextlib import contextmanager

from sqlalchemy import text

from src.db import get_target_engine
import src.transform.consumer as consumer


engine = get_target_engine()

TEST_ORDER_ID = 987654329
TEST_ORDER_NUMBER = "M4_TEST_987654329"


@contextmanager
def existing_transaction(conn):
    """
    Let the consumer use the test's outer transaction.
    Do not commit independently.
    """
    yield conn


class TransactionBoundEngine:
    def __init__(self, conn):
        self.conn = conn

    def begin(self):
        return existing_transaction(self.conn)


def main():
    print("Starting incremental consumer integration test...")

    with engine.connect() as conn:
        transaction = conn.begin()

        try:
            # Make the consumer use this test connection.
            original_engine = consumer.engine
            consumer.engine = TransactionBoundEngine(conn)

            try:
                # 1. Clone the existing source order.
                conn.execute(
                    text("""
                        INSERT INTO raw_ecom.orders (
                            order_id,
                            order_number,
                            created_at,
                            customer_id,
                            session_id,
                            cart_id,
                            price_list_id,
                            status,
                            subtotal,
                            discount,
                            tax,
                            shipping_fee,
                            total,
                            payment_status,
                            shipping_address_id,
                            billing_address_id,
                            applied_coupon_id,
                            applied_promo_id
                        )
                        SELECT
                            :test_order_id,
                            :test_order_number,
                            created_at,
                            customer_id,
                            session_id,
                            cart_id,
                            price_list_id,
                            status,
                            subtotal,
                            discount,
                            tax,
                            shipping_fee,
                            80998.10,
                            payment_status,
                            shipping_address_id,
                            billing_address_id,
                            applied_coupon_id,
                            applied_promo_id
                        FROM raw_ecom.orders
                        WHERE order_id = 1
                    """),
                    {
                        "test_order_id": TEST_ORDER_ID,
                        "test_order_number": TEST_ORDER_NUMBER,
                    }
                )

                print("Synthetic raw order inserted.")

                # 2. Insert its transformation event.
                result = conn.execute(
                    text("""
                        INSERT INTO control.transformation_changes (
                            source_schema,
                            table_name,
                            primary_key,
                            change_type
                        )
                        VALUES (
                            'ecom',
                            'orders',
                            CAST(:primary_key AS jsonb),
                            'INSERT'
                        )
                        RETURNING change_id
                    """),
                    {
                        "primary_key": (
                            '{"order_id": 987654329}'
                        )
                    }
                )

                change_id = result.scalar_one()

                print(f"Queue event inserted: {change_id}")

                # 3. Run the actual consumer.
                summary = consumer.run_incremental_transformations(
                    batch_size=100
                )

                print("\nConsumer summary:")
                print(summary)

                assert summary["queue_events"] == 1
                assert summary["facts"]["ecom_upserted"] == 1
                assert summary["facts"]["ecom_deleted"] == 0

                print("Consumer summary assertions passed.")

                # 4. Verify the mart fact.
                fact = conn.execute(
                    text("""
                        SELECT
                            order_id,
                            customer_sk,
                            total
                        FROM mart.fact_orders
                        WHERE order_id = :order_id
                    """),
                    {"order_id": TEST_ORDER_ID}
                ).mappings().one_or_none()

                assert fact is not None
                assert fact["customer_sk"] == 5765
                assert float(fact["total"]) == 80998.10

                print("Mart fact assertion passed.")
                print(dict(fact))

                # 5. Verify queue acknowledgement.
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

                print("Queue acknowledgement assertion passed.")

            finally:
                consumer.engine = original_engine

        finally:
            transaction.rollback()
            print("\nTest transaction rolled back.")

    # 6. Verify nothing persisted.
    with engine.connect() as conn:
        raw_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM raw_ecom.orders
                WHERE order_id = :order_id
            """),
            {"order_id": TEST_ORDER_ID}
        ).scalar_one()

        fact_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM mart.fact_orders
                WHERE order_id = :order_id
            """),
            {"order_id": TEST_ORDER_ID}
        ).scalar_one()

        queue_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM control.transformation_changes
                WHERE source_schema = 'ecom'
                  AND table_name = 'orders'
                  AND primary_key = '{"order_id": 987654329}'::jsonb
            """)
        ).scalar_one()

        assert raw_count == 0
        assert fact_count == 0
        assert queue_count == 0

        print("Rollback verified: raw order absent.")
        print("Rollback verified: mart fact absent.")
        print("Rollback verified: queue event absent.")

    engine.dispose()
    print("\nIncremental consumer integration test completed.")


if __name__ == "__main__":
    main()