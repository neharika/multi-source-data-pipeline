from contextlib import contextmanager

from sqlalchemy import text

from src.db import get_target_engine
import src.transform.consumer as consumer


engine = get_target_engine()

TEST_CUSTOMER_ID = 371
TEST_ORDER_ID = 987654330
TEST_ORDER_NUMBER = "M4_TEST_987654330"
TEST_CITY = "M4_Test_City"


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
    print("Starting customer-change integration test...")

    with engine.connect() as conn:
        transaction = conn.begin()

        try:
            original_engine = consumer.engine
            consumer.engine = TransactionBoundEngine(conn)

            try:
                # 1. Change a tracked customer attribute.
                conn.execute(
                    text("""
                        UPDATE raw_ecom.customers
                        SET city = :city
                        WHERE customer_id = :customer_id
                    """),
                    {
                        "city": TEST_CITY,
                        "customer_id": TEST_CUSTOMER_ID,
                    }
                )

                print("Customer city updated in test transaction.")

                # 2. Insert the customer UPDATE event.
                customer_event_id = conn.execute(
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
                            'UPDATE'
                        )
                        RETURNING change_id
                    """),
                    {
                        "primary_key": '{"customer_id": 371}'
                    }
                ).scalar_one()

                print(
                    f"Customer queue event inserted: {customer_event_id}"
                )

                # 3. Insert a synthetic order for the same customer.
                # Its timestamp is safely after the new SCD2 version.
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
                            NOW() + INTERVAL '1 day',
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
                        FROM raw_ecom.orders
                        WHERE order_id = 39513
                    """),
                    {
                        "test_order_id": TEST_ORDER_ID,
                        "test_order_number": TEST_ORDER_NUMBER,
                    }
                )

                print("Synthetic future order inserted.")

                # 4. Insert its order INSERT event.
                order_event_id = conn.execute(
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
                        "primary_key": '{"order_id": 987654330}'
                    }
                ).scalar_one()

                print(f"Order queue event inserted: {order_event_id}")

                # 5. Run the actual consumer.
                summary = consumer.run_incremental_transformations(
                    batch_size=100
                )

                print("\nConsumer summary:")
                print(summary)

                assert summary["queue_events"] == 2
                assert summary["customers"]["changed"] == 1
                assert summary["facts"]["ecom_upserted"] >= 1

                print("Consumer summary assertions passed.")

                # 6. Verify the previous SCD2 version was expired.
                old_version = conn.execute(
                    text("""
                        SELECT
                            customer_sk,
                            city,
                            valid_to,
                            is_current
                        FROM mart.dim_customer
                        WHERE source_system = 'ecom'
                          AND source_customer_id = '371'
                          AND customer_sk = 4248
                    """)
                ).mappings().one()

                assert old_version["city"] == "Pune"
                assert old_version["valid_to"] is not None
                assert old_version["is_current"] is False

                print("Old SCD2 version expiration verified.")

                # 7. Verify the new current SCD2 version.
                new_version = conn.execute(
                    text("""
                        SELECT
                            customer_sk,
                            city,
                            valid_from,
                            valid_to,
                            is_current
                        FROM mart.dim_customer
                        WHERE source_system = 'ecom'
                          AND source_customer_id = '371'
                          AND is_current = TRUE
                    """)
                ).mappings().one()

                assert new_version["city"] == TEST_CITY
                assert new_version["customer_sk"] != 4248
                assert new_version["valid_to"] is None

                new_customer_sk = new_version["customer_sk"]

                assert old_version["valid_to"] == new_version["valid_from"]

                print("New SCD2 version verified.")
                print(dict(new_version))

                # 8. Existing historical order must retain old customer_sk.
                historical_fact = conn.execute(
                    text("""
                        SELECT order_id, customer_sk
                        FROM mart.fact_orders
                        WHERE order_id = 39513
                    """)
                ).mappings().one()

                assert historical_fact["customer_sk"] == 4248

                print("Historical fact key preservation verified.")
                print(dict(historical_fact))

                # 9. Future synthetic order must use the new customer_sk.
                future_fact = conn.execute(
                    text("""
                        SELECT order_id, customer_sk, created_at
                        FROM mart.fact_orders
                        WHERE order_id = :order_id
                    """),
                    {"order_id": TEST_ORDER_ID}
                ).mappings().one()

                assert future_fact["customer_sk"] == new_customer_sk

                print("Future fact key assignment verified.")
                print(dict(future_fact))

                # 10. Both queue events must be acknowledged.
                queue_statuses = conn.execute(
                    text("""
                        SELECT
                            change_id,
                            processing_status,
                            attempts,
                            last_error
                        FROM control.transformation_changes
                        WHERE change_id IN (:customer_event, :order_event)
                        ORDER BY change_id
                    """),
                    {
                        "customer_event": customer_event_id,
                        "order_event": order_event_id,
                    }
                ).mappings().all()

                assert len(queue_statuses) == 2

                for event in queue_statuses:
                    assert event["processing_status"] == "PROCESSED"
                    assert event["attempts"] == 0
                    assert event["last_error"] is None

                print("Both queue acknowledgements verified.")

            finally:
                consumer.engine = original_engine

        finally:
            transaction.rollback()
            print("\nTest transaction rolled back.")

    # 11. Verify that no test changes persisted.
    with engine.connect() as conn:
        raw_city = conn.execute(
            text("""
                SELECT city
                FROM raw_ecom.customers
                WHERE customer_id = :customer_id
            """),
            {"customer_id": TEST_CUSTOMER_ID}
        ).scalar_one()

        raw_order_count = conn.execute(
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

        test_dimension_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM mart.dim_customer
                WHERE source_system = 'ecom'
                  AND source_customer_id = '371'
                  AND city = :city
            """),
            {"city": TEST_CITY}
        ).scalar_one()

        queue_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM control.transformation_changes
                WHERE (
                    source_schema = 'ecom'
                    AND table_name = 'customers'
                    AND primary_key = '{"customer_id": 371}'::jsonb
                )
                OR (
                    source_schema = 'ecom'
                    AND table_name = 'orders'
                    AND primary_key = '{"order_id": 987654330}'::jsonb
                )
            """)
        ).scalar_one()

        assert raw_city == "Pune"
        assert raw_order_count == 0
        assert fact_count == 0
        assert test_dimension_count == 0
        assert queue_count == 0

        print("Rollback verified: customer city restored.")
        print("Rollback verified: synthetic raw order absent.")
        print("Rollback verified: synthetic fact absent.")
        print("Rollback verified: synthetic dimension version absent.")
        print("Rollback verified: both queue events absent.")

    engine.dispose()
    print("\nCustomer-change integration test completed successfully.")


if __name__ == "__main__":
    main()
