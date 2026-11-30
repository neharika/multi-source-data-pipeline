
import pandas as pd
from sqlalchemy import text

from src.db import get_target_engine
from src.transform.incremental import (
    apply_affected_fact_orders_in_transaction,
)

TEST_CUSTOMER_ID = 987654321

INSERT_ORDER_ID = 987654321
UPDATE_ORDER_ID = 987654322
DELETE_ORDER_ID = 987654323


def insert_test_customer(conn):
    """Insert a synthetic E-commerce customer for fact testing."""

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
                'ecom',
                :customer_id,
                'Incremental Fact Test Customer',
                'India',
                :valid_from,
                TRUE
            )
        """),
        {
            "customer_id": TEST_CUSTOMER_ID,
            "valid_from": pd.Timestamp("2026-01-01", tz="UTC"),
        },
    )

    return conn.execute(
        text("""
            SELECT customer_sk
            FROM mart.dim_customer
            WHERE source_system = 'ecom'
              AND source_customer_id = :customer_id
              AND is_current = TRUE
        """),
        {"customer_id": TEST_CUSTOMER_ID},
    ).scalar_one()


def make_fact_order(order_id, customer_sk, total):
    """Build one synthetic fact-order record."""

    return {
        "order_id": order_id,
        "customer_sk": customer_sk,
        "created_at": pd.Timestamp("2026-02-01", tz="UTC"),
        "status": "delivered",
        "payment_status": "paid",
        "subtotal": total,
        "discount": 0,
        "tax": 0,
        "shipping_fee": 0,
        "total": total,
    }


def run_rollback_test():

    print("\nStarting incremental fact-orders rollback test...")

    test_engine = get_target_engine()

    try:
        with test_engine.connect() as conn:

            transaction = conn.begin()

            try:
                # 1. Insert a synthetic customer dimension record.
                customer_sk = insert_test_customer(conn)

                print(
                    f"Synthetic customer inserted. customer_sk={customer_sk}"
                )

                # 2. Insert initial fact orders for UPDATE and DELETE tests.
                initial_orders = pd.DataFrame([
                    make_fact_order(
                        UPDATE_ORDER_ID,
                        customer_sk,
                        200,
                    ),
                    make_fact_order(
                        DELETE_ORDER_ID,
                        customer_sk,
                        300,
                    ),
                ])

                conn.execute(
                    text("""
                        INSERT INTO mart.fact_orders (
                            order_id,
                            customer_sk,
                            created_at,
                            status,
                            payment_status,
                            subtotal,
                            discount,
                            tax,
                            shipping_fee,
                            total
                        )
                        VALUES (
                            :order_id,
                            :customer_sk,
                            :created_at,
                            :status,
                            :payment_status,
                            :subtotal,
                            :discount,
                            :tax,
                            :shipping_fee,
                            :total
                        )
                    """),
                    initial_orders.to_dict(orient="records"),
                )

                print("Initial UPDATE and DELETE fact records inserted.")

                # 3. Prepare INSERT and UPDATE scenarios.
                affected_orders = pd.DataFrame([
                    make_fact_order(
                        INSERT_ORDER_ID,
                        customer_sk,
                        100,
                    ),
                    make_fact_order(
                        UPDATE_ORDER_ID,
                        customer_sk,
                        250,
                    ),
                ])

                # 4. Apply incremental fact transformation.
                result = apply_affected_fact_orders_in_transaction(
                    conn,
                    affected_orders,
                    deleted_order_ids={DELETE_ORDER_ID},
                )

                print("\nTransformation result:")
                print(result)

                # 5. Verify the resulting fact records.
                result_rows = conn.execute(
                    text("""
                        SELECT
                            order_id,
                            customer_sk,
                            total
                        FROM mart.fact_orders
                        WHERE order_id IN (
                            :insert_id,
                            :update_id,
                            :delete_id
                        )
                        ORDER BY order_id
                    """),
                    {
                        "insert_id": INSERT_ORDER_ID,
                        "update_id": UPDATE_ORDER_ID,
                        "delete_id": DELETE_ORDER_ID,
                    },
                ).mappings().all()

                result_by_id = {
                    row["order_id"]: row
                    for row in result_rows
                }

                # INSERT: new fact record exists.
                assert INSERT_ORDER_ID in result_by_id
                assert float(result_by_id[INSERT_ORDER_ID]["total"]) == 100

                # UPDATE: existing fact record has the new total.
                assert UPDATE_ORDER_ID in result_by_id
                assert float(result_by_id[UPDATE_ORDER_ID]["total"]) == 250

                # DELETE: fact record no longer exists.
                assert DELETE_ORDER_ID not in result_by_id

                # Verify transformation counts.
                assert result == {
                    "upserted": 2,
                    "deleted": 1,
                }

                print("INSERT assertion passed.")
                print("UPDATE assertion passed.")
                print("DELETE assertion passed.")
                print("Transformation count assertions passed.")

            finally:
                if transaction.is_active:
                    transaction.rollback()

        # 6. Verify rollback outside the transaction.
        with test_engine.connect() as conn:

            persisted_orders = conn.execute(
                text("""
                    SELECT COUNT(*)
                    FROM mart.fact_orders
                    WHERE order_id IN (
                        :insert_id,
                        :update_id,
                        :delete_id
                    )
                """),
                {
                    "insert_id": INSERT_ORDER_ID,
                    "update_id": UPDATE_ORDER_ID,
                    "delete_id": DELETE_ORDER_ID,
                },
            ).scalar_one()

            persisted_customer = conn.execute(
                text("""
                    SELECT COUNT(*)
                    FROM mart.dim_customer
                    WHERE source_system = 'ecom'
                      AND source_customer_id = :customer_id
                """),
                {"customer_id": TEST_CUSTOMER_ID},
            ).scalar_one()

        assert persisted_orders == 0
        assert persisted_customer == 0

        print("Rollback verified: no synthetic fact records persisted.")
        print("Rollback verified: no synthetic customer persisted.")
        print("Incremental fact-orders rollback test completed successfully.")

    finally:
        test_engine.dispose()


if __name__ == "__main__":
    run_rollback_test()
