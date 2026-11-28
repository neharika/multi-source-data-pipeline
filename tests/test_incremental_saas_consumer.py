from contextlib import contextmanager

from sqlalchemy import text

from src.db import get_target_engine
import src.transform.consumer as consumer


engine = get_target_engine()

TEST_EVENT_ID = 987654329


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
    print("Starting incremental SaaS consumer integration test...")

    with engine.connect() as conn:
        transaction = conn.begin()

        try:
            original_engine = consumer.engine
            consumer.engine = TransactionBoundEngine(conn)

            try:
                # 1. Clone an existing SaaS subscription event.
                conn.execute(
                    text("""
                        INSERT INTO raw_saas.subscription_events (
                            event_id,
                            subscription_id,
                            user_id,
                            event_type,
                            event_time,
                            from_plan,
                            to_plan,
                            mrr_delta,
                            account_id,
                            actor_user_id,
                            seats_delta
                        )
                        SELECT
                            :test_event_id,
                            subscription_id,
                            user_id,
                            event_type,
                            event_time,
                            from_plan,
                            to_plan,
                            88.88,
                            account_id,
                            actor_user_id,
                            seats_delta
                        FROM raw_saas.subscription_events
                        WHERE event_id = 1
                    """),
                    {"test_event_id": TEST_EVENT_ID}
                )

                print("Synthetic SaaS source event inserted.")

                # 2. Create its transformation queue event.
                result = conn.execute(
                    text("""
                        INSERT INTO control.transformation_changes (
                            source_schema,
                            table_name,
                            primary_key,
                            change_type
                        )
                        VALUES (
                            'saas',
                            'subscription_events',
                            CAST(:primary_key AS jsonb),
                            'INSERT'
                        )
                        RETURNING change_id
                    """),
                    {
                        "primary_key": (
                            '{"event_id": 987654329}'
                        )
                    }
                )

                change_id = result.scalar_one()

                print(f"Queue event inserted: {change_id}")

                # 3. Run the actual incremental consumer.
                summary = consumer.run_incremental_transformations(
                    batch_size=100
                )

                print("\nConsumer summary:")
                print(summary)

                assert summary["queue_events"] == 1
                assert summary["facts"]["saas_upserted"] == 1
                assert summary["facts"]["saas_deleted"] == 0

                print("Consumer summary assertions passed.")

                # 4. Verify the mart fact.
                fact = conn.execute(
                    text("""
                        SELECT
                        event_id,
                        customer_sk,
                        subscription_id,
                        mrr_delta
                        FROM mart.fact_subscription_events
                        WHERE event_id = :event_id
                    """),
                    {"event_id": TEST_EVENT_ID}
                ).mappings().one_or_none()

                assert fact is not None
                assert fact["customer_sk"] == 14066
                assert float(fact["mrr_delta"]) == 88.88

                print("SaaS mart fact assertion passed.")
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
                FROM raw_saas.subscription_events
                WHERE event_id = :event_id
            """),
            {"event_id": TEST_EVENT_ID}
        ).scalar_one()

        fact_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM mart.fact_subscription_events
                WHERE event_id = :event_id
            """),
            {"event_id": TEST_EVENT_ID}
        ).scalar_one()

        queue_count = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM control.transformation_changes
                WHERE source_schema = 'saas'
                  AND table_name = 'subscription_events'
                  AND primary_key = '{"event_id": 987654329}'::jsonb
            """)
        ).scalar_one()

        assert raw_count == 0
        assert fact_count == 0
        assert queue_count == 0

        print("Rollback verified: raw SaaS event absent.")
        print("Rollback verified: SaaS mart fact absent.")
        print("Rollback verified: queue event absent.")

    engine.dispose()
    print("\nIncremental SaaS consumer integration test completed.")


if __name__ == "__main__":
    main()
