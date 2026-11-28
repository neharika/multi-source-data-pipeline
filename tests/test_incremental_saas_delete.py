
from contextlib import contextmanager

from sqlalchemy import text

from src.db import get_target_engine
import src.transform.consumer as consumer


engine = get_target_engine()

TEST_EVENT_ID = 1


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
    print("Starting SaaS DELETE integration test...")

    with engine.connect() as conn:
        transaction = conn.begin()

        try:
            original_engine = consumer.engine
            consumer.engine = TransactionBoundEngine(conn)

            try:
                # 1. Delete the raw SaaS subscription event.
                conn.execute(
                    text("""
                        DELETE FROM raw_saas.subscription_events
                        WHERE event_id = :event_id
                    """),
                    {"event_id": TEST_EVENT_ID}
                )

                print("Raw SaaS subscription event deleted.")

                # 2. Insert its transformation DELETE event.
                change_id = conn.execute(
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
                            'DELETE'
                        )
                        RETURNING change_id
                    """),
                    {
                        "primary_key": '{"event_id": 1}'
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
                assert summary["facts"]["saas_upserted"] == 0
                assert summary["facts"]["saas_deleted"] == 1

                print("Consumer summary assertions passed.")

                # 4. Verify the mart fact was deleted.
                fact_count = conn.execute(
                    text("""
                        SELECT COUNT(*)
                        FROM mart.fact_subscription_events
                        WHERE event_id = :event_id
                    """),
                    {"event_id": TEST_EVENT_ID}
                ).scalar_one()

                assert fact_count == 0

                print("Mart fact deletion verified.")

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

                print("Queue acknowledgement verified.")

            finally:
                consumer.engine = original_engine

        finally:
            transaction.rollback()
            print("\nTest transaction rolled back.")

    # 6. Verify rollback restored both records.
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
                  AND primary_key = '{"event_id": 1}'::jsonb
            """)
        ).scalar_one()

        assert raw_count == 1
        assert fact_count == 1
        assert queue_count == 0

        print("Rollback verified: raw SaaS event restored.")
        print("Rollback verified: mart fact restored.")
        print("Rollback verified: queue event absent.")

    engine.dispose()
    print("\nSaaS DELETE integration test completed.")


if __name__ == "__main__":
    main()
