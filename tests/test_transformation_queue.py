from sqlalchemy import text

from src.db import get_target_engine
from src.transform.consumer import (
    CONSUMER_LOCK_ID,
    fetch_pending_changes,
    group_changes,
    mark_changes_processed,
)

engine = get_target_engine()

test_change_id = None

try:
    with engine.connect() as conn:
        transaction = conn.begin()

        try:
            conn.execute(
                text("SELECT pg_advisory_xact_lock(:lock_id)"),
                {"lock_id": CONSUMER_LOCK_ID}
            )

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
                        'customers',
                        '{"customer_id": 987654321}'::jsonb,
                        'INSERT'
                    )
                    RETURNING change_id
                """)
            )

            test_change_id = result.scalar_one()

            print(f"Temporary queue event inserted: {test_change_id}")

            changes = fetch_pending_changes(conn)

            assert len(changes) == 1
            assert changes[0]["change_id"] == test_change_id

            print("Queue fetch assertion passed.")

            grouped = group_changes(changes)

            assert grouped[("ecom", "customers")] == {987654321}

            print("Queue grouping assertion passed.")

            updated = mark_changes_processed(
                conn,
                [test_change_id]
            )

            assert updated == 1

            print("Queue acknowledgement assertion passed.")

        finally:
            transaction.rollback()
            print("Test transaction rolled back.")

    with engine.connect() as conn:
        persisted = conn.execute(
            text("""
                SELECT COUNT(*)
                FROM control.transformation_changes
                WHERE change_id = :change_id
            """),
            {"change_id": test_change_id}
        ).scalar_one()

        assert persisted == 0

        print("Rollback verified: no test queue event persisted.")

finally:
    engine.dispose()