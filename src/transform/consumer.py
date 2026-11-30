import pandas as pd
from sqlalchemy import bindparam, text

from src.db import get_target_engine
from src.transform.incremental import (
    apply_affected_customer_scd2_in_transaction,
    apply_affected_ecom_facts_in_transaction,
    apply_affected_saas_facts_in_transaction,
    get_affected_first_order_dates,
    read_affected_ecom_customers,
    read_affected_saas_accounts,
    standardize_affected_customers,
)

CONSUMER_LOCK_ID = 741202611

KEY_COLUMNS = {
    ("ecom", "customers"): "customer_id",
    ("saas", "accounts"): "account_id",
    ("ecom", "orders"): "order_id",
    ("saas", "subscription_events"): "event_id",
}

def fetch_pending_changes(conn, batch_size=1000):
    """
    Retrieve a batch of pending or failed transformation events.

    The caller must already hold the transformation-consumer
    advisory transaction lock.
    """

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    result = conn.execute(
        text("""
            SELECT
                change_id,
                source_schema,
                table_name,
                primary_key,
                change_type
            FROM control.transformation_changes
            WHERE processing_status IN ('PENDING', 'FAILED')
            ORDER BY change_id
            LIMIT :batch_size
            FOR UPDATE
        """),
        {"batch_size": batch_size}
    )

    return [dict(row) for row in result.mappings().all()]

def group_changes(changes):
    """
    Group queued changes by source table and collect affected primary keys.
    """

    grouped = {
        source_table: set()
        for source_table in KEY_COLUMNS
    }

    for change in changes:
        source_table = (
            change["source_schema"],
            change["table_name"]
        )

        if source_table not in KEY_COLUMNS:
            raise ValueError(
                f"Unsupported transformation source: {source_table}"
            )

        primary_key = change["primary_key"]

        if not isinstance(primary_key, dict):
            raise TypeError(
                f"Expected a dictionary primary key for {source_table}, "
                f"received {type(primary_key).__name__}"
            )

        key_column = KEY_COLUMNS[source_table]

        if key_column not in primary_key:
            raise ValueError(
                f"Missing primary-key field '{key_column}' "
                f"for {source_table}: {primary_key}"
            )

        key_value = primary_key[key_column]

        if key_value is None:
            raise ValueError(
                f"Null primary-key value for {source_table}"
            )

        grouped[source_table].add(key_value)

    return grouped

def process_customer_changes(conn, grouped):
    """
    Reconcile affected E-commerce customers and SaaS accounts
    into the SCD Type 2 customer dimension.
    """

    ecom_customer_ids = grouped[("ecom", "customers")]
    saas_account_ids = grouped[("saas", "accounts")]

    if not ecom_customer_ids and not saas_account_ids:
        return {
            "new": 0,
            "changed": 0,
            "unchanged": 0,
            "deleted": 0,
            "key_changes": [],
            "changed_ecom_ids": set(),
            "changed_saas_ids": set(),
        }

    # Read current raw customer records.

    ecom_customers = (
        read_affected_ecom_customers(conn, ecom_customer_ids)
        if ecom_customer_ids
        else pd.DataFrame()
    )

    saas_accounts = (
        read_affected_saas_accounts(conn, saas_account_ids)
        if saas_account_ids
        else pd.DataFrame()
    )

    first_orders = (
        get_affected_first_order_dates(conn, ecom_customer_ids)
        if ecom_customer_ids
        else pd.DataFrame(columns=["customer_id", "first_order_at"])
    )

    # Identify customer records that no longer exist in raw tables.

    existing_ecom_ids = (
        set(ecom_customers["customer_id"])
        if not ecom_customers.empty
        else set()
    )

    existing_saas_ids = (
        set(saas_accounts["account_id"])
        if not saas_accounts.empty
        else set()
    )

    deleted_identities = {
        ("ecom", customer_id)
        for customer_id in ecom_customer_ids - existing_ecom_ids
    }

    deleted_identities.update({
        ("saas", account_id)
        for account_id in saas_account_ids - existing_saas_ids
    })

    # Standardize the current raw records.

    incoming_customers = standardize_affected_customers(
        ecom_customers,
        saas_accounts,
        first_orders
    )

    # Preserve the expected schema when all affected records were deleted.

    if incoming_customers.empty:
        incoming_customers = pd.DataFrame(columns=[
            "source_system",
            "source_customer_id",
            "customer_name",
            "email",
            "country",
            "city",
            "industry",
            "employee_count",
            "account_type",
            "lifecycle_stage",
            "acquisition_channel",
            "valid_from",
            "valid_to",
            "is_current",
        ])

    # Apply SCD Type 2 changes.

    result = apply_affected_customer_scd2_in_transaction(
        conn,
        incoming_customers,
        deleted_identities=deleted_identities
    )

    # Identify customers whose dimension surrogate keys changed.

    changed_ecom_ids = {
        change["source_customer_id"]
        for change in result["key_changes"]
        if change["source_system"] == "ecom"
    }

    changed_saas_ids = {
        change["source_customer_id"]
        for change in result["key_changes"]
        if change["source_system"] == "saas"
    }

    return {
        "new": len(result["new"]),
        "changed": len(result["changed"]),
        "unchanged": len(result["unchanged"]),
        "deleted": len(result["deleted"]),
        "key_changes": result["key_changes"],
        "changed_ecom_ids": changed_ecom_ids,
        "changed_saas_ids": changed_saas_ids,
    }

def process_fact_changes(conn, grouped, customer_result):
    """
    Reconcile affected E-commerce orders and SaaS subscription events
    using the latest raw records and customer dimension keys.
    """

    # --- E-commerce fact orders ---

    ecom_result = apply_affected_ecom_facts_in_transaction(
        conn,
        affected_order_ids=grouped[("ecom", "orders")],
        affected_customer_ids=customer_result["changed_ecom_ids"]
    )

    # --- SaaS subscription-event facts ---

    saas_result = apply_affected_saas_facts_in_transaction(
        conn,
        affected_event_ids=grouped[("saas", "subscription_events")],
        affected_account_ids=customer_result["changed_saas_ids"]
    )

    return {
        "ecom_upserted": ecom_result["upserted"],
        "ecom_deleted": ecom_result["deleted"],
        "saas_upserted": saas_result["upserted"],
        "saas_deleted": saas_result["deleted"],
    }

def mark_changes_processed(conn, change_ids):
    """
    Mark queue events as processed after successful transformations.
    """

    if not change_ids:
        return 0

    statement = text("""
        UPDATE control.transformation_changes
        SET
            processing_status = 'PROCESSED',
            processed_at = NOW(),
            last_error = NULL
        WHERE change_id IN :change_ids
          AND processing_status IN ('PENDING', 'FAILED')
    """).bindparams(
        bindparam("change_ids", expanding=True)
    )

    result = conn.execute(
        statement,
        {"change_ids": list(change_ids)}
    )

    if result.rowcount != len(change_ids):
        raise RuntimeError(
            "Queue acknowledgement mismatch: "
            f"expected {len(change_ids)}, updated {result.rowcount}."
        )

    return result.rowcount


def mark_changes_failed(conn, change_ids, error):
    """
    Mark queue events as failed after a transformation error.
    """

    if not change_ids:
        return 0

    statement = text("""
        UPDATE control.transformation_changes
        SET
            processing_status = 'FAILED',
            attempts = attempts + 1,
            last_error = :error,
            processed_at = NULL
        WHERE change_id IN :change_ids
          AND processing_status IN ('PENDING', 'FAILED')
    """).bindparams(
        bindparam("change_ids", expanding=True)
    )

    result = conn.execute(
        statement,
        {
            "change_ids": list(change_ids),
            "error": str(error)[:4000],
        }
    )

    return result.rowcount

def run_incremental_transformations(batch_size=1000):
    """
    Consume one batch of pending transformation events.

    Customer dimensions are reconciled before dependent fact tables.
    Queue acknowledgement and mart transformations share one transaction.
    """

    if batch_size <= 0:
        raise ValueError("batch_size must be greater than zero.")

    selected_ids = []
    engine = None

    try:
        engine = get_target_engine()
        with engine.begin() as conn:

            # Ensure only one transformation consumer runs at a time.
            conn.execute(
                text("SELECT pg_advisory_xact_lock(:lock_id)"),
                {"lock_id": CONSUMER_LOCK_ID}
            )

            conn.execute(
                text("SET LOCAL statement_timeout = '120s'")
            )

            # Fetch and lock the next batch.
            changes = fetch_pending_changes(
                conn,
                batch_size=batch_size
            )

            if not changes:
                return {
                    "queue_events": 0,
                    "customers": {
                        "new": 0,
                        "changed": 0,
                        "unchanged": 0,
                        "deleted": 0,
                    },
                    "facts": {
                        "ecom_upserted": 0,
                        "ecom_deleted": 0,
                        "saas_upserted": 0,
                        "saas_deleted": 0,
                    },
                }

            selected_ids = [
                change["change_id"]
                for change in changes
            ]

            # Group changes by source table.
            grouped = group_changes(changes)

            # Process customer dimension changes first.
            customer_result = process_customer_changes(
                conn,
                grouped
            )

            # Reconcile dependent fact tables.
            fact_result = process_fact_changes(
                conn,
                grouped,
                customer_result
            )

            # Acknowledge events only after all transformations succeed.
            mark_changes_processed(
                conn,
                selected_ids
            )

            summary = {
                "queue_events": len(selected_ids),
                "customers": {
                    "new": customer_result["new"],
                    "changed": customer_result["changed"],
                    "unchanged": customer_result["unchanged"],
                    "deleted": customer_result["deleted"],
                },
                "facts": fact_result,
            }

        # The transaction has committed successfully.
        return summary

    except Exception as exc:

        # The transformation transaction has rolled back.
        # Record the failure separately so events remain retryable.
        if selected_ids:
            try:
                with engine.begin() as failure_conn:
                    mark_changes_failed(
                        failure_conn,
                        selected_ids,
                        exc
                    )

            except Exception as failure_exc:  # noqa: BLE001
                print(
                    "WARNING: Could not mark transformation events "
                    f"as FAILED: {failure_exc}"
                )

        raise

    finally:
        if engine is not None:
            engine.dispose()