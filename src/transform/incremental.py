
import pandas as pd
from sqlalchemy import text, bindparam

from src.db import get_target_engine
from src.transform.customers import normalize_missing_values



def read_affected_saas_events(conn, event_ids):
    """
    Retrieve only the specified SaaS subscription events
    using the caller's database connection.
    """

    if not event_ids:
        return pd.DataFrame()

    query = text("""
        SELECT *
        FROM raw_saas.subscription_events
        WHERE event_id IN :event_ids
    """).bindparams(
        bindparam("event_ids", expanding=True)
    )

    return pd.read_sql(
        query,
        conn,
        params={"event_ids": list(event_ids)},
        coerce_float=False
    )


def read_affected_saas_events_for_accounts(conn, account_ids):
    """
    Retrieve subscription events belonging to affected accounts.
    Used when an account's SCD2 customer key changes.
    """

    if not account_ids:
        return pd.DataFrame()

    query = text("""
        SELECT *
        FROM raw_saas.subscription_events
        WHERE account_id IN :account_ids
    """).bindparams(
        bindparam("account_ids", expanding=True)
    )

    return pd.read_sql(
        query,
        conn,
        params={"account_ids": list(account_ids)},
        coerce_float=False
    )


def read_affected_saas_customer_history(conn, account_ids):
    """
    Retrieve all historical dimension versions for affected
    SaaS accounts.
    """

    if not account_ids:
        return pd.DataFrame()

    query = text("""
        SELECT
            source_customer_id,
            customer_sk,
            valid_from,
            valid_to
        FROM mart.dim_customer
        WHERE source_system = 'saas'
          AND source_customer_id IN :account_ids
    """).bindparams(
        bindparam("account_ids", expanding=True)
    )

    return pd.read_sql(
        query,
        conn,
        params={"account_ids": list(account_ids)}
    )


def attach_affected_saas_customer_keys(events, customers):
    """
    Attach historical customer surrogate keys to affected SaaS
    events using account IDs and SCD2 validity periods.
    """

    if events.empty:
        result = events.copy()
        result["customer_sk"] = pd.Series(dtype="Int64")
        return result

    if customers.empty:
        result = events.copy()
        result["customer_sk"] = pd.Series(
            [None] * len(result),
            dtype="object"
        )
        return result

    customer_lookup = customers[
        [
            "source_customer_id",
            "customer_sk",
            "valid_from",
            "valid_to"
        ]
    ].copy()

    events = events.copy()

    events["event_time"] = pd.to_datetime(
        events["event_time"],
        utc=True
    )

    customer_lookup["valid_from"] = pd.to_datetime(
        customer_lookup["valid_from"],
        utc=True
    )

    customer_lookup["valid_to"] = pd.to_datetime(
        customer_lookup["valid_to"],
        utc=True
    )

    candidates = events[
        ["event_id", "account_id", "event_time"]
    ].merge(
        customer_lookup,
        left_on="account_id",
        right_on="source_customer_id",
        how="left"
    )

    valid_matches = candidates[
        candidates["customer_sk"].notna()
        & (candidates["event_time"] >= candidates["valid_from"])
        & (
            candidates["valid_to"].isna()
            | (candidates["event_time"] < candidates["valid_to"])
        )
    ].copy()

    match_counts = valid_matches.groupby("event_id").size()

    duplicate_matches = match_counts[match_counts > 1]

    if not duplicate_matches.empty:
        raise ValueError(
            f"{len(duplicate_matches)} SaaS events matched "
            "multiple customer dimension versions."
        )

    event_keys = valid_matches[
        ["event_id", "customer_sk"]
    ]

    events = events.merge(
        event_keys,
        on="event_id",
        how="left",
        validate="one_to_one"
    )

    return events


def prepare_affected_saas_fact_events(conn, event_ids):
    """
    Retrieve and prepare only the specified SaaS subscription
    events for the fact table.
    """

    events = read_affected_saas_events(conn, event_ids)

    if events.empty:
        return pd.DataFrame(
            columns=[
                "event_id",
                "customer_sk",
                "subscription_id",
                "user_id",
                "actor_user_id",
                "event_type",
                "event_time",
                "from_plan",
                "to_plan",
                "mrr_delta",
                "seats_delta"
            ]
        )

    account_ids = events["account_id"].dropna().unique().tolist()

    customers = read_affected_saas_customer_history(
        conn,
        account_ids
    )

    events = attach_affected_saas_customer_keys(
        events,
        customers
    )

    fact_events = events[
        events["customer_sk"].notna()
    ].copy()

    fact_events = fact_events[
        [
            "event_id",
            "customer_sk",
            "subscription_id",
            "user_id",
            "actor_user_id",
            "event_type",
            "event_time",
            "from_plan",
            "to_plan",
            "mrr_delta",
            "seats_delta"
        ]
    ].copy()

    fact_events["event_time"] = (
        pd.to_datetime(fact_events["event_time"], utc=True)
        .dt.tz_localize(None)
    )

    fact_events["customer_sk"] = (
        fact_events["customer_sk"].astype("int64")
    )

    return normalize_missing_values(fact_events)


def apply_affected_saas_fact_events_in_transaction(
    conn,
    fact_events,
    deleted_event_ids=None
):
    """
    Upsert affected SaaS subscription events and delete events
    that are missing or no longer have a valid customer key.

    The caller owns the transaction.
    """

    deleted_event_ids = set(deleted_event_ids or [])

    if fact_events.empty:
        upserted_count = 0
    else:
        fact_events = normalize_missing_values(fact_events)

        records = fact_events.to_dict(orient="records")

        conn.execute(
            text("""
                INSERT INTO mart.fact_subscription_events (
                    event_id,
                    customer_sk,
                    subscription_id,
                    user_id,
                    actor_user_id,
                    event_type,
                    event_time,
                    from_plan,
                    to_plan,
                    mrr_delta,
                    seats_delta
                )
                VALUES (
                    :event_id,
                    :customer_sk,
                    :subscription_id,
                    :user_id,
                    :actor_user_id,
                    :event_type,
                    :event_time,
                    :from_plan,
                    :to_plan,
                    :mrr_delta,
                    :seats_delta
                )
                ON CONFLICT (event_id)
                DO UPDATE SET
                    customer_sk = EXCLUDED.customer_sk,
                    subscription_id = EXCLUDED.subscription_id,
                    user_id = EXCLUDED.user_id,
                    actor_user_id = EXCLUDED.actor_user_id,
                    event_type = EXCLUDED.event_type,
                    event_time = EXCLUDED.event_time,
                    from_plan = EXCLUDED.from_plan,
                    to_plan = EXCLUDED.to_plan,
                    mrr_delta = EXCLUDED.mrr_delta,
                    seats_delta = EXCLUDED.seats_delta
                WHERE (
                    mart.fact_subscription_events.customer_sk,
                    mart.fact_subscription_events.subscription_id,
                    mart.fact_subscription_events.user_id,
                    mart.fact_subscription_events.actor_user_id,
                    mart.fact_subscription_events.event_type,
                    mart.fact_subscription_events.event_time,
                    mart.fact_subscription_events.from_plan,
                    mart.fact_subscription_events.to_plan,
                    mart.fact_subscription_events.mrr_delta,
                    mart.fact_subscription_events.seats_delta
                ) IS DISTINCT FROM (
                    EXCLUDED.customer_sk,
                    EXCLUDED.subscription_id,
                    EXCLUDED.user_id,
                    EXCLUDED.actor_user_id,
                    EXCLUDED.event_type,
                    EXCLUDED.event_time,
                    EXCLUDED.from_plan,
                    EXCLUDED.to_plan,
                    EXCLUDED.mrr_delta,
                    EXCLUDED.seats_delta
                );
            """),
            records
        )

        upserted_count = len(records)

    if deleted_event_ids:
        result = conn.execute(
            text("""
                DELETE FROM mart.fact_subscription_events
                WHERE event_id IN :event_ids
            """).bindparams(
                bindparam("event_ids", expanding=True)
            ),
            {"event_ids": list(deleted_event_ids)}
        )

        deleted_count = result.rowcount
    else:
        deleted_count = 0

    return {
        "upserted": upserted_count,
        "deleted": deleted_count
    }


def apply_affected_saas_facts_in_transaction(
    conn,
    affected_event_ids,
    affected_account_ids=None
):
    """
    Reconcile affected SaaS subscription events against current
    raw state and apply the corresponding fact-table changes.

    The caller owns the transaction.
    """

    affected_event_ids = set(affected_event_ids or [])
    affected_account_ids = set(affected_account_ids or [])

    # Start with events directly affected by ingestion changes.
    event_ids = set(affected_event_ids)

    # Account dimension changes can affect historical customer-key
    # assignments for all events belonging to those accounts.
    if affected_account_ids:
        account_events = read_affected_saas_events_for_accounts(
            conn,
            list(affected_account_ids)
        )

        if not account_events.empty:
            event_ids.update(
                account_events["event_id"].dropna().tolist()
            )

    if not event_ids:
        return {
            "affected_events": 0,
            "upserted": 0,
            "deleted": 0
        }

    # Re-read current raw state for all affected event IDs.
    events = read_affected_saas_events(
        conn,
        list(event_ids)
    )

    existing_event_ids = set(
        events["event_id"].dropna().tolist()
    ) if not events.empty else set()

    # Events absent from raw state must be removed from the fact.
    deleted_event_ids = event_ids - existing_event_ids

    if events.empty:
        fact_events = pd.DataFrame(
            columns=[
                "event_id",
                "customer_sk",
                "subscription_id",
                "user_id",
                "actor_user_id",
                "event_type",
                "event_time",
                "from_plan",
                "to_plan",
                "mrr_delta",
                "seats_delta"
            ]
        )
    else:
        account_ids = (
            events["account_id"]
            .dropna()
            .unique()
            .tolist()
        )

        customers = read_affected_saas_customer_history(
            conn,
            account_ids
        )

        events = attach_affected_saas_customer_keys(
            events,
            customers
        )

        # Events without a valid historical customer key cannot
        # be represented in the fact table.
        unmatched_event_ids = set(
            events.loc[
                events["customer_sk"].isna(),
                "event_id"
            ].tolist()
        )

        deleted_event_ids.update(unmatched_event_ids)

        fact_events = events[
            events["customer_sk"].notna()
        ].copy()

        fact_events = fact_events[
            [
                "event_id",
                "customer_sk",
                "subscription_id",
                "user_id",
                "actor_user_id",
                "event_type",
                "event_time",
                "from_plan",
                "to_plan",
                "mrr_delta",
                "seats_delta"
            ]
        ].copy()

        fact_events["event_time"] = (
            pd.to_datetime(fact_events["event_time"], utc=True)
            .dt.tz_localize(None)
        )

        fact_events["customer_sk"] = (
            fact_events["customer_sk"].astype("int64")
        )

        fact_events = normalize_missing_values(fact_events)

    result = apply_affected_saas_fact_events_in_transaction(
        conn,
        fact_events,
        deleted_event_ids=deleted_event_ids
    )

    return {
        "affected_events": len(event_ids),
        **result
    }



def read_affected_ecom_orders(conn, order_ids):
    """
    Retrieve only the specified E-commerce orders
    from the raw schema using the caller's connection.
    """

    if not order_ids:
        return pd.DataFrame()

    query = text("""
        SELECT *
        FROM raw_ecom.orders
        WHERE order_id IN :order_ids
    """).bindparams(
        bindparam("order_ids", expanding=True)
    )

    orders = pd.read_sql(
        query,
        conn,
        params={"order_ids": list(order_ids)},
        coerce_float=False
    )

    return orders


def read_affected_ecom_customer_history(conn, customer_ids):
    """
    Retrieve all historical dimension versions for the
    specified E-commerce customers.
    """

    if not customer_ids:
        return pd.DataFrame()

    query = text("""
        SELECT
            customer_sk,
            source_customer_id,
            valid_from,
            valid_to
        FROM mart.dim_customer
        WHERE source_system = 'ecom'
          AND source_customer_id IN :customer_ids
    """).bindparams(
        bindparam("customer_ids", expanding=True)
    )

    customers = pd.read_sql(
        query,
        conn,
        params={"customer_ids": list(customer_ids)}
    )

    return customers


def attach_affected_order_customer_keys(orders, customers):
    """
    Attach the correct historical customer_sk to each
    affected order using the SCD Type 2 validity period.
    """

    if orders.empty:
        return orders.copy()

    if customers.empty:
        raise ValueError(
            "No customer dimension records found for affected orders."
        )

    orders = orders.copy()
    customers = customers.copy()

    # Normalize timestamps to UTC.
    orders["created_at"] = pd.to_datetime(
        orders["created_at"],
        utc=True
    )

    customers["valid_from"] = pd.to_datetime(
        customers["valid_from"],
        utc=True
    )

    customers["valid_to"] = pd.to_datetime(
        customers["valid_to"],
        utc=True
    )

    # Match orders to all historical versions of their customers.
    candidates = orders[
        ["order_id", "customer_id", "created_at"]
    ].merge(
        customers,
        left_on="customer_id",
        right_on="source_customer_id",
        how="left"
    )

    # Retain only the dimension version valid at order time.
    valid_matches = candidates[
        candidates["customer_sk"].notna()
        & (candidates["created_at"] >= candidates["valid_from"])
        & (
            candidates["valid_to"].isna()
            | (candidates["created_at"] < candidates["valid_to"])
        )
    ].copy()

    # Each order must match exactly one dimension version.
    match_counts = valid_matches.groupby("order_id").size()

    duplicate_matches = match_counts[match_counts > 1]

    if not duplicate_matches.empty:
        raise ValueError(
            f"{len(duplicate_matches)} orders matched multiple "
            "customer dimension versions."
        )

    order_keys = valid_matches[
        ["order_id", "customer_sk"]
    ]

    orders = orders.merge(
        order_keys,
        on="order_id",
        how="left",
        validate="one_to_one"
    )

    unmatched_orders = orders["customer_sk"].isna().sum()

    if unmatched_orders > 0:
        raise ValueError(
            f"{unmatched_orders} affected orders could not be "
            "matched to a valid customer dimension version."
        )

    return orders


def prepare_affected_fact_orders(conn, order_ids):
    """
    Read affected raw orders, resolve their historical
    customer surrogate keys, and prepare fact columns.
    """

    orders = read_affected_ecom_orders(conn, order_ids)

    if orders.empty:
        return pd.DataFrame()

    customer_ids = orders["customer_id"].dropna().unique().tolist()

    customers = read_affected_ecom_customer_history(
        conn,
        customer_ids
    )

    orders = attach_affected_order_customer_keys(
        orders,
        customers
    )

    fact_orders = orders[
        [
            "order_id",
            "customer_sk",
            "created_at",
            "status",
            "payment_status",
            "subtotal",
            "discount",
            "tax",
            "shipping_fee",
            "total"
        ]
    ].copy()

    print(
        f"Prepared {len(fact_orders):,} affected fact orders."
    )

    return fact_orders


def read_affected_ecom_order_ids_for_customers(conn, customer_ids):
    """
    Retrieve order IDs belonging to the specified
    E-commerce customers.
    """

    if not customer_ids:
        return []

    query = text("""
        SELECT order_id
        FROM raw_ecom.orders
        WHERE customer_id IN :customer_ids
    """).bindparams(
        bindparam("customer_ids", expanding=True)
    )

    result = conn.execute(
        query,
        {"customer_ids": list(customer_ids)}
    )

    return [row[0] for row in result.fetchall()]


def apply_affected_ecom_facts_in_transaction(
    conn,
    affected_order_ids,
    affected_customer_ids=None
):
    """
    Reconcile E-commerce fact orders affected by direct
    order changes or customer dimension changes.

    Uses the caller's transaction.
    """

    if affected_customer_ids is None:
        affected_customer_ids = set()
    else:
        affected_customer_ids = set(affected_customer_ids)

    # 1. Start with order IDs directly affected by ingestion.
    all_affected_order_ids = set(affected_order_ids)

    # 2. Add orders belonging to customers whose SCD2 keys changed.
    customer_order_ids = read_affected_ecom_order_ids_for_customers(
        conn,
        affected_customer_ids
    )

    all_affected_order_ids.update(customer_order_ids)

    if not all_affected_order_ids:
        return {
            "upserted": 0,
            "deleted": 0
        }

    # 3. Read current raw state and prepare current fact records.
    fact_orders = prepare_affected_fact_orders(
        conn,
        sorted(all_affected_order_ids)
    )

    # 4. Orders absent from the current raw source must be deleted.
    current_order_ids = set(
        fact_orders["order_id"].tolist()
    ) if not fact_orders.empty else set()

    deleted_order_ids = (
        all_affected_order_ids - current_order_ids
    )

    # 5. Apply fact upserts and deletions.
    return apply_affected_fact_orders_in_transaction(
        conn,
        fact_orders,
        deleted_order_ids=deleted_order_ids
    )


def apply_affected_fact_orders_in_transaction(
    conn,
    fact_orders,
    deleted_order_ids=None
):
    """
    Upsert affected fact orders and delete removed orders.

    Uses the caller's connection. Does not commit or roll back.
    """

    if deleted_order_ids is None:
        deleted_order_ids = set()
    else:
        deleted_order_ids = set(deleted_order_ids)

    # Normalize missing values before database writes.
    fact_orders = normalize_missing_values(
        fact_orders.copy()
    )

    # Upsert current orders.
    if not fact_orders.empty:

        records = fact_orders.to_dict(orient="records")

        upsert_query = text("""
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
            ON CONFLICT (order_id)
            DO UPDATE SET
                customer_sk = EXCLUDED.customer_sk,
                created_at = EXCLUDED.created_at,
                status = EXCLUDED.status,
                payment_status = EXCLUDED.payment_status,
                subtotal = EXCLUDED.subtotal,
                discount = EXCLUDED.discount,
                tax = EXCLUDED.tax,
                shipping_fee = EXCLUDED.shipping_fee,
                total = EXCLUDED.total
            WHERE (
                mart.fact_orders.customer_sk,
                mart.fact_orders.created_at,
                mart.fact_orders.status,
                mart.fact_orders.payment_status,
                mart.fact_orders.subtotal,
                mart.fact_orders.discount,
                mart.fact_orders.tax,
                mart.fact_orders.shipping_fee,
                mart.fact_orders.total
            ) IS DISTINCT FROM (
                EXCLUDED.customer_sk,
                EXCLUDED.created_at,
                EXCLUDED.status,
                EXCLUDED.payment_status,
                EXCLUDED.subtotal,
                EXCLUDED.discount,
                EXCLUDED.tax,
                EXCLUDED.shipping_fee,
                EXCLUDED.total
            )
        """)

        conn.execute(upsert_query, records)

    # Delete facts for orders no longer present in the raw source.
    if deleted_order_ids:

        delete_query = text("""
            DELETE FROM mart.fact_orders
            WHERE order_id IN :order_ids
        """).bindparams(
            bindparam("order_ids", expanding=True)
        )

        conn.execute(
            delete_query,
            {"order_ids": list(deleted_order_ids)}
        )

    return {
        "upserted": len(fact_orders),
        "deleted": len(deleted_order_ids)
    }


TRACKED_CUSTOMER_ATTRIBUTES = {
    "ecom": [
        "customer_name",
        "email",
        "country",
        "city",
        "lifecycle_stage",
        "acquisition_channel"
    ],
    "saas": [
        "customer_name",
        "country",
        "industry",
        "employee_count",
        "account_type"
    ]
}

def read_affected_ecom_customers(conn, customer_ids):
    """Retrieve only specified E-commerce customers."""

    if not customer_ids:
        return pd.DataFrame()

    query = text("""
        SELECT *
        FROM raw_ecom.customers
        WHERE customer_id IN :customer_ids
    """).bindparams(
        bindparam("customer_ids", expanding=True)
    )

    return pd.read_sql(
        query,
        conn,
        params={"customer_ids": list(customer_ids)}
    )


def read_affected_saas_accounts(conn, account_ids):
    """Retrieve only specified SaaS accounts."""

    if not account_ids:
        return pd.DataFrame()

    query = text("""
        SELECT *
        FROM raw_saas.accounts
        WHERE account_id IN :account_ids
    """).bindparams(
        bindparam("account_ids", expanding=True)
    )

    return pd.read_sql(
        query,
        conn,
        params={"account_ids": list(account_ids)}
    )


def get_affected_first_order_dates(conn, customer_ids):
    """Retrieve earliest order timestamps for specified customers."""

    if not customer_ids:
        return pd.DataFrame(
            columns=["customer_id", "first_order_at"]
        )

    query = text("""
        SELECT
            customer_id,
            MIN(created_at) AS first_order_at
        FROM raw_ecom.orders
        WHERE customer_id IN :customer_ids
        GROUP BY customer_id
    """).bindparams(
        bindparam("customer_ids", expanding=True)
    )

    return pd.read_sql(
        query,
        conn,
        params={"customer_ids": list(customer_ids)}
    )


def standardize_affected_customers(
    ecom_customers,
    saas_accounts,
    first_orders
):
    """
    Standardize only affected E-commerce customers and SaaS accounts
    into the common dim_customer structure.
    """

    # --- E-commerce customers ---

    if not ecom_customers.empty:

        first_name = (
            ecom_customers["first_name"]
            .fillna("")
            .astype("string")
            .str.strip()
        )

        last_name = (
            ecom_customers["last_name"]
            .fillna("")
            .astype("string")
            .str.strip()
        )

        customer_name = (
            first_name + " " + last_name
        ).str.strip()

        customer_name = customer_name.replace("", pd.NA)

        first_order_map = first_orders.set_index(
            "customer_id"
        )["first_order_at"]

        ecom_valid_from = (
            ecom_customers["customer_id"]
            .map(first_order_map)
            .fillna(ecom_customers["created_at"])
        )

        ecom_dim = pd.DataFrame({
            "source_system": "ecom",
            "source_customer_id": ecom_customers["customer_id"],
            "customer_name": customer_name,
            "email": ecom_customers["primary_email"],
            "country": ecom_customers["country"],
            "city": ecom_customers["city"],
            "industry": None,
            "employee_count": None,
            "account_type": None,
            "lifecycle_stage": ecom_customers["lifecycle_stage"],
            "acquisition_channel": ecom_customers["acquisition_channel"],
            "valid_from": ecom_valid_from,
            "valid_to": None,
            "is_current": True
        })

    else:
        ecom_dim = pd.DataFrame()

    # --- SaaS accounts ---

    if not saas_accounts.empty:

        saas_dim = pd.DataFrame({
            "source_system": "saas",
            "source_customer_id": saas_accounts["account_id"],
            "customer_name": saas_accounts["name"],
            "email": None,
            "country": saas_accounts["country"],
            "city": None,
            "industry": saas_accounts["industry"],
            "employee_count": saas_accounts["employee_count"],
            "account_type": saas_accounts["account_type"],
            "lifecycle_stage": None,
            "acquisition_channel": saas_accounts["acquisition_channel"],
            "valid_from": saas_accounts["signup_date"],
            "valid_to": None,
            "is_current": True
        })

    else:
        saas_dim = pd.DataFrame()

    combined_customers = pd.concat(
        [ecom_dim, saas_dim],
        ignore_index=True
    )

    return combined_customers


def read_current_affected_customers(
    conn,
    ecom_customer_ids,
    saas_account_ids
):
    """
    Retrieve and lock only the affected current customer
    dimension records within an existing transaction.
    """

    conditions = []
    params = {}
    bind_parameters = []

    if ecom_customer_ids:
        conditions.append("""
            (
                source_system = 'ecom'
                AND source_customer_id IN :ecom_ids
            )
        """)

        params["ecom_ids"] = list(ecom_customer_ids)

        bind_parameters.append(
            bindparam("ecom_ids", expanding=True)
        )

    if saas_account_ids:
        conditions.append("""
            (
                source_system = 'saas'
                AND source_customer_id IN :saas_ids
            )
        """)

        params["saas_ids"] = list(saas_account_ids)

        bind_parameters.append(
            bindparam("saas_ids", expanding=True)
        )

    if not conditions:
        return pd.DataFrame()

    query = text(f"""
        SELECT
            customer_sk,
            source_system,
            source_customer_id,
            customer_name,
            email,
            country,
            city,
            industry,
            employee_count,
            account_type,
            lifecycle_stage,
            acquisition_channel
        FROM mart.dim_customer
        WHERE is_current = TRUE
          AND ({" OR ".join(conditions)})
        FOR UPDATE
    """).bindparams(*bind_parameters)

    return pd.read_sql(
        query,
        conn,
        params=params
    )


def classify_affected_customers(
    incoming_customers,
    current_customers,
    deleted_identities=None
):
    """
    Classify affected customers into NEW, CHANGED,
    UNCHANGED, and DELETED records.

    Identity is defined by:
    (source_system, source_customer_id).

    deleted_identities must contain only identities confirmed
    absent from the current raw source.
    """

    if deleted_identities is None:
        deleted_identities = set()
    else:
        deleted_identities = set(deleted_identities)

    incoming_customers = normalize_missing_values(
        incoming_customers.copy()
    )

    current_customers = normalize_missing_values(
        current_customers.copy()
    )

    current_lookup = {
        (
            record["source_system"],
            record["source_customer_id"]
        ): record
        for record in current_customers.to_dict(orient="records")
    }

    incoming_records = incoming_customers.to_dict(
        orient="records"
    )

    new_records = []
    changed_records = []
    unchanged_records = []
    deleted_records = []

    incoming_identities = set()

    # Classify customers present in the current raw source.
    for incoming in incoming_records:

        identity = (
            incoming["source_system"],
            incoming["source_customer_id"]
        )

        incoming_identities.add(identity)

        current = current_lookup.get(identity)

        # NEW: No current dimension record exists.
        if current is None:
            new_records.append(incoming)
            continue

        # Compare only the tracked attributes.
        has_changes = any(
            incoming[attribute] != current[attribute]
            if (
                incoming[attribute] is not None
                and current[attribute] is not None
            )
            else incoming[attribute] is not current[attribute]
            for attribute in TRACKED_CUSTOMER_ATTRIBUTES[
                incoming["source_system"]
            ]
        )

        if has_changes:
            changed_records.append(incoming)

        else:
            unchanged_records.append(incoming)

    # Classify confirmed deletions only when the identity
    # is absent from the current incoming source records.
    for identity in deleted_identities:

        if identity in incoming_identities:
            continue

        current = current_lookup.get(identity)

        if current is not None:
            deleted_records.append(current)

    return {
        "new": new_records,
        "changed": changed_records,
        "unchanged": unchanged_records,
        "deleted": deleted_records
    }


def apply_affected_customer_scd2_in_transaction(
    conn,
    incoming_customers,
    deleted_identities=None
):
    """
    Apply selective SCD Type 2 changes to mart.dim_customer
    using a connection supplied by the caller.

    This function does not commit or roll back the transaction.

    Returns customer identities and old/new surrogate keys
    for downstream fact reconciliation.
    """

    if deleted_identities is None:
        deleted_identities = set()
    else:
        deleted_identities = set(deleted_identities)

    incoming_customers = normalize_missing_values(
        incoming_customers.copy()
    )

    # Identify affected source records.
    ecom_ids = set(
        incoming_customers.loc[
            incoming_customers["source_system"] == "ecom",
            "source_customer_id"
        ].tolist()
    )

    saas_ids = set(
        incoming_customers.loc[
            incoming_customers["source_system"] == "saas",
            "source_customer_id"
        ].tolist()
    )

    for source_system, source_customer_id in deleted_identities:

        if source_system == "ecom":
            ecom_ids.add(source_customer_id)

        elif source_system == "saas":
            saas_ids.add(source_customer_id)

    if not ecom_ids and not saas_ids:
        return {
            "new": [],
            "changed": [],
            "unchanged": [],
            "deleted": [],
            "key_changes": []
        }

    conn.execute(
        text("SET LOCAL statement_timeout = '120s'")
    )

    observation_time = conn.execute(
        text("SELECT CURRENT_TIMESTAMP")
    ).scalar_one()

    # Lock only the affected current dimension records.
    current_customers = read_current_affected_customers(
        conn,
        sorted(ecom_ids),
        sorted(saas_ids)
    )

    # Classify all affected customer records.
    classified = classify_affected_customers(
        incoming_customers,
        current_customers,
        deleted_identities
    )

    # Build a lookup of existing surrogate keys.
    current_key_lookup = {
        (
            record["source_system"],
            record["source_customer_id"]
        ): record["customer_sk"]
        for record in current_customers.to_dict(
            orient="records"
        )
    }

    key_changes = []

    # Expire changed and deleted current versions.
    records_to_expire = (
        classified["changed"] +
        classified["deleted"]
    )

    for record in records_to_expire:

        conn.execute(
            text("""
                UPDATE mart.dim_customer
                SET
                    valid_to = :valid_to,
                    is_current = FALSE
                WHERE source_system = :source_system
                  AND source_customer_id = :source_customer_id
                  AND is_current = TRUE
            """),
            {
                "valid_to": observation_time,
                "source_system": record["source_system"],
                "source_customer_id": record["source_customer_id"]
            }
        )

    # Insert new customers and new versions of changed customers.
    records_to_insert = (
        classified["new"] +
        classified["changed"]
    )

    insert_query = text("""
        INSERT INTO mart.dim_customer (
            source_system,
            source_customer_id,
            customer_name,
            email,
            country,
            city,
            industry,
            employee_count,
            account_type,
            lifecycle_stage,
            acquisition_channel,
            valid_from,
            valid_to,
            is_current
        )
        VALUES (
            :source_system,
            :source_customer_id,
            :customer_name,
            :email,
            :country,
            :city,
            :industry,
            :employee_count,
            :account_type,
            :lifecycle_stage,
            :acquisition_channel,
            :valid_from,
            NULL,
            TRUE
        )
        RETURNING customer_sk
    """)

    for record in records_to_insert:

        identity = (
            record["source_system"],
            record["source_customer_id"]
        )

        old_customer_sk = current_key_lookup.get(identity)

        # Existing customers receive the observation timestamp.
        # New customers retain their source-derived valid_from.
        valid_from = record["valid_from"]

        if old_customer_sk is not None or pd.isna(valid_from):
            record["valid_from"] = observation_time

        new_customer_sk = conn.execute(
            insert_query,
            record
        ).scalar_one()

        key_changes.append({
            "source_system": record["source_system"],
            "source_customer_id": record["source_customer_id"],
            "old_customer_sk": old_customer_sk,
            "new_customer_sk": new_customer_sk
        })

    # Record deleted customers separately.
    # Their historical dimension versions remain in the table.
    for record in classified["deleted"]:

        identity = (
            record["source_system"],
            record["source_customer_id"]
        )

        key_changes.append({
            "source_system": record["source_system"],
            "source_customer_id": record["source_customer_id"],
            "old_customer_sk": current_key_lookup.get(identity),
            "new_customer_sk": None
        })

    return {
        "new": classified["new"],
        "changed": classified["changed"],
        "unchanged": classified["unchanged"],
        "deleted": classified["deleted"],
        "key_changes": key_changes
    }


def apply_affected_customer_scd2(
    incoming_customers,
    deleted_identities=None
):
    """
    Production wrapper for selective customer SCD2 processing.

    Opens and commits one transaction, then returns the results.
    """

    engine = get_target_engine()

    try:
        with engine.begin() as conn:
            result = apply_affected_customer_scd2_in_transaction(
                conn,
                incoming_customers,
                deleted_identities
            )
    finally:
        engine.dispose()

    print("\nSelective customer SCD2 processing completed.")
    print(f"New customers: {len(result['new']):,}")
    print(f"Changed customers: {len(result['changed']):,}")
    print(f"Unchanged customers: {len(result['unchanged']):,}")
    print(f"Deleted customers: {len(result['deleted']):,}")

    return result
