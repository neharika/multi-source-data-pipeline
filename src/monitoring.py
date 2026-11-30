
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from sqlalchemy import text

from src.config import ECOM_TABLES, SAAS_TABLES
from src.db import get_target_engine

# Pipeline freshness thresholds (hours)
FRESHNESS_WARNING_HOURS = 26
FRESHNESS_FAILURE_HOURS = 30

def classify_freshness(load_age_hours):
    """Classify pipeline load freshness using configured thresholds."""

    if load_age_hours is None:
        return "MISSING"

    if load_age_hours > FRESHNESS_FAILURE_HOURS:
        return "FAIL"

    if load_age_hours > FRESHNESS_WARNING_HOURS:
        return "WARNING"

    return "PASS"

def calculate_row_count_trend(previous_rows, current_rows):
    """Calculate row-count changes between monitoring runs."""

    if previous_rows is None:
        return {
            "previous_rows": None,
            "current_rows": current_rows,
            "row_count_change": None,
            "percentage_change": None,
            "trend_status": "BASELINE",
        }

    row_count_change = current_rows - previous_rows

    if previous_rows == 0:
        percentage_change = (
            0.0 if current_rows == 0 else None
        )
    else:
        percentage_change = (
            row_count_change / previous_rows
        ) * 100

    if row_count_change > 0:
        trend_status = "INCREASED"
    elif row_count_change < 0:
        trend_status = "DECREASED"
    else:
        trend_status = "UNCHANGED"

    return {
        "previous_rows": previous_rows,
        "current_rows": current_rows,
        "row_count_change": row_count_change,
        "percentage_change": percentage_change,
        "trend_status": trend_status,
    }

def check_freshness():
    """Check the latest successful ingestion time for expected tables."""

    expected_tables = {
        "ecom": ECOM_TABLES,
        "saas": SAAS_TABLES,
    }

    query = text("""
        SELECT
            source_schema,
            table_name,
            last_successful_load,
            CASE
                WHEN last_successful_load IS NOT NULL
                THEN EXTRACT(
                    EPOCH FROM (NOW() - last_successful_load)
                ) / 3600.0
                ELSE NULL
            END AS load_age_hours
        FROM control.ingestion_watermarks
        WHERE source_schema IN ('ecom', 'saas')
    """)

    target_engine = get_target_engine()

    try:
        with target_engine.connect() as connection:
            rows = connection.execute(query).mappings().all()

    finally:
        target_engine.dispose()

    watermark_lookup = {
        (row["source_schema"], row["table_name"]): row
        for row in rows
    }

    results = []

    for source_schema, tables in expected_tables.items():
        for table_name in tables:

            key = (source_schema, table_name)
            watermark = watermark_lookup.get(key)

            if watermark is None:
                load_age_hours = None
                last_successful_load = None
            else:
                load_age_hours = watermark["load_age_hours"]
                last_successful_load = watermark["last_successful_load"]

            if load_age_hours is not None:
                load_age_hours = float(load_age_hours)

            status = classify_freshness(load_age_hours)

            result = {
                "source_schema": source_schema,
                "table_name": table_name,
                "last_successful_load": last_successful_load,
                "load_age_hours": load_age_hours,
                "status": status,
            }

            results.append(result)

            age_display = (
                f"{load_age_hours:.2f} hours"
                if load_age_hours is not None
                else "Unavailable"
            )

            print(
                f"{source_schema}.{table_name}: "
                f"load age={age_display} — {status}"
            )

    return results

def record_monitoring_snapshots(ecom_validation, saas_validation, freshness_results):
    """Persist row-count and freshness results for one monitoring run."""

    run_id = uuid4()

    validation_by_table = {
        ("ecom", result["table_name"]): result
        for result in ecom_validation
    }

    validation_by_table.update({
        ("saas", result["table_name"]): result
        for result in saas_validation
    })

    freshness_by_table = {
        (result["source_schema"], result["table_name"]): result
        for result in freshness_results
    }

    expected_tables = {
        "ecom": ECOM_TABLES,
        "saas": SAAS_TABLES,
    }

    insert_query = text("""
        INSERT INTO control.monitoring_snapshots (
            run_id,
            source_schema,
            table_name,
            source_rows,
            target_rows,
            row_count_delta,
            row_count_status,
            load_age_hours,
            freshness_status
        )
        VALUES (
            :run_id,
            :source_schema,
            :table_name,
            :source_rows,
            :target_rows,
            :row_count_delta,
            :row_count_status,
            :load_age_hours,
            :freshness_status
        )
    """)

    records = []

    for source_schema, tables in expected_tables.items():
        for table_name in tables:

            key = (source_schema, table_name)

            validation = validation_by_table.get(key)
            freshness = freshness_by_table.get(key)

            source_rows = (
                validation["source_rows"]
                if validation is not None else None
            )

            target_rows = (
                validation["target_rows"]
                if validation is not None else None
            )

            row_count_status = (
                validation["status"]
                if validation is not None else "FAIL"
            )

            row_count_delta = (
                target_rows - source_rows
                if source_rows is not None and target_rows is not None
                else None
            )

            load_age_hours = (
                freshness["load_age_hours"]
                if freshness is not None else None
            )

            freshness_status = (
                freshness["status"]
                if freshness is not None else "MISSING"
            )

            records.append({
                "run_id": run_id,
                "source_schema": source_schema,
                "table_name": table_name,
                "source_rows": source_rows,
                "target_rows": target_rows,
                "row_count_delta": row_count_delta,
                "row_count_status": row_count_status,
                "load_age_hours": load_age_hours,
                "freshness_status": freshness_status,
            })

    target_engine = get_target_engine()

    try:
        with target_engine.begin() as connection:
            connection.execute(insert_query, records)

    finally:
        target_engine.dispose()

    print(
        f"\nMonitoring snapshot recorded: "
        f"{len(records)} tables, run_id={run_id}"
    )

    return run_id


def check_trends(run_id):
    """Compare current row counts with the previous monitoring snapshot."""

    query = text("""
        WITH snapshot_history AS (
            SELECT
                snapshot_id,
                run_id,
                source_schema,
                table_name,
                snapshot_at,
                target_rows,
                LAG(snapshot_id) OVER (
                    PARTITION BY source_schema, table_name
                    ORDER BY snapshot_at, snapshot_id
                ) AS previous_snapshot_id,
                LAG(target_rows) OVER (
                    PARTITION BY source_schema, table_name
                    ORDER BY snapshot_at, snapshot_id
                ) AS previous_rows
            FROM control.monitoring_snapshots
        )
        SELECT
            source_schema,
            table_name,
            target_rows AS current_rows,
            previous_snapshot_id,
            previous_rows
        FROM snapshot_history
        WHERE run_id = :run_id
        ORDER BY source_schema, table_name
    """)

    target_engine = get_target_engine()

    try:
        with target_engine.connect() as connection:
            rows = connection.execute(
                query,
                {"run_id": run_id},
            ).mappings().all()
    finally:
        target_engine.dispose()

    results = []

    for row in rows:
        previous_rows = row["previous_rows"]
        current_rows = row["current_rows"]

        if current_rows is None or (
            row["previous_snapshot_id"] is not None
            and previous_rows is None
        ):
            trend = {
                "previous_rows": previous_rows,
                "current_rows": current_rows,
                "row_count_change": None,
                "percentage_change": None,
                "trend_status": "UNAVAILABLE",
            }
        else:
            trend = calculate_row_count_trend(
                previous_rows,
                current_rows,
            )

        result = {
            "source_schema": row["source_schema"],
            "table_name": row["table_name"],
            **trend,
        }

        results.append(result)

        percentage = (
            f"{trend['percentage_change']:.2f}%"
            if trend["percentage_change"] is not None
            else "N/A"
        )

        print(
            f"{row['source_schema']}.{row['table_name']}: "
            f"previous={previous_rows}, "
            f"current={current_rows}, "
            f"change={trend['row_count_change']}, "
            f"percentage={percentage}, "
            f"status={trend['trend_status']}"
        )

    return results



def validate_row_counts(source_engine, source_schema, target_schema):
    """
    Compare exact source and target row counts
    for the selected tables only.
    """

    table_mapping = {
        "ecom": ECOM_TABLES,
        "saas": SAAS_TABLES,
    }

    expected_target_schema = {
    "ecom": "raw_ecom",
    "saas": "raw_saas",
    }

    if source_schema not in expected_target_schema:
        raise ValueError(f"Invalid source schema: {source_schema}")

    if target_schema != expected_target_schema[source_schema]:
        raise ValueError(
            f"Invalid target schema '{target_schema}' "
            f"for source schema '{source_schema}'. "
            f"Expected '{expected_target_schema[source_schema]}'."
        )
    target_engine = get_target_engine()
    validation_results = []

    try:
        tables = table_mapping[source_schema]

        for table in tables:

            source_query = text(
                f'SELECT COUNT(*) FROM "{source_schema}"."{table}"'
            )

            target_query = text(
                f'SELECT COUNT(*) FROM "{target_schema}"."{table}"'
            )

            with source_engine.connect() as conn:
                source_count = conn.execute(
                    source_query
                ).scalar_one()

            with target_engine.connect() as conn:
                target_count = conn.execute(
                    target_query
                ).scalar_one()

            passed = source_count == target_count

            result = {
                "table_name": table,
                "source_rows": source_count,
                "target_rows": target_count,
                "status": "PASS" if passed else "FAIL"
            }

            validation_results.append(result)

            print(
                f"{table}: source={source_count:,}, "
                f"target={target_count:,} — {result['status']}"
            )

        return validation_results

    finally:
        target_engine.dispose()


def write_manifest(ecom_validation, saas_validation):
    """Generate the raw landing manifest from validation results."""

    project_root = Path(__file__).resolve().parent.parent
    manifest_path = project_root / "data" / "raw" / "MANIFEST.md"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().astimezone().isoformat(
        timespec="seconds"
    )

    all_results = [
        ("E-commerce", "raw_ecom", ecom_validation),
        ("SaaS", "raw_saas", saas_validation),
    ]

    total_source = 0
    total_target = 0
    total_passed = 0
    total_failed = 0

    lines = [
        "# Raw Data Landing Manifest",
        "",
        f"**Extraction and validation timestamp:** {timestamp}",
        "",
        "## Landing Summary",
        "",
        "| Source | Target schema | Tables | Source rows | Target rows |",
        "|---|---|---:|---:|---:|",
    ]

    for source_name, target_schema, results in all_results:
        source_rows = sum(r["source_rows"] for r in results)
        target_rows = sum(r["target_rows"] for r in results)

        lines.append(
            f"| {source_name} | `{target_schema}` | "
            f"{len(results)} | {source_rows:,} | {target_rows:,} |"
        )

        total_source += source_rows
        total_target += target_rows
        total_passed += sum(r["status"] == "PASS" for r in results)
        total_failed += sum(r["status"] == "FAIL" for r in results)

    lines.extend([
        "",
        f"**Total source rows:** {total_source:,}",
        "",
        f"**Total target rows:** {total_target:,}",
        "",
        f"**Validation:** {total_passed} passed, {total_failed} failed",
        "",
        "## Table-Level Validation",
        "",
        "| Source | Target table | Source rows | Target rows | Status |",
        "|---|---|---:|---:|---|",
    ])

    for source_name, target_schema, results in all_results:
        for result in results:
            lines.append(
                f"| {source_name} | "
                f"`{target_schema}.{result['table_name']}` | "
                f"{result['source_rows']:,} | "
                f"{result['target_rows']:,} | "
                f"{result['status']} |"
            )

    lines.extend([
        "",
        "## Validation Notes",
        "",
        "- Only the 17 configured source tables are included.",
        "- Source counts are obtained using exact SQL `COUNT(*)` queries.",
        "- Target counts are obtained after the raw data load.",
        "- PASS indicates matching source and target row counts.",
        "",
    ])

    manifest_path.write_text("\n".join(lines), encoding="utf-8")

    print(f"\nManifest generated: {manifest_path}")
