from unittest.mock import MagicMock, patch

import pytest

from src.monitoring import (
    calculate_row_count_trend,
    check_freshness,
    check_trends,
    classify_freshness,
    record_monitoring_snapshots,
)


@pytest.mark.parametrize(
    "load_age_hours, expected_status",
    [
        (10, "PASS"),
        (26, "PASS"),
        (26.01, "WARNING"),
        (30, "WARNING"),
        (30.01, "FAIL"),
        (None, "MISSING"),
    ],
)
def test_classify_freshness(load_age_hours, expected_status):
    assert classify_freshness(load_age_hours) == expected_status

def test_check_freshness():
    mock_engine = MagicMock()

    mock_connection = (
        mock_engine.connect.return_value.__enter__.return_value
    )

    mock_rows = [
        {
            "source_schema": "ecom",
            "table_name": "orders",
            "last_successful_load": None,
            "load_age_hours": 10.0,
        },
        {
            "source_schema": "saas",
            "table_name": "accounts",
            "last_successful_load": None,
            "load_age_hours": 27.0,
        },
        {
            "source_schema": "test",
            "table_name": "watermark_persistence_check",
            "last_successful_load": None,
            "load_age_hours": 60.0,
        },
    ]

    mock_connection.execute.return_value.mappings.return_value.all.return_value = (
        mock_rows
    )

    with patch(
        "src.monitoring.get_target_engine",
        return_value=mock_engine,
    ):
        results = check_freshness()

    assert len(results) == 17

    lookup = {
        (result["source_schema"], result["table_name"]): result
        for result in results
    }

    assert lookup[("ecom", "orders")]["status"] == "PASS"
    assert lookup[("saas", "accounts")]["status"] == "WARNING"
    assert lookup[("ecom", "order_items")]["status"] == "MISSING"

    assert all(
        result["source_schema"] != "test"
        for result in results
    )

    mock_engine.dispose.assert_called_once()

def test_record_monitoring_snapshots():
    mock_engine = MagicMock()

    ecom_validation = [
        {
            "table_name": "orders",
            "source_rows": 40000,
            "target_rows": 40000,
            "status": "PASS",
        }
    ]

    saas_validation = [
        {
            "table_name": "accounts",
            "source_rows": 1250,
            "target_rows": 1240,
            "status": "FAIL",
        }
    ]

    freshness_results = [
        {
            "source_schema": "ecom",
            "table_name": "orders",
            "load_age_hours": 10.0,
            "status": "PASS",
        },
        {
            "source_schema": "saas",
            "table_name": "accounts",
            "load_age_hours": 27.0,
            "status": "WARNING",
        },
    ]

    with patch(
        "src.monitoring.get_target_engine",
        return_value=mock_engine,
    ):
        run_id = record_monitoring_snapshots(
            ecom_validation,
            saas_validation,
            freshness_results,
        )

    assert run_id is not None

    mock_engine.begin.assert_called_once()

    connection = mock_engine.begin.return_value.__enter__.return_value
    connection.execute.assert_called_once()

    records = connection.execute.call_args.args[1]

    assert len(records) == 17
    assert all(record["run_id"] == run_id for record in records)

    lookup = {
        (record["source_schema"], record["table_name"]): record
        for record in records
    }

    assert lookup[("ecom", "orders")]["row_count_delta"] == 0
    assert lookup[("ecom", "orders")]["freshness_status"] == "PASS"

    assert lookup[("saas", "accounts")]["row_count_delta"] == -10
    assert lookup[("saas", "accounts")]["row_count_status"] == "FAIL"
    assert lookup[("saas", "accounts")]["freshness_status"] == "WARNING"

    assert lookup[("ecom", "customers")]["row_count_status"] == "FAIL"
    assert lookup[("ecom", "customers")]["freshness_status"] == "MISSING"

    mock_engine.dispose.assert_called_once()

@pytest.mark.parametrize(
    "previous_rows,current_rows,expected_change,expected_percentage,expected_status",
    [
        (40000, 40250, 250, 0.625, "INCREASED"),
        (10000, 10000, 0, 0.0, "UNCHANGED"),
        (53534, 52900, -634, -1.1842940934733066, "DECREASED"),
        (None, 1250, None, None, "BASELINE"),
        (0, 100, 100, None, "INCREASED"),
    ],
)
def test_calculate_row_count_trend(
    previous_rows,
    current_rows,
    expected_change,
    expected_percentage,
    expected_status,
):
    result = calculate_row_count_trend(previous_rows, current_rows)

    assert result["previous_rows"] == previous_rows
    assert result["current_rows"] == current_rows
    assert result["row_count_change"] == expected_change
    assert result["trend_status"] == expected_status

    if expected_percentage is None:
        assert result["percentage_change"] is None
    else:
        assert result["percentage_change"] == pytest.approx(
            expected_percentage
        )



def test_check_trends(monkeypatch):
    """Test baseline, increased, and unavailable row-count trends."""

    from unittest.mock import MagicMock

    mock_engine = MagicMock()

    mock_rows = [
        {
            "source_schema": "ecom",
            "table_name": "orders",
            "current_rows": 40000,
            "previous_snapshot_id": None,
            "previous_rows": None,
        },
        {
            "source_schema": "saas",
            "table_name": "accounts",
            "current_rows": 1100,
            "previous_snapshot_id": 1,
            "previous_rows": 1000,
        },
        {
            "source_schema": "ecom",
            "table_name": "customers",
            "current_rows": 100,
            "previous_snapshot_id": 2,
            "previous_rows": None,
        },
    ]

    mock_connection = (
        mock_engine.connect.return_value.__enter__.return_value
    )

    mock_connection.execute.return_value.mappings.return_value.all.return_value = (
        mock_rows
    )

    monkeypatch.setattr(
        "src.monitoring.get_target_engine",
        lambda: mock_engine,
    )

    results = check_trends("test-run-id")

    assert len(results) == 3

    assert results[0]["trend_status"] == "BASELINE"
    assert results[0]["row_count_change"] is None

    assert results[1]["trend_status"] == "INCREASED"
    assert results[1]["row_count_change"] == 100
    assert results[1]["percentage_change"] == pytest.approx(10.0)

    assert results[2]["trend_status"] == "UNAVAILABLE"
    assert results[2]["percentage_change"] is None

    mock_engine.dispose.assert_called_once()
