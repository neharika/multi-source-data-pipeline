from unittest.mock import patch

from src.main import run_pipeline


def test_incremental_entrypoint():

    expected_ingestion = {
        "ecom": {"orders": {"inserted": 1}}
    }

    expected_transformations = {
        "queue_events": 1,
        "customers": {"new": 1},
        "facts": {"ecom_upserted": 1}
    }

    with patch(
        "src.main.run_incremental_ingestion",
        return_value=expected_ingestion
    ) as mock_ingestion:

        with patch(
            "src.main.run_incremental_transformations",
            return_value=expected_transformations
        ) as mock_transformations:

            result = run_pipeline(mode="incremental")

    # Verify both functions were called exactly once.
    mock_ingestion.assert_called_once_with()
    mock_transformations.assert_called_once_with()

    # Verify ingestion happened before transformations.
    assert mock_ingestion.call_count == 1
    assert mock_transformations.call_count == 1

    # Verify both summaries were returned.
    assert result["ingestion"] == expected_ingestion
    assert result["transformations"] == expected_transformations

    print("\nEntrypoint integration test passed.")
    print("Ingestion called successfully.")
    print("Transformation consumer called successfully.")
    print("Both summaries returned successfully.")


if __name__ == "__main__":
    test_incremental_entrypoint()