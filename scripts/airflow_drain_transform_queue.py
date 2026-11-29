
from src.transform.consumer import (
    engine,
    run_incremental_transformations,
)


BATCH_SIZE = 1000
MAX_BATCHES = 1000


def main():
    total_events = 0

    try:
        for batch_number in range(1, MAX_BATCHES + 1):

            result = run_incremental_transformations(
                batch_size=BATCH_SIZE
            )

            processed = result["queue_events"]
            total_events += processed

            print(
                f"Batch {batch_number}: "
                f"{processed} queue events processed"
            )

            if processed == 0:
                print("\nTransformation queue is empty.")
                print(f"Total events processed: {total_events}")
                return

        raise RuntimeError(
            f"Transformation queue was not drained after "
            f"{MAX_BATCHES} batches."
        )

    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
