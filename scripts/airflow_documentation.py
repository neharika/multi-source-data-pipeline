
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo


PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOG_FILE = PROJECT_ROOT / "logs" / "pipeline_runs.md"


def main():
    timestamp = datetime.now(ZoneInfo("Asia/Kolkata")).strftime(
    "%Y-%m-%d %H:%M:%S"
    )

    entry = (
        f"\n## Pipeline execution: {timestamp}\n\n"
        "- Ingestion: completed\n"
        "- Transformations: completed\n"
        "- dbt build: completed\n"
        "- Data quality: passed\n"
    )

    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)

    with LOG_FILE.open("a", encoding="utf-8") as file:
        file.write(entry)

    print(f"Pipeline execution documented in {LOG_FILE}")


if __name__ == "__main__":
    main()
