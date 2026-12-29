
import csv
from pathlib import Path
from datetime import datetime, timezone

RAW_DIR = Path("data/raw")

def parse_timestamp(value):

    value = value.strip()

    # UNIX timestamp, including scientific notation
    try:
        return datetime.fromtimestamp(
            float(value), timezone.utc
        )

    # Human-readable timestamp
    except ValueError:
        return datetime.strptime(
            value, "%Y-%m-%d %H:%M:%S"
        )


for file_path in sorted(RAW_DIR.glob("*.csv")):

    min_timestamp = None
    max_timestamp = None

    with open(file_path, "r", encoding="utf-8-sig", newline="") as file:

        reader = csv.DictReader(file)

        for row in reader:

            timestamp = parse_timestamp(row["timestamp"])

            if min_timestamp is None or timestamp < min_timestamp:
                min_timestamp = timestamp

            if max_timestamp is None or timestamp > max_timestamp:
                max_timestamp = timestamp

    print(f"\nFile: {file_path.name}")
    print("Start:", min_timestamp)
    print("End:", max_timestamp)
