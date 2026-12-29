
import csv
from pathlib import Path
from collections import Counter

RAW_DIR = Path("data/raw")

for file_path in sorted(RAW_DIR.glob("*.csv")):

    print("\n" + "=" * 70)
    print(f"FILE: {file_path.name}")

    total_records = 0
    missing_values = Counter()
    zero_values = Counter()
    timestamps = Counter()

    with open(file_path, "r", newline="", encoding="utf-8-sig") as file:

        reader = csv.DictReader(file)

        for row in reader:
            total_records += 1

            for column, value in row.items():

                value = (value or "").strip()

                if value.upper() in ("NA", "N/A", ""):
                    missing_values[column] += 1

                elif value in ("0", "0.0"):
                    zero_values[column] += 1

            timestamps[row["timestamp"]] += 1

    duplicate_timestamps = sum(
        count - 1
        for count in timestamps.values()
        if count > 1
    )

    print(f"Total records: {total_records}")
    print(f"Duplicate timestamps: {duplicate_timestamps}")
    print(f"Missing values: {dict(missing_values)}")
    print(f"Zero values: {dict(zero_values)}")
