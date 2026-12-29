
import csv
from pathlib import Path
from collections import defaultdict
from datetime import datetime, timezone, timedelta

RAW_DIR = Path("data/raw")

POWER_FILE = RAW_DIR / "all_transformer_power.csv"
STATUS_FILE = RAW_DIR / "data_present_status_transformers.csv"

IST = timezone(timedelta(hours=5, minutes=30))


def to_utc(value):
    value = value.strip()

    try:
        return datetime.fromtimestamp(
            float(value), timezone.utc
        )
    except ValueError:
        local_time = datetime.strptime(
            value, "%Y-%m-%d %H:%M:%S"
        ).replace(tzinfo=IST)

        return local_time.astimezone(timezone.utc)


results = defaultdict(lambda: {
    "status_0": 0,
    "status_1": 0,
    "status_0_power_missing": 0,
    "status_1_power_missing": 0,
    "status_0_power_zero": 0,
    "status_1_power_zero": 0
})

matched = 0
power_only = 0
status_only = 0

with open(POWER_FILE, encoding="utf-8-sig", newline="") as pf, \
     open(STATUS_FILE, encoding="utf-8-sig", newline="") as sf:

    power_reader = iter(csv.DictReader(pf))
    status_reader = iter(csv.DictReader(sf))

    power_columns = [
        col for col in next(
            csv.reader(open(POWER_FILE, encoding="utf-8-sig"))
        )[1:]
    ]

    def next_item(reader):
        row = next(reader, None)
        if row is None:
            return None
        return to_utc(row["timestamp"]), row

    power_item = next_item(power_reader)
    status_item = next_item(status_reader)

    while power_item and status_item:

        power_ts, power_row = power_item
        status_ts, status_row = status_item

        if power_ts < status_ts:
            power_only += 1
            power_item = next_item(power_reader)
            continue

        if status_ts < power_ts:
            status_only += 1
            status_item = next_item(status_reader)
            continue

        matched += 1

        for column in power_columns:

            power = power_row[column].strip()
            status = status_row[column].strip()

            if status == "0":
                results[column]["status_0"] += 1

                if power.upper() in ("NA", "N/A", ""):
                    results[column]["status_0_power_missing"] += 1
                elif float(power) == 0:
                    results[column]["status_0_power_zero"] += 1

            elif status == "1":
                results[column]["status_1"] += 1

                if power.upper() in ("NA", "N/A", ""):
                    results[column]["status_1_power_missing"] += 1
                elif float(power) == 0:
                    results[column]["status_1_power_zero"] += 1

        power_item = next_item(power_reader)
        status_item = next_item(status_reader)

    while power_item:
        power_only += 1
        power_item = next_item(power_reader)

    while status_item:
        status_only += 1
        status_item = next_item(status_reader)


print("\nTRANSFORMER TIMESTAMP VALIDATION")
print("Matched timestamps:", matched)
print("Power-only timestamps:", power_only)
print("Status-only timestamps:", status_only)

print("\nAVAILABILITY VS POWER")

for column, values in results.items():
    print(f"\n{column}")

    for key, count in values.items():
        print(f"  {key}: {count}")
