
from pathlib import Path
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("EnergyIQ_Gold_Validation")
    .master("local[*]")
    .getOrCreate()
)

BASE = Path("data/gold")

datasets = {
    "buildings": [
        "acad_build_mains",
        "boys_hostel_mains",
        "boys_hostel_ups",
        "facilities_build_mains",
        "girls_hostel_mains",
        "girls_hostel_ups",
        "lecture_build_mains",
        "library_build_mains",
        "mess_build_mains",
    ],
    "transformers": [
        "transformer_1",
        "transformer_2",
        "transformer_3",
    ],
}

outputs = ["hourly", "daily", "daily_metrics"]

print("\nGOLD LAYER VALIDATION")
print("=" * 70)

total_checks = 0
failed_checks = 0

for category, meters in datasets.items():
    for meter in meters:
        for output in outputs:
            path = BASE / category / meter / output

            try:
                df = spark.read.parquet(str(path))
                count = df.count()
                columns = df.columns

                valid = count > 0 and len(columns) > 0

                print(
                    f"{category}/{meter}/{output} | "
                    f"Rows: {count} | "
                    f"Columns: {len(columns)} | "
                    f"{'PASS' if valid else 'FAIL'}"
                )

                if not valid:
                    failed_checks += 1

            except Exception as e:
                print(
                    f"{category}/{meter}/{output} | FAIL | {e}"
                )
                failed_checks += 1

            total_checks += 1

print("\n" + "=" * 70)
print(f"Total checks: {total_checks}")
print(f"Failed checks: {failed_checks}")
print(f"Passed checks: {total_checks - failed_checks}")

spark.stop()
