from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, date_trunc, to_date,
    avg, sum, count, max, min
)

spark = SparkSession.builder \
    .appName("EnergyIQ_Gold_All_Meters") \
    .master("local[*]") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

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
        "mess_build_mains"
    ],
    "transformers": [
        "transformer_1",
        "transformer_2",
        "transformer_3"
    ]
}

for category, names in datasets.items():

    for name in names:

        print(f"\n{'=' * 60}")
        print(f"Processing {category}: {name}")
        print(f"{'=' * 60}")

        silver_path = f"data/silver/{category}/{name}"
        gold_path = f"data/gold/{category}/{name}"

        df = spark.read.parquet(silver_path)

        print("Silver records:", df.count())

        # Hourly aggregation
        hourly_df = df.groupBy(
            date_trunc("hour", col("timestamp")).alias("hour")
        ).agg(
            avg("power").alias("avg_power_watts"),
            max("power").alias("peak_power_watts"),
            sum("power").alias("total_power_watts"),
            count("power").alias("valid_power_readings"),
            count("*").alias("total_readings")
        ).withColumn(
            "estimated_energy_kwh",
            col("total_power_watts") / 60000
        )

        # Daily aggregation
        daily_df = df.groupBy(
            to_date(col("timestamp")).alias("date")
        ).agg(
            avg("power").alias("avg_power_watts"),
            max("power").alias("peak_power_watts"),
            min("power").alias("min_power_watts"),
            sum("power").alias("total_power_watts"),
            count("power").alias("valid_power_readings"),
            count("*").alias("total_readings")
        ).withColumn(
            "estimated_energy_kwh",
            col("total_power_watts") / 60000
        )

        # Daily electrical performance metrics
        metric_expressions = [
            avg("power").alias("avg_power_watts"),
            max("power").alias("peak_power_watts"),
            min("power").alias("min_power_watts"),
            avg("voltage").alias("avg_voltage"),
            avg("current").alias("avg_current"),
            avg("power_factor").alias("avg_power_factor")
        ]

        if "frequency" in df.columns:
            metric_expressions.append(
                avg("frequency").alias("avg_frequency")
            )

        daily_metrics_df = df.groupBy(
            to_date(col("timestamp")).alias("date")
        ).agg(*metric_expressions)

        # Write Gold datasets
        hourly_df.write.mode("overwrite").parquet(
            f"{gold_path}/hourly"
        )

        daily_df.write.mode("overwrite").parquet(
            f"{gold_path}/daily"
        )

        daily_metrics_df.write.mode("overwrite").parquet(
            f"{gold_path}/daily_metrics"
        )

        # Read-back validation
        hourly_check = spark.read.parquet(
            f"{gold_path}/hourly"
        )

        daily_check = spark.read.parquet(
            f"{gold_path}/daily"
        )

        metrics_check = spark.read.parquet(
            f"{gold_path}/daily_metrics"
        )

        print("Hourly records:", hourly_check.count())
        print("Daily records:", daily_check.count())
        print("Daily metrics records:", metrics_check.count())

        print(
            "Hourly missing power groups:",
            hourly_check.filter(
                col("valid_power_readings") <
                col("total_readings")
            ).count()
        )

        print(
            "Daily missing power groups:",
            daily_check.filter(
                col("valid_power_readings") <
                col("total_readings")
            ).count()
        )

        print(f"Completed: {name}")

spark.stop()

print("\nAll 12 meter Gold datasets processed!")