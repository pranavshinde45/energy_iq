from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, when, trim, count, from_unixtime
)

spark = SparkSession.builder \
    .appName("EnergyIQ_Silver_All_Transformers") \
    .master("local[*]") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

transformer_datasets = [
    "transformer_1",
    "transformer_2",
    "transformer_3"
]

measurement_columns = [
    "power", "current", "voltage", "power_factor"
]

for dataset in transformer_datasets:

    print(f"\n{'=' * 60}")
    print(f"Processing: {dataset}")
    print(f"{'=' * 60}")

    bronze_path = f"data/bronze/transformers/{dataset}"
    silver_path = f"data/silver/transformers/{dataset}"

    df = spark.read.parquet(bronze_path)

    bronze_count = df.count()
    print("Bronze records:", bronze_count)

    columns = [
        "timestamp", "power", "current",
        "voltage", "power_factor"
    ]

    # Standardize missing values
    for c in columns:
        df = df.withColumn(
            c,
            when(
                col(c).isNull() |
                (trim(col(c)) == "") |
                (trim(col(c)) == "NA"),
                None
            ).otherwise(trim(col(c)))
        )

    # Convert columns to numeric types
    for c in columns:
        df = df.withColumn(c, col(c).cast("double"))

    # Preserve original Unix timestamp
    df = df.withColumnRenamed(
        "timestamp", "timestamp_epoch"
    )

    # Convert timestamp to IST
    df = df.withColumn(
        "timestamp",
        from_unixtime(
            col("timestamp_epoch").cast("long")
        ).cast("timestamp")
    )

    # Timestamp validation
    null_timestamps = df.filter(
        col("timestamp").isNull()
    ).count()

    invalid_timestamps = df.filter(
        col("timestamp") < "2013-01-01"
    ).count()

    duplicate_timestamps = (
        df.groupBy("timestamp")
        .count()
        .filter(col("count") > 1)
        .count()
    )

    # Missing measurements
    print("Missing measurements:")

    missing_measurements = df.select([
        sum(
            when(col(c).isNull(), 1).otherwise(0)
        ).alias(c)
        for c in measurement_columns
    ])

    missing_measurements.show()

    print("Null timestamps:", null_timestamps)
    print("Invalid timestamps:", invalid_timestamps)
    print("Duplicate timestamps:", duplicate_timestamps)

    # Write Silver data
    df.write \
        .mode("overwrite") \
        .parquet(silver_path)

    print("Silver data written:", silver_path)

    # Read-back validation
    silver_df = spark.read.parquet(silver_path)

    silver_count = silver_df.count()

    print("Bronze count:", bronze_count)
    print("Silver count:", silver_count)
    print("Count match:", bronze_count == silver_count)

    silver_df.printSchema()

    print(f"Completed: {dataset}")

spark.stop()

print("\nAll transformer datasets processed!")