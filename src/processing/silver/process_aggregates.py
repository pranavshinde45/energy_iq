from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, when, trim, count, from_unixtime
)

spark = SparkSession.builder \
    .appName("EnergyIQ_Silver_Aggregates") \
    .master("local[*]") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

datasets = {
    "buildings_power": {
        "path": "data/bronze/aggregates/buildings_power",
        "columns": [
            "Academic", "Boys_main", "Boys_backup",
            "Facilities", "Girls_main", "Girls_backup",
            "Lecture", "Library", "Mess"
        ]
    },
    "transformers_power": {
        "path": "data/bronze/aggregates/transformers_power",
        "columns": [
            "transfomer_1", "transfomer_2", "transfomer_3"
        ]
    }
}

for dataset, config in datasets.items():

    print(f"\n{'=' * 60}")
    print(f"Processing: {dataset}")
    print(f"{'=' * 60}")

    df = spark.read.parquet(config["path"])

    bronze_count = df.count()
    print("Bronze records:", bronze_count)

    # Standardize missing values
    columns = ["timestamp"] + config["columns"]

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

    # Convert Unix timestamp and power columns
    for c in columns:
        df = df.withColumn(c, col(c).cast("double"))

    # Preserve original timestamp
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

    # Standardize transformer column names
    if dataset == "transformers_power":
        for i in range(1, 4):
            df = df.withColumnRenamed(
                f"transfomer_{i}",
                f"transformer_{i}"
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

    print("Null timestamps:", null_timestamps)
    print("Invalid timestamps:", invalid_timestamps)
    print("Duplicate timestamps:", duplicate_timestamps)

    # Missing power validation
    power_columns = [
        f"transformer_{i}" for i in range(1, 4)
    ] if dataset == "transformers_power" else config["columns"]

    print("Missing power values:")

    df.select([
        sum(
            when(col(c).isNull(), 1).otherwise(0)
        ).alias(c)
        for c in power_columns
    ]).show()

    # Write Silver data
    silver_path = f"data/silver/aggregates/{dataset}"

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
    silver_df.show(3, truncate=False)

    print(f"Completed: {dataset}")

spark.stop()

print("\nAll aggregate datasets processed!")