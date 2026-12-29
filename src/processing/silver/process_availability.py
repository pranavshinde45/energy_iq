from pyspark.sql import SparkSession
from pyspark.sql.functions import col, trim, when, count

spark = SparkSession.builder \
    .appName("EnergyIQ_Silver_Availability") \
    .master("local[*]") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

datasets = {
    "buildings": {
        "path": "data/bronze/availability/buildings",
        "columns": [
            "Academic", "Boys_main", "Boys_backup",
            "Facilities", "Girls_main", "Girls_backup",
            "Lecture", "Library", "Mess"
        ]
    },
    "transformers": {
        "path": "data/bronze/availability/transformers",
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

    # Parse timestamp
    df = df.withColumn(
        "timestamp",
        col("timestamp").cast("timestamp")
    )

    # Convert status columns to integer
    for c in config["columns"]:
        df = df.withColumn(
            c,
            when(
                col(c).isNull() |
                (trim(col(c)) == "") |
                (trim(col(c)) == "NA"),
                None
            ).otherwise(trim(col(c)).cast("integer"))
        )

    # Timestamp validation
    print("Null timestamps:", df.filter(
        col("timestamp").isNull()
    ).count())

    print("Duplicate timestamps:", (
        df.groupBy("timestamp")
        .count()
        .filter(col("count") > 1)
        .count()
    ))

    # Validate status values
    print("Invalid status values:")

    for c in config["columns"]:
        invalid_count = df.filter(
            col(c).isNotNull() & (~col(c).isin(0, 1))
        ).count()

        if invalid_count > 0:
            print(c, invalid_count)

    # Status counts
    print("Status distribution:")

    for c in config["columns"]:
        print(f"\n{c}")
        df.groupBy(c).count().orderBy(c).show()

    # Write Silver
    silver_path = f"data/silver/availability/{dataset}"

    df.write \
        .mode("overwrite") \
        .parquet(silver_path)

    print("Silver written:", silver_path)

    # Read-back validation
    silver_df = spark.read.parquet(silver_path)

    silver_count = silver_df.count()

    print("Bronze count:", bronze_count)
    print("Silver count:", silver_count)
    print("Count match:", bronze_count == silver_count)

    silver_df.printSchema()

    print(f"Completed: {dataset}")

spark.stop()

print("\nAll availability datasets processed!")