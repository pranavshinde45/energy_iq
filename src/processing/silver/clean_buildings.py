from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, when, trim, count
from pyspark.sql.functions import from_unixtime

spark = SparkSession.builder \
    .appName("EnergyIQ_Silver_Processing") \
    .master("local[*]") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

bronze_path = "data/bronze/buildings/acad_build_mains"

df = spark.read.parquet(bronze_path)

print("Bronze records:", df.count())

df.printSchema()

df.show(5, truncate=False)
columns = [
    "timestamp", "power", "current",
    "voltage", "frequency", "power_factor"
]

missing_counts = df.select([
    sum(
        when(
            col(c).isNull() |
            (trim(col(c)) == "") |
            (trim(col(c)) == "NA"),
            1
        ).otherwise(0)
    ).alias(c)
    for c in columns
])

print("Missing value counts:")
missing_counts.show()

for c in columns:
    df = df.withColumn(
        c,
        when(
            (trim(col(c)) == "NA") | (trim(col(c)) == ""),
            None
        ).otherwise(col(c))
    )

print("After standardizing missing values:")
df.select(columns).show(5, truncate=False)

numeric_columns = [
    "timestamp", "power", "current",
    "voltage", "frequency", "power_factor"
]

for c in numeric_columns:
    df = df.withColumn(c, col(c).cast("double"))

print("Updated schema:")
df.printSchema()

df.select(numeric_columns).show(5, truncate=False)

df = df.withColumnRenamed("timestamp", "timestamp_epoch")

df = df.withColumn(
    "timestamp",
    from_unixtime(
        col("timestamp_epoch").cast("long")
    ).cast("timestamp")
)

print("Timestamp after IST conversion:")
df.select("timestamp_epoch", "timestamp").show(5, truncate=False)


print("Timestamp validation:")

df.select(
    count(when(col("timestamp").isNull(), 1)).alias("null_timestamps"),
    count(when(col("timestamp") < "2013-01-01", 1)).alias("invalid_timestamps")
).show()

print("Duplicate timestamp validation:")

duplicate_count = (
    df.groupBy("timestamp")
      .count()
      .filter(col("count") > 1)
      .count()
)

print("Duplicate timestamps:", duplicate_count)

print("Invalid numeric values:")

measurement_columns = [
    "power", "current", "voltage",
    "frequency", "power_factor"
]

df.select([
    count(when(col(c).isNull(), 1)).alias(c)
    for c in measurement_columns
]).show()

silver_path = "data/silver/buildings/acad_build_mains"

df.write \
    .mode("overwrite") \
    .parquet(silver_path)

print("Silver data written successfully!")

print("Validating Silver data...")

silver_df = spark.read.parquet(silver_path)

print("Silver record count:", silver_df.count())

print("Silver schema:")
silver_df.printSchema()

print("Silver sample:")
silver_df.show(5, truncate=False)


print("Validating Silver data...")

silver_df = spark.read.parquet(silver_path)

print("Silver record count:", silver_df.count())

silver_df.printSchema()

silver_df.show(5, truncate=False)
spark.stop()