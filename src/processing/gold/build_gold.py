
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, date_trunc, to_date,
    avg, sum, count, max, min
)

spark = SparkSession.builder \
    .appName("EnergyIQ_Gold_Processing") \
    .master("local[*]") \
    .getOrCreate()

spark.conf.set("spark.sql.session.timeZone", "Asia/Kolkata")

# Read Silver dataset
silver_path = "data/silver/buildings/acad_build_mains"
df = spark.read.parquet(silver_path)

print("Silver records:", df.count())
df.printSchema()
df.show(5, truncate=False)

# 1. Hourly aggregation
hourly_df = df.groupBy(
    date_trunc("hour", col("timestamp")).alias("hour")
).agg(
    avg("power").alias("avg_power_watts"),
    sum("power").alias("total_power_watts"),
    count("power").alias("valid_power_readings"),
    count("*").alias("total_readings")
).withColumn(
    "estimated_energy_kwh",
    col("total_power_watts") / 60000
)

print("Hourly electricity aggregation:")
hourly_df.orderBy("hour").show(10, truncate=False)

# 2. Daily aggregation
daily_df = df.groupBy(
    to_date(col("timestamp")).alias("date")
).agg(
    avg("power").alias("avg_power_watts"),
    sum("power").alias("total_power_watts"),
    count("power").alias("valid_power_readings"),
    count("*").alias("total_readings")
).withColumn(
    "estimated_energy_kwh",
    col("total_power_watts") / 60000
)

print("Daily electricity aggregation:")
daily_df.orderBy("date").show(10, truncate=False)

# 3. Daily performance metrics
daily_metrics_df = df.groupBy(
    to_date(col("timestamp")).alias("date")
).agg(
    avg("power").alias("avg_power_watts"),
    max("power").alias("peak_power_watts"),
    min("power").alias("min_power_watts"),
    avg("voltage").alias("avg_voltage"),
    avg("current").alias("avg_current"),
    avg("power_factor").alias("avg_power_factor")
)

print("Daily performance metrics:")
daily_metrics_df.orderBy("date").show(10, truncate=False)



gold_base_path = "data/gold/buildings/acad_build_mains"

hourly_df.write \
    .mode("overwrite") \
    .parquet(f"{gold_base_path}/hourly")


daily_df.write \
    .mode("overwrite") \
    .parquet(f"{gold_base_path}/daily")


daily_metrics_df.write \
    .mode("overwrite") \
    .parquet(f"{gold_base_path}/daily_metrics")

print("Gold datasets saved successfully!")


# 5. Validate Gold datasets

hourly_check = spark.read.parquet(
    f"{gold_base_path}/hourly"
)

daily_check = spark.read.parquet(
    f"{gold_base_path}/daily"
)

metrics_check = spark.read.parquet(
    f"{gold_base_path}/daily_metrics"
)

print("Hourly Gold records:", hourly_check.count())
print("Daily Gold records:", daily_check.count())
print("Daily Metrics records:", metrics_check.count())

print("Hourly Gold schema:")
hourly_check.printSchema()

print("Daily Gold schema:")
daily_check.printSchema()

# 6. Check hourly data completeness

print("Hours with fewer than 60 readings:",
      hourly_check.filter(col("total_readings") < 60).count())

print("Hours with exactly 60 readings:",
      hourly_check.filter(col("total_readings") == 60).count())

print("Hours with more than 60 readings:",
      hourly_check.filter(col("total_readings") > 60).count())

print("Sample incomplete hours:")

hourly_check.filter(
    col("total_readings") < 60
).select(
    "hour",
    "total_readings",
    "valid_power_readings",
    "estimated_energy_kwh"
).orderBy("hour").show(20, truncate=False)

print("Days with fewer than 1440 readings:",
      daily_check.filter(
          col("total_readings") < 1440
      ).count())

print("Days with exactly 1440 readings:",
      daily_check.filter(
          col("total_readings") == 1440
      ).count())

print("Sample incomplete days:")

daily_check.filter(
    col("total_readings") < 1440
).select(
    "date",
    "total_readings",
    "valid_power_readings",
    "estimated_energy_kwh"
).orderBy("date").show(20, truncate=False)

# 7. Check missing power readings

print("Hourly groups with missing power:",
      hourly_check.filter(
          col("valid_power_readings") < col("total_readings")
      ).count())

print("Daily groups with missing power:",
      daily_check.filter(
          col("valid_power_readings") < col("total_readings")
      ).count())

print("Hourly groups with NULL power:")

hourly_check.filter(
    col("valid_power_readings") < col("total_readings")
).show(truncate=False)


print("Daily groups with NULL power:")

daily_check.filter(
    col("valid_power_readings") < col("total_readings")
).show(truncate=False)
spark.stop()
