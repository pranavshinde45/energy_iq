from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("EnergyIQ_Bronze_Validation") \
    .master("local[*]") \
    .getOrCreate()

path = "data/bronze/buildings/acad_build_mains"

df = spark.read.parquet(path)

df.printSchema()

print("Total records:", df.count())

df.show(5, truncate=False)

spark.stop()