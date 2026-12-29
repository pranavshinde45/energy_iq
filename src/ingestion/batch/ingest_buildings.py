
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import input_file_name, current_timestamp

spark = SparkSession.builder \
    .appName("EnergyIQ_Bronze_Ingestion") \
    .master("local[*]") \
    .getOrCreate()

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("power", StringType(), True),
    StructField("current", StringType(), True),
    StructField("voltage", StringType(), True),
    StructField("frequency", StringType(), True),
    StructField("power_factor", StringType(), True)
])

building_files = [
    "acad_build_mains.csv",
    "boys_hostel_mains.csv",
    "boys_hostel_ups.csv",
    "girls_hostel_mains.csv",
    "girls_hostel_ups.csv",
    "library_build_mains.csv",
    "mess_build_mains.csv",
    "lecture_build_mains.csv",
    "facilities_build_mains.csv"
]

for file_name in building_files:

    input_path = f"data/raw/{file_name}"
    output_path = f"data/bronze/buildings/{file_name.replace('.csv', '')}"

    print(f"\nProcessing: {file_name}")

    df = spark.read \
        .option("header", "true") \
        .schema(schema) \
        .csv(input_path)

    df = df.withColumn("source_file", input_file_name()) \
           .withColumn("ingestion_timestamp", current_timestamp())

    df.write \
        .format("parquet") \
        .mode("overwrite") \
        .save(output_path)

    print(f"Bronze ingestion completed: {file_name}")

print("\nAll 9 building files ingested successfully!")

spark.stop()
