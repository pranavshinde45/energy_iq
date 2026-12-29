
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import input_file_name, current_timestamp

spark = SparkSession.builder \
    .appName("EnergyIQ_Transformer_Bronze_Ingestion") \
    .master("local[*]") \
    .getOrCreate()

schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("power", StringType(), True),
    StructField("current", StringType(), True),
    StructField("voltage", StringType(), True),
    StructField("power_factor", StringType(), True)
])

transformer_files = [
    "transformer_1.csv",
    "transformer_2.csv",
    "transformer_3.csv"
]

for file_name in transformer_files:

    input_path = f"data/raw/{file_name}"
    output_path = f"data/bronze/transformers/{file_name.replace('.csv', '')}"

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

print("\nAll 3 transformer files ingested successfully!")

spark.stop()
