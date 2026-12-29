
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from pyspark.sql.functions import input_file_name, current_timestamp

spark = SparkSession.builder \
    .appName("EnergyIQ_Reference_Bronze_Ingestion") \
    .master("local[*]") \
    .getOrCreate()

datasets = {
    "all_buildings_power.csv": (
        "aggregates/buildings_power",
        ["timestamp", "Academic", "Boys_main", "Boys_backup",
         "Facilities", "Girls_main", "Girls_backup", "Lecture",
         "Library", "Mess"]
    ),
    "all_transformer_power.csv": (
        "aggregates/transformers_power",
        ["timestamp", "transfomer_1", "transfomer_2", "transfomer_3"]
    ),
    "data_present_status_buildings.csv": (
        "availability/buildings",
        ["timestamp", "Academic", "Boys_main", "Boys_backup",
         "Facilities", "Girls_main", "Girls_backup", "Lecture",
         "Library", "Mess"]
    ),
    "data_present_status_transformers.csv": (
        "availability/transformers",
        ["timestamp", "transfomer_1", "transfomer_2", "transfomer_3"]
    )
}

for file_name, (folder, columns) in datasets.items():

    print(f"\nProcessing: {file_name}")

    schema = StructType([
        StructField(column, StringType(), True)
        for column in columns
    ])

    df = spark.read \
        .option("header", "true") \
        .schema(schema) \
        .csv(f"data/raw/{file_name}")

    df = df.withColumn("source_file", input_file_name()) \
           .withColumn("ingestion_timestamp", current_timestamp())

    output_path = f"data/bronze/{folder}"

    df.write \
        .format("parquet") \
        .mode("overwrite") \
        .save(output_path)

    print(f"Completed: {file_name}")
    print(f"Records: {df.count()}")

print("\nAll 4 reference datasets ingested successfully!")

spark.stop()
