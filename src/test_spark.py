from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("EnergyIQ-Individual")
    .master("local[*]")
    .getOrCreate()
)

print("Spark Session Created Successfully!")
print("Spark Version:", spark.version)


data = [
    (1, "Academic", 45000),
    (2, "Library", 25000),
    (3, "Boys Hostel", 60000),
    (4, "Girls Hostel", 55000),
    (5, "Mess", 35000)
]

columns = ["meter_id", "building", "power_watts"]

df = spark.createDataFrame(data, columns)

df.show()

df.groupBy("building").sum("power_watts").show()



spark.stop()