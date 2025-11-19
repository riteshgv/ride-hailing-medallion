from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

import sys

builder = (
    SparkSession.builder
    .appName("GoldETL")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

print("=== START GOLD ETL ===")

try:
    bronze_path = "/home/ritesh/ride-hailing/project/data/delta/bronze"
    print(f"Reading bronze table from: {bronze_path}")

    df_bronze = spark.read.format("delta").load(bronze_path)
    print("Bronze schema:")
    df_bronze.printSchema()

    print("Bronze sample:")
    df_bronze.show(5)

except Exception as e:
    print("ERROR WHILE READING BRONZE TABLE:")
    print(str(e))
    sys.exit(1)

# Example transformation
df_gold = df_bronze \
    .withColumnRenamed("event_timestamp", "ts") \
    .withColumnRenamed("event_type", "type")

gold_path = "/home/ritesh/ride-hailing/project/data/delta/gold"

try:
    print(f"Writing gold table into: {gold_path}")
    df_gold.write.format("delta").mode("overwrite").save(gold_path)
    print("Gold table written successfully!")

except Exception as e:
    print("ERROR WHILE WRITING GOLD TABLE:")
    print(str(e))
    sys.exit(1)

spark.stop()
print("=== GOLD ETL FINISHED ===")
