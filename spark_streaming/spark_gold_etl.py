from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from delta.tables import DeltaTable
from delta import configure_spark_with_delta_pip

import sys

builder = (
    SparkSession.builder
    .appName("GoldETL")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)

spark = configure_spark_with_delta_pip(builder).getOrCreate()

silver_path = "/home/ritesh/ride-hailing/project/data/delta/silver"
gold_path = "/home/ritesh/ride-hailing/project/data/delta/gold"

silver_df = spark.read.format("delta").load(silver_path)

# 1️⃣ Daily rides
daily_rides = silver_df.groupBy("date").count() \
    .withColumnRenamed("count", "daily_ride_count")

# 2️⃣ Ride by vehicle type
# rides_by_type = silver_df.groupBy("vehicle_type").count() \
#     .withColumnRenamed("count", "ride_count")

# 3️⃣ Heatmap grid (approx location grouping)
heatmap = silver_df.withColumn("lat_bucket", round(col("latitude"), 2)) \
                   .withColumn("lon_bucket", round(col("longitude"), 2)) \
                   .groupBy("lat_bucket", "lon_bucket").count()

# 4️⃣ Distance estimation (dummy formula)
# Not GPS accurate, but good for learning
distance_df = silver_df.withColumn(
    "distance_km",
    abs(col("latitude") * 111 - col("longitude") * 111)  # crude approx
)

# MERGE Logic for Gold Layer
def merge_to_delta(df, table_name):
    target = f"{gold_path}/{table_name}"

    if DeltaTable.isDeltaTable(spark, target):
        delta_table = DeltaTable.forPath(spark, target)
        delta_table.alias("t").merge(
            df.alias("s"),
            "t.date = s.date"
        ).whenMatchedUpdateAll() \
         .whenNotMatchedInsertAll() \
         .execute()
    else:
        df.write.format("delta").mode("overwrite").save(target)

merge_to_delta(daily_rides, "daily_rides")
# merge_to_delta(rides_by_type, "rides_by_type")
merge_to_delta(heatmap, "heatmap")
merge_to_delta(distance_df, "estimated_distance")

print("Gold ETL Completed Successfully!")
