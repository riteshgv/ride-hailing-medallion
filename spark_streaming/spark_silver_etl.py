from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("SilverRideETL") \
    .getOrCreate()

bronze_path = "/home/ritesh/ride-hailing/project/data/delta/bronze"
silver_path = "/home/ritesh/ride-hailing/project/data/delta/silver"

bronze_df = spark.read.format("delta").load(bronze_path)

# Clean/transform
silver_df = bronze_df \
    .withColumn("event_time", from_unixtime("timestamp")) \
    .withColumn("date", to_date(from_unixtime("timestamp"))) \
    .dropDuplicates(["ride_id", "timestamp"])

# Write to Silver (Upsert/Merge)
from delta.tables import DeltaTable

if DeltaTable.isDeltaTable(spark, silver_path):
    silver_table = DeltaTable.forPath(spark, silver_path)
    silver_table.alias("t").merge(
        silver_df.alias("s"),
        "t.ride_id = s.ride_id"
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()
else:
    silver_df.write.format("delta").mode("overwrite").save(silver_path)
