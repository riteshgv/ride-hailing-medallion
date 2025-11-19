'''
spark-submit \
  --master local[*] \
  --packages io.delta:delta-spark_2.12:3.1.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  spark_bronze_stream.py

'''

'''
Open pyspark shell with delta enabled
pyspark \
  --packages io.delta:delta-spark_2.12:3.1.0 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog

'''

from pyspark.sql import SparkSession
from pyspark.sql.functions import col,from_json
from pyspark.sql.types import StructType,StructField,DoubleType,IntegerType,StringType

spark = (
    SparkSession.builder.appName("RideHailingBronzeStream")
    .config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.jars.packages", 
        "io.delta:delta-core_2.12:3.1.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.kafka:kafka-clients:3.5.0"
    )
    .config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("ride_id",IntegerType(),True),
    StructField("driver_id",IntegerType(),True),
    StructField("lat",DoubleType(),True),
    StructField("lon",DoubleType(),True),
    StructField("timestamp",DoubleType(),True)
])

# Read Stream from Kafka

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers","localhost:9092")
    .option("subscribe","ride_events")
    .option("startingOffsets","earliest")
    .load()
)

json_df = df.selectExpr("CAST(value as STRING) as json_str")

parsed_df = json_df.select(from_json(col("json_str"),schema).alias("data")).select("data.*")

bronze_path = "/home/ritesh/ride-hailing/project/data/delta/bronze"
print("Writing to delta table")
query = (
    parsed_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation",bronze_path+"/_checkpoint")
    .start(bronze_path)
)
print("Streaming query..")

query.awaitTermination()
