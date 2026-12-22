"""Day 1 check: can Spark read the sensor topic? Not the real streaming job."""
import os
import sys

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check-kafka").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

messages = (
    spark.read.format("kafka")
    .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
    .option("subscribe", "sensor-readings")
    .load()
    .selectExpr("partition", "CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value")
)
messages.groupBy("partition").count().orderBy("partition").show()
messages.show(5, truncate=False)

total = messages.count()
spark.stop()
print(f"Spark read {total} messages from sensor-readings")
sys.exit(0 if total else "No messages found: run the simulator first")
