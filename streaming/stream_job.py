"""Validate, store and aggregate sensor readings from Kafka.

Three independent streaming queries, each with its own checkpoint:

  readings      valid records   -> sensor_readings, then anomaly detection
  metrics       valid records   -> 1-minute windows -> sensor_metrics_1m
  dead-letters  invalid records -> Kafka topic sensor-readings-dlq, and dead_letters

Spark may replay a batch after a crash. Every database write uses a primary key
and ON CONFLICT, so a replay does not create duplicate rows.
"""
from __future__ import annotations

import os
import signal
import time

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from storage import write_dead_letters, write_metrics, write_readings

SOURCE_TOPIC = "sensor-readings"
DEAD_LETTER_TOPIC = "sensor-readings-dlq"
CHECKPOINTS = os.getenv("CHECKPOINT_DIR", "/checkpoints")
TRIGGER = os.getenv("TRIGGER", "10 seconds")
WATERMARK = "2 minutes"

SCHEMA = "machine_id STRING, sensor_type STRING, value DOUBLE, event_time TIMESTAMP"

# Physically possible values. Anything outside is a broken sensor, not an anomaly.
VALID_RANGES = {"temperature": (-50, 200), "vibration": (0, 50), "pressure": (0, 300)}


def build_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("sensor-stream")
        .config("spark.sql.session.timeZone", "UTC")
        # The default of 200 shuffle partitions is far too many for one laptop.
        .config("spark.sql.shuffle.partitions", "6")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )


def read_kafka(spark: SparkSession, servers: str) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", SOURCE_TOPIC)
        # Used only on the first run; afterwards the checkpoint decides.
        .option("startingOffsets", "earliest")
        # Keeps the first batch after downtime to a manageable size.
        .option("maxOffsetsPerTrigger", 300_000)
        .load()
    )


def error_reason() -> Column:
    """Why a parsed record is invalid, or NULL if it is valid."""
    def absent(field: str) -> Column:
        return F.get_json_object("text", f"$.{field}").isNull()

    fields = ("machine_id", "sensor_type", "value", "event_time")
    any_absent = F.lit(False)
    any_unparsed = F.lit(False)
    for field in fields:
        any_absent = any_absent | absent(field)
        any_unparsed = any_unparsed | F.col(field).isNull()

    in_range = F.lit(False)
    for sensor, (low, high) in VALID_RANGES.items():
        in_range = in_range | ((F.col("sensor_type") == sensor) & F.col("value").between(low, high))

    return (
        F.when(F.get_json_object("text", "$").isNull(), "invalid_json")
        .when(any_absent, "missing_field")
        # The field is present, but from_json could not convert it.
        .when(any_unparsed, "wrong_type")
        .when(~F.col("sensor_type").isin(*VALID_RANGES), "unknown_sensor")
        .when(~in_range, "impossible_value")
        # One reading from the future would push the watermark forward and make
        # every normal reading look late.
        .when(F.col("event_time") > F.col("timestamp") + F.expr("INTERVAL 1 MINUTE"), "future_time")
    )


def parse(raw: DataFrame) -> DataFrame:
    """Add the message fields and error_reason to raw Kafka rows."""
    return (
        raw.withColumn("text", F.col("value").cast("string"))
        .withColumn("record", F.from_json("text", SCHEMA))
        .select(
            "key", "topic", "partition", "offset", "timestamp", "text",
            F.col("value").alias("original"),
            "record.*",
        )
        .withColumn("error_reason", error_reason())
    )


def valid_readings(raw: DataFrame) -> DataFrame:
    return (
        parse(raw)
        .filter(F.col("error_reason").isNull())
        .select("machine_id", "sensor_type", "event_time", "value")
    )


def dead_letters(raw: DataFrame) -> DataFrame:
    """Invalid records, byte for byte, with the reason and origin as headers."""
    def header(name: str, value: Column) -> Column:
        return F.struct(F.lit(name).alias("key"), value.cast("string").cast("binary").alias("value"))

    return (
        parse(raw)
        .filter(F.col("error_reason").isNotNull())
        .select(
            "key",
            F.col("original").alias("value"),
            F.col("partition").alias("source_partition"),
            F.col("offset").alias("source_offset"),
            F.col("timestamp").alias("received_at"),
            "error_reason",
            F.array(
                header("error_reason", F.col("error_reason")),
                header("source_topic", F.col("topic")),
                header("source_partition", F.col("partition")),
                header("source_offset", F.col("offset")),
            ).alias("headers"),
        )
    )


def one_minute_metrics(readings: DataFrame) -> DataFrame:
    return (
        readings.withWatermark("event_time", WATERMARK)
        .groupBy(F.window("event_time", "1 minute"), "machine_id", "sensor_type")
        .agg(
            F.avg("value").alias("avg_value"),
            F.min("value").alias("min_value"),
            F.max("value").alias("max_value"),
            F.stddev("value").alias("stddev_value"),
            F.count("*").alias("reading_count"),
        )
        .select(
            "machine_id", "sensor_type", F.col("window.start").alias("window_start"),
            "avg_value", "min_value", "max_value", "stddev_value", "reading_count",
        )
    )


def start_database_queries(raw: DataFrame, checkpoints: str = CHECKPOINTS) -> None:
    readings = valid_readings(raw)
    (
        readings.writeStream.queryName("readings")
        .foreachBatch(write_readings)
        .option("checkpointLocation", f"{checkpoints}/readings")
        .trigger(processingTime=TRIGGER)
        .start()
    )
    (
        one_minute_metrics(readings).writeStream.queryName("metrics")
        # "update" emits a window whenever it changes. "append" would hold each
        # window back until the watermark passes, about 3 minutes later.
        .outputMode("update")
        .foreachBatch(write_metrics)
        .option("checkpointLocation", f"{checkpoints}/metrics")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def start_dead_letter_query(raw: DataFrame, servers: str, checkpoints: str = CHECKPOINTS) -> None:
    def write(batch: DataFrame, batch_id: int) -> None:
        batch.persist()  # used twice; without this Spark would read Kafka again
        try:
            (
                batch.select("key", "value", "headers").write.format("kafka").mode("append")
                .option("kafka.bootstrap.servers", servers)
                .option("topic", DEAD_LETTER_TOPIC)
                .save()
            )
            write_dead_letters(batch)
        finally:
            batch.unpersist()

    (
        dead_letters(raw).writeStream.queryName("dead-letters")
        .foreachBatch(write)
        .option("checkpointLocation", f"{checkpoints}/dead-letters")
        .trigger(processingTime=TRIGGER)
        .start()
    )


def last_batch(query: StreamingQuery) -> int | None:
    """Id of the last finished batch, or None before the first one."""
    progress = query.lastProgress
    return progress["batchId"] if progress else None


def run_until_stopped(spark: SparkSession, timeout: float = 30) -> None:
    """Wait for Ctrl+C or SIGTERM, then let running batches finish.

    Stopping halfway through a batch would also be safe, because the batch is
    replayed on the next start. Waiting just avoids the extra work.
    """
    stopping = False

    def request_stop(*_) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)

    while not stopping:
        # Raises if any query fails, so the job stops visibly instead of half-running.
        spark.streams.awaitAnyTermination(1)

    print("Stopping after the current batches...", flush=True)
    spark.sparkContext.setLogLevel("OFF")  # an interrupted batch would log a stack trace
    deadline = time.monotonic() + timeout
    waiting = {query: last_batch(query) for query in spark.streams.active}
    while waiting and time.monotonic() < deadline:
        for query, batch in list(waiting.items()):
            if not query.status["isTriggerActive"] or last_batch(query) != batch:
                query.stop()
                del waiting[query]
        time.sleep(0.1)
    spark.stop()
    print("Stopped.", flush=True)


def main() -> None:
    servers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")
    raw = read_kafka(spark, servers)
    start_database_queries(raw)
    start_dead_letter_query(raw, servers)
    print("Streaming job is running. Press Ctrl+C to stop.", flush=True)
    run_until_stopped(spark)


if __name__ == "__main__":
    main()
