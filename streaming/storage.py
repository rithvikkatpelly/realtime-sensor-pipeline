"""TimescaleDB writes for the streaming job.

Spark's JDBC writer cannot upsert, so each Spark partition opens a connection,
COPYs its rows into a temporary table and merges them with INSERT ... ON
CONFLICT, all in one transaction. psycopg reads the connection settings from
the standard PGHOST, PGUSER, PGPASSWORD and PGDATABASE variables.
"""
from __future__ import annotations

from collections.abc import Callable, Iterable

import psycopg
from pyspark.sql import DataFrame, Row
from pyspark.sql import functions as F

READING_COLUMNS = ("machine_id", "sensor_type", "event_time", "value")
DEAD_LETTER_COLUMNS = ("source_partition", "source_offset", "received_at", "error_reason")
METRIC_COLUMNS = (
    "machine_id", "sensor_type", "window_start",
    "avg_value", "min_value", "max_value", "stddev_value", "reading_count",
)

INSERT_READINGS = """
    INSERT INTO sensor_readings (machine_id, sensor_type, event_time, value)
    SELECT machine_id, sensor_type, event_time, value FROM incoming
    ON CONFLICT DO NOTHING
"""

UPSERT_METRICS = """
    INSERT INTO sensor_metrics_1m (
        machine_id, sensor_type, window_start,
        avg_value, min_value, max_value, stddev_value, reading_count)
    SELECT machine_id, sensor_type, window_start,
           avg_value, min_value, max_value, stddev_value, reading_count
    FROM incoming
    ON CONFLICT (machine_id, sensor_type, window_start) DO UPDATE SET
        avg_value = EXCLUDED.avg_value,
        min_value = EXCLUDED.min_value,
        max_value = EXCLUDED.max_value,
        stddev_value = EXCLUDED.stddev_value,
        reading_count = EXCLUDED.reading_count,
        updated_at = now()
"""

# Fixed alarm levels, well above normal operation.
INSERT_THRESHOLD_ANOMALIES = """
    INSERT INTO anomalies (machine_id, sensor_type, event_time, rule, value)
    SELECT machine_id, sensor_type, event_time, 'threshold', value
    FROM incoming
    JOIN (VALUES ('temperature', 85.0), ('vibration', 5.5), ('pressure', 125.0))
         AS alarm (sensor_type, max_value) USING (sensor_type)
    WHERE value > max_value
    ON CONFLICT DO NOTHING
"""

# Compare each reading with a baseline: the same sensor's previous readings, up
# to 120 of them from the last 10 minutes. The baseline is computed once per
# sensor and 10-second slot, from readings before that slot, which is several
# times cheaper than doing it for every reading.
#
# This is a robust z-score: the median and interquartile range replace the mean
# and standard deviation, which a recent spike would inflate. For normally
# distributed data, IQR / 1.349 equals the standard deviation.
#
# The cutoff is 6 rather than the textbook 3: at 300 readings per second, a
# cutoff of 3 would raise a false alarm about once a second.
INSERT_ZSCORE_ANOMALIES = """
    INSERT INTO anomalies (machine_id, sensor_type, event_time, rule, value, score)
    SELECT i.machine_id, i.sensor_type, i.event_time, 'zscore', i.value, z.score
    FROM (
        SELECT DISTINCT machine_id, sensor_type,
               date_bin('10 seconds', event_time, 'epoch') AS start
        FROM incoming
    ) AS slot
    CROSS JOIN LATERAL (
        SELECT count(*) AS readings,
               percentile_cont(ARRAY[0.25, 0.5, 0.75]) WITHIN GROUP (ORDER BY value) AS q
        FROM (
            SELECT r.value
            FROM sensor_readings r
            WHERE r.machine_id = slot.machine_id
              AND r.sensor_type = slot.sensor_type
              AND r.event_time < slot.start
              AND r.event_time >= slot.start - INTERVAL '10 minutes'
            ORDER BY r.event_time DESC
            LIMIT 120
        ) AS recent
    ) AS baseline
    JOIN incoming i
      ON i.machine_id = slot.machine_id
     AND i.sensor_type = slot.sensor_type
     AND i.event_time >= slot.start
     AND i.event_time < slot.start + INTERVAL '10 seconds'
    CROSS JOIN LATERAL (
        SELECT (i.value - q[2]) / NULLIF((q[3] - q[1]) / 1.349, 0) AS score
    ) AS z
    WHERE baseline.readings >= 30 AND abs(z.score) > 6
    ON CONFLICT DO NOTHING
"""

INSERT_DEAD_LETTERS = """
    INSERT INTO dead_letters (source_partition, source_offset, received_at, error_reason)
    SELECT source_partition, source_offset, received_at, error_reason FROM incoming
    ON CONFLICT DO NOTHING
"""


def _copy_incoming(cursor: psycopg.Cursor, columns: tuple[str, ...], target: str,
                   rows: Iterable[Row]) -> int:
    """Load rows into a temporary table shaped like the target; return the row count."""
    names = ", ".join(columns)
    cursor.execute(
        f"CREATE TEMP TABLE incoming ON COMMIT DROP AS SELECT {names} FROM {target} WITH NO DATA"
    )
    count = 0
    with cursor.copy(f"COPY incoming ({names}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
            count += 1
    cursor.execute("ANALYZE incoming")
    return count


def _save_partition(columns: tuple[str, ...], target: str,
                    statements: tuple[str, ...]) -> Callable[[Iterable[Row]], None]:
    def save(rows: Iterable[Row]) -> None:
        # Leaving the block commits; an exception rolls everything back.
        with psycopg.connect() as connection, connection.cursor() as cursor:
            if _copy_incoming(cursor, columns, target, rows):
                for statement in statements:
                    cursor.execute(statement)

    return save


def _utc_text(column: str):
    """Format a timestamp with an explicit UTC marker.

    Spark hands timestamps to Python without a time zone, so passing them
    straight to the database would depend on the container's local time.
    """
    return F.date_format(column, "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").alias(column)


def write_readings(batch: DataFrame, batch_id: int) -> None:
    # Do not repartition here: Kafka keys keep each machine in one partition, so
    # its earlier readings are already saved when the z-score query looks back.
    rows = batch.select("machine_id", "sensor_type", _utc_text("event_time"), "value")
    rows.foreachPartition(_save_partition(
        READING_COLUMNS, "sensor_readings",
        (INSERT_READINGS, INSERT_THRESHOLD_ANOMALIES, INSERT_ZSCORE_ANOMALIES),
    ))


def write_metrics(batch: DataFrame, batch_id: int) -> None:
    rows = batch.withColumn("window_start", _utc_text("window_start")).select(*METRIC_COLUMNS)
    rows.foreachPartition(_save_partition(METRIC_COLUMNS, "sensor_metrics_1m", (UPSERT_METRICS,)))


def write_dead_letters(batch: DataFrame) -> None:
    """Record why and when each bad record failed, so the dashboard can count them.

    The Kafka partition and offset identify a record, so unlike the dead-letter
    topic this table never counts one twice.
    """
    rows = batch.withColumn("received_at", _utc_text("received_at")).select(*DEAD_LETTER_COLUMNS)
    rows.foreachPartition(_save_partition(
        DEAD_LETTER_COLUMNS, "dead_letters", (INSERT_DEAD_LETTERS,),
    ))
