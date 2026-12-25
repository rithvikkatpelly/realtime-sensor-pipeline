"""Anomaly rules, tested against the real database. Run in the spark container.

Temporary tables with the same names hide the real ones, so no data is touched.
"""
import os
from datetime import datetime, timedelta, timezone

import pytest

psycopg = pytest.importorskip("psycopg", reason="runs in the spark container")
pytest.importorskip("pyspark", reason="runs in the spark container")
if "PGHOST" not in os.environ:
    pytest.skip("needs the database", allow_module_level=True)

import storage  # noqa: E402

START = datetime(2026, 1, 1, tzinfo=timezone.utc)


@pytest.fixture
def cursor():
    with psycopg.connect() as connection:
        with connection.cursor() as cur:
            for table in ("sensor_readings", "anomalies"):
                cur.execute(f"CREATE TEMP TABLE {table} (LIKE public.{table} INCLUDING ALL)")
            yield cur
        connection.rollback()


def process(cursor, values, first_second=0):
    """Store one reading per second and run both anomaly rules."""
    rows = [("m1", "temperature", START + timedelta(seconds=first_second + i), v)
            for i, v in enumerate(values)]
    storage._copy_incoming(cursor, storage.READING_COLUMNS, "sensor_readings", rows)
    for statement in (storage.INSERT_READINGS, storage.INSERT_THRESHOLD_ANOMALIES,
                      storage.INSERT_ZSCORE_ANOMALIES):
        cursor.execute(statement)
    cursor.execute("DROP TABLE incoming")


def flagged(cursor, rule):
    cursor.execute("SELECT value FROM anomalies WHERE rule = %s ORDER BY event_time", (rule,))
    return [value for (value,) in cursor.fetchall()]


def normal(count):
    return [65.0 + (i % 5 - 2) * 0.5 for i in range(count)]  # 64 to 66


def test_whole_spike_is_flagged_and_normal_readings_are_not(cursor):
    process(cursor, normal(62) + [76.0, 77.0, 78.0, 76.5] + normal(10))
    assert flagged(cursor, "zscore") == [76.0, 77.0, 78.0, 76.5]


def test_drop_is_flagged_too(cursor):
    process(cursor, normal(60) + [50.0])
    assert flagged(cursor, "zscore") == [50.0]


def test_no_zscore_without_enough_history(cursor):
    process(cursor, normal(20) + [80.0])
    assert flagged(cursor, "zscore") == []


def test_threshold_needs_no_history(cursor):
    process(cursor, [84.9, 85.1])
    assert flagged(cursor, "threshold") == [85.1]


def test_replaying_a_batch_changes_nothing(cursor):
    batch = normal(60) + [80.0]
    process(cursor, batch)
    process(cursor, batch)
    cursor.execute("SELECT count(*) FROM sensor_readings")
    assert cursor.fetchone() == (61,)
    assert flagged(cursor, "zscore") == [80.0]
