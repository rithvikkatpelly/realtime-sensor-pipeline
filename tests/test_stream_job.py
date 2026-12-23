"""Run in the spark container, which has Spark and Java:

docker compose exec spark python3 -m pytest -p no:cacheprovider /tests/test_stream_job.py
"""
import json

import pytest

pytest.importorskip("pyspark", reason="runs in the spark container")
pytest.importorskip("psycopg", reason="runs in the spark container")

from stream_job import build_spark, dead_letters, one_minute_metrics, parse, valid_readings  # noqa: E402

GOOD = {"machine_id": "machine-0001", "sensor_type": "temperature",
        "value": 65.0, "event_time": "2026-01-01T12:00:00.123Z"}


@pytest.fixture(scope="module")
def spark():
    session = build_spark()
    yield session
    session.stop()


def kafka_rows(spark, *payloads):
    """Rows shaped like Kafka's, received at 12:00:05 UTC."""
    rows = [
        (b"machine-0001", p if isinstance(p, bytes) else json.dumps(p).encode(),
         "sensor-readings", 0, offset, "2026-01-01T12:00:05Z")
        for offset, p in enumerate(payloads)
    ]
    schema = "key BINARY, value BINARY, topic STRING, partition INT, offset LONG, received STRING"
    frame = spark.createDataFrame(rows, schema)
    return frame.selectExpr("key", "value", "topic", "partition", "offset",
                            "CAST(received AS TIMESTAMP) AS timestamp")


@pytest.mark.parametrize("payload, reason", [
    (GOOD, None),
    (json.dumps(GOOD).encode()[:-10], "invalid_json"),
    (b"", "invalid_json"),
    ({k: v for k, v in GOOD.items() if k != "value"}, "missing_field"),
    ({k: v for k, v in GOOD.items() if k != "event_time"}, "missing_field"),
    ({**GOOD, "machine_id": None}, "missing_field"),
    ({**GOOD, "value": "sensor_error"}, "wrong_type"),
    ({**GOOD, "event_time": "yesterday"}, "wrong_type"),
    ({**GOOD, "sensor_type": "humidity"}, "unknown_sensor"),
    ({**GOOD, "value": -9999.0}, "impossible_value"),
    ({**GOOD, "event_time": "2027-01-01T12:00:00.000Z"}, "future_time"),
])
def test_error_reason(spark, payload, reason):
    assert parse(kafka_rows(spark, payload)).first()["error_reason"] == reason


def test_every_record_is_either_valid_or_a_dead_letter(spark):
    raw = kafka_rows(spark, GOOD, b"broken", {**GOOD, "value": None})
    assert valid_readings(raw).count() == 1
    assert dead_letters(raw).count() == 2


def test_dead_letter_keeps_original_bytes_and_origin(spark):
    row = dead_letters(kafka_rows(spark, GOOD, b"\xff broken")).first()
    headers = {h["key"]: bytes(h["value"]).decode() for h in row["headers"]}

    assert bytes(row["value"]) == b"\xff broken"
    assert headers == {"error_reason": "invalid_json", "source_topic": "sensor-readings",
                       "source_partition": "0", "source_offset": "1"}


def test_metrics_group_by_event_time_minute(spark):
    readings = valid_readings(kafka_rows(
        spark,
        {**GOOD, "value": 60.0, "event_time": "2026-01-01T11:59:59.999Z"},
        {**GOOD, "value": 64.0, "event_time": "2026-01-01T12:00:00.000Z"},
        {**GOOD, "value": 66.0, "event_time": "2026-01-01T12:00:04.000Z"},
    ))
    rows = one_minute_metrics(readings).selectExpr(
        "CAST(window_start AS STRING) AS start", "*").orderBy("start").collect()

    assert [r["start"] for r in rows] == ["2026-01-01 11:59:00", "2026-01-01 12:00:00"]
    assert rows[0]["stddev_value"] is None
    assert (rows[1]["avg_value"], rows[1]["min_value"], rows[1]["max_value"],
            rows[1]["reading_count"]) == (65.0, 64.0, 66.0, 2)
