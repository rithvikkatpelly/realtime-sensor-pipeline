import json
import random
import statistics
from datetime import datetime

import pytest

from sensor_simulator import MALFORMED_KINDS, SENSORS, Factory, Sensor, make_malformed

NOW = 1_767_268_800.0  # 2026-01-01T12:00:00Z
RECORD = {"machine_id": "machine-0001", "sensor_type": "temperature",
          "value": 65.0, "event_time": "2026-01-01T12:00:00.000Z"}


def clean_factory(**overrides):
    rates = {"spike_rate": 0, "late_rate": 0, "malformed_rate": 0, **overrides}
    return Factory(machines=5, seed=1, **rates)


def test_each_tick_has_one_valid_message_per_sensor():
    messages = clean_factory().tick(NOW)
    records = [json.loads(m.value) for m in messages]

    assert len({(r["machine_id"], r["sensor_type"]) for r in records}) == 5 * len(SENSORS)
    for message, record in zip(messages, records):
        assert set(record) == {"machine_id", "sensor_type", "value", "event_time"}
        assert isinstance(record["value"], float)
        assert record["event_time"] == "2026-01-01T12:00:00.000Z"
        assert message.key.decode() == record["machine_id"]


def test_same_seed_gives_same_messages():
    assert Factory(5, seed=7).tick(NOW) == Factory(5, seed=7).tick(NOW)


@pytest.mark.parametrize("name", SENSORS)
def test_spikes_stand_out_from_normal_readings(name):
    spec = SENSORS[name]
    sensor = Sensor(spec, random.Random(3), spike_rate=0.01)
    readings = [sensor.read() for _ in range(5000)]
    normal = [value for value, is_spike in readings if not is_spike]
    spikes = [value for value, is_spike in readings if is_spike]

    assert spikes
    assert statistics.mean(spikes) - statistics.mean(normal) > 8 * spec.noise


def test_late_message_is_held_then_sent_with_its_original_time():
    factory = clean_factory(late_rate=1)
    assert factory.tick(NOW) == []

    sent = factory.tick(NOW + 300)  # longer than the maximum delay
    assert len(sent) == 5 * len(SENSORS)
    for message in sent:
        event_time = datetime.fromisoformat(json.loads(message.value)["event_time"])
        assert event_time.timestamp() == NOW


@pytest.mark.parametrize("kind", MALFORMED_KINDS)
def test_malformed_records_are_invalid_in_the_intended_way(kind):
    payload = make_malformed(RECORD, kind, random.Random(1))
    if kind == "invalid_json":
        with pytest.raises(json.JSONDecodeError):
            json.loads(payload)
        return
    record = json.loads(payload)
    if kind == "missing_field":
        assert len(record) == len(RECORD) - 1
    elif kind == "wrong_type":
        assert isinstance(record["value"], str)
    else:
        assert record["value"] == -9999.0
