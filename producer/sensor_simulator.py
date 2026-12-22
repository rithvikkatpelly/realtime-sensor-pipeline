"""Simulate factory sensors and publish their readings to Kafka.

Each machine sends one JSON message per sensor per second:
    {"machine_id": "machine-0001", "sensor_type": "temperature",
     "value": 64.21, "event_time": "2026-01-01T12:00:00.000Z"}

Some readings are deliberately anomalous, late or malformed. The counts printed
at the end are the ground truth for checking the Spark job.
"""
from __future__ import annotations

import argparse
import heapq
import json
import logging
import os
import random
import signal
import time
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone

from confluent_kafka import KafkaException, Producer

log = logging.getLogger("simulator")


@dataclass(frozen=True)
class SensorSpec:
    baseline: float  # typical value
    noise: float     # standard deviation of normal noise
    machine_spread: float  # how much baselines differ between machines


SENSORS = {
    "temperature": SensorSpec(baseline=65.0, noise=0.8, machine_spread=5.0),  # Celsius
    "vibration": SensorSpec(baseline=3.0, noise=0.15, machine_spread=0.4),    # mm/s
    "pressure": SensorSpec(baseline=100.0, noise=1.2, machine_spread=6.0),    # psi
}

# Late readings are held back this many seconds. The second range is beyond the
# 2-minute watermark planned for Spark.
LATE_SECONDS = (5, 90)
VERY_LATE_SECONDS = (150, 240)
VERY_LATE_SHARE = 0.1

MALFORMED_KINDS = ("missing_field", "wrong_type", "impossible_value", "invalid_json")


class Sensor:
    """One sensor on one machine: baseline + slow drift + noise + rare spikes."""

    def __init__(self, spec: SensorSpec, rng: random.Random, spike_rate: float):
        self.spec = spec
        self.rng = rng
        self.spike_rate = spike_rate
        self.baseline = rng.gauss(spec.baseline, spec.machine_spread)
        self.drift = 0.0
        self.spike_offset = 0.0
        self.spike_left = 0

    def read(self) -> tuple[float, bool]:
        """Return (value, is_spike)."""
        noise = self.spec.noise
        # A random walk pulled gently back to zero, so drift stays bounded.
        self.drift = 0.999 * self.drift + self.rng.gauss(0, 0.03 * noise)

        if self.spike_left == 0 and self.rng.random() < self.spike_rate:
            self.spike_left = self.rng.randint(3, 6)  # spikes last several readings
            self.spike_offset = self.rng.uniform(8, 14) * noise
        is_spike = self.spike_left > 0
        value = self.baseline + self.drift + self.rng.gauss(0, noise)
        if is_spike:
            value += self.spike_offset
            self.spike_left -= 1
        return round(value, 3), is_spike


def format_time(epoch_seconds: float) -> str:
    moment = datetime.fromtimestamp(epoch_seconds, tz=timezone.utc)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def make_malformed(record: dict, kind: str, rng: random.Random) -> bytes:
    """Damage a valid record in one specific way."""
    bad = dict(record)
    if kind == "missing_field":
        del bad[rng.choice(sorted(bad))]
    elif kind == "wrong_type":
        bad["value"] = "sensor_error"
    elif kind == "impossible_value":
        bad["value"] = -9999.0
    elif kind == "invalid_json":
        return json.dumps(bad).encode()[:-10]
    else:
        raise ValueError(f"unknown malformed kind: {kind}")
    return json.dumps(bad).encode()


@dataclass(frozen=True)
class Message:
    key: bytes
    value: bytes
    labels: tuple[str, ...]  # what this message is, for the final counts


class Factory:
    """All machines. Contains no Kafka code, so it can be tested on its own."""

    def __init__(self, machines: int, seed: int | None = None, spike_rate: float = 0.0005,
                 late_rate: float = 0.01, malformed_rate: float = 0.005):
        self.rng = random.Random(seed)
        self.late_rate = late_rate
        self.malformed_rate = malformed_rate
        self.sensors = [
            (f"machine-{number:04d}", name, Sensor(spec, self.rng, spike_rate))
            for number in range(1, machines + 1)
            for name, spec in SENSORS.items()
        ]
        self.held: list[tuple[float, int, Message]] = []  # heap ordered by send time
        self.sequence = 0  # breaks ties in the heap

    def tick(self, now: float) -> list[Message]:
        """Take one reading per sensor; return every message due to be sent now."""
        due = []
        while self.held and self.held[0][0] <= now:
            due.append(heapq.heappop(self.held)[2])

        event_time = format_time(now)
        for machine_id, sensor_type, sensor in self.sensors:
            value, is_spike = sensor.read()
            record = {"machine_id": machine_id, "sensor_type": sensor_type,
                      "value": value, "event_time": event_time}
            # Keying by machine keeps each machine's messages in one partition.
            key = machine_id.encode()

            if self.rng.random() < self.malformed_rate:
                kind = self.rng.choice(MALFORMED_KINDS)
                payload = make_malformed(record, kind, self.rng)
                due.append(Message(key, payload, ("malformed", f"malformed:{kind}")))
                continue

            labels = ("valid", "spike") if is_spike else ("valid",)
            payload = json.dumps(record).encode()
            if self.rng.random() < self.late_rate:
                very_late = self.rng.random() < VERY_LATE_SHARE
                delay = self.rng.uniform(*(VERY_LATE_SECONDS if very_late else LATE_SECONDS))
                labels += ("very_late" if very_late else "late",)
                self.sequence += 1
                heapq.heappush(self.held, (now + delay, self.sequence, Message(key, payload, labels)))
            else:
                due.append(Message(key, payload, labels))
        return due


class KafkaSender:
    """Send messages and count only those Kafka acknowledged."""

    def __init__(self, producer: Producer, topic: str):
        self.producer = producer
        self.topic = topic
        self.counts: Counter[str] = Counter()

    def send(self, message: Message) -> None:
        def on_delivery(error, _):
            if error:
                if self.counts["failed"] == 0:
                    log.error("Delivery failed: %s", error)
                self.counts["failed"] += 1
            else:
                self.counts.update(("sent", *message.labels))

        while True:
            try:
                self.producer.produce(self.topic, key=message.key, value=message.value,
                                      on_delivery=on_delivery)
                break
            except BufferError:  # local queue is full: wait for Kafka to catch up
                self.producer.poll(0.1)
        self.producer.poll(0)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Publish simulated sensor readings to Kafka.")
    parser.add_argument("--machines", type=int, default=100)
    parser.add_argument("--duration", type=int, help="seconds to run (default: until Ctrl+C)")
    parser.add_argument("--seed", type=int, help="repeat the same random values")
    parser.add_argument("--spike-rate", type=float, default=0.0005, help="chance a reading starts a spike")
    parser.add_argument("--late-rate", type=float, default=0.01)
    parser.add_argument("--malformed-rate", type=float, default=0.005)
    parser.add_argument("--topic", default="sensor-readings")
    parser.add_argument("--bootstrap-servers",
                        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    args = parser.parse_args()
    if args.machines < 1:
        parser.error("--machines must be at least 1")
    for name in ("spike_rate", "late_rate", "malformed_rate"):
        if not 0 <= getattr(args, name) <= 1:
            parser.error(f"--{name.replace('_', '-')} must be between 0 and 1")
    return args


def main() -> int:
    args = parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    producer = Producer({
        "bootstrap.servers": args.bootstrap_servers,
        "enable.idempotence": True,  # producer retries cannot create duplicates
        "linger.ms": 20,             # wait briefly so messages are sent in batches
        "compression.type": "lz4",
        "message.timeout.ms": 30000,
    })
    try:
        topic = producer.list_topics(args.topic, timeout=10).topics[args.topic]
    except KafkaException as error:
        log.error("Cannot reach Kafka at %s: %s", args.bootstrap_servers, error)
        return 1
    if topic.error:
        log.error("Topic %s is not available: %s", args.topic, topic.error)
        return 1

    factory = Factory(args.machines, args.seed, args.spike_rate, args.late_rate, args.malformed_rate)
    sender = KafkaSender(producer, args.topic)
    log.info("Sending about %d messages/sec from %d machines to %s",
             len(factory.sensors), args.machines, args.topic)

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    start = time.monotonic()
    ticks = 0
    while running and (args.duration is None or ticks < args.duration):
        for message in factory.tick(time.time()):
            sender.send(message)
        ticks += 1
        if ticks % 10 == 0:
            log.info("%d messages acknowledged", sender.counts["sent"])
        # Sleep until the next scheduled tick, so small delays do not add up.
        wait = start + ticks - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        elif wait < -1:
            log.warning("Running %.1fs behind: too many machines for this process", -wait)

    unsent = producer.flush(30)
    sender.counts["failed"] += unsent
    log.info("Final counts: %s", json.dumps(dict(sorted(sender.counts.items()))))
    log.info("Late readings still held back and never sent: %d", len(factory.held))
    return 1 if sender.counts["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
