# Real-time sensor pipeline

A streaming data pipeline for factory equipment. Simulated machines send temperature, vibration and pressure readings to Kafka. Spark validates and aggregates them, flags anomalies, and stores the results in TimescaleDB for live Grafana dashboards.

**Status: in progress.** The simulator, streaming job and storage are written. The Grafana dashboard is next; see the [roadmap](#roadmap).

## Architecture

```mermaid
flowchart LR
    sim["Sensor simulator<br/>(Python)"] --> raw["Kafka<br/>sensor-readings"]
    raw --> spark["Spark Structured<br/>Streaming"]
    spark --> db[("TimescaleDB")]
    db -.-> grafana["Grafana"]
    spark -->|bad records| dlq["Kafka<br/>sensor-readings-dlq"]
```

Solid arrows have code in this repo today. The dotted arrow is planned.

| Component | Role | Version |
|---|---|---|
| Apache Kafka (KRaft) | Message broker | 4.1.1 |
| Spark Structured Streaming | Validation, windowing, anomaly detection | 4.0.2 |
| TimescaleDB | Time-series storage on PostgreSQL 17 | 2.26.1 |
| Grafana | Dashboards | 12.1.0 |
| Python | Simulator and tests | 3.11+ |

## Sensor data

Each machine sends one message per sensor per second:

```json
{"machine_id": "machine-0001", "sensor_type": "temperature", "value": 64.21, "event_time": "2026-01-01T12:00:00.000Z"}
```

The simulator also creates the problems a real pipeline has to handle:

| Behavior | Default rate | What it exercises |
|---|---|---|
| Slow drift | Always on | Baselines that move over time |
| Spikes lasting 3–6 readings | Starts on 0.05% of readings | Anomaly detection |
| Late messages, 5 seconds to 4 minutes | 1% | Event time and watermarks |
| Malformed records of four kinds | 0.5% | Validation and the dead-letter topic |

On exit it prints how many of each it sent, which gives known answers to check the Spark job against.

## Quick start

Needs Docker Desktop (Compose v2) and Python 3.11+. On Windows, use WSL or Git Bash.

**1. Start the services.** The first run downloads a few GB.

```bash
git clone https://github.com/rithvikkatpelly/realtime-sensor-pipeline.git
cd realtime-sensor-pipeline
cp .env.example .env        # then change the passwords
docker compose up -d --build
docker compose ps -a        # kafka and timescaledb: healthy; kafka-init: Exited (0)
```

**2. Test and run the simulator.**

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest
python producer/sensor_simulator.py --machines 100 --duration 60
```

100 machines × 3 sensors is about 300 messages per second. Leave out `--duration` to run until Ctrl+C.

**3. Read messages from Kafka.**

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sensor-readings --from-beginning --max-messages 5
```

**4. Start the streaming job** in a second terminal and leave it running. The first run downloads the Kafka connector.

```bash
docker compose exec spark bash /app/run.sh stream_job.py
```

If it fails to start, `docker compose exec spark bash /app/run.sh check_kafka.py` tests only the Spark-to-Kafka connection.

**5. Check the results** about 30 seconds after the simulator stops.

```bash
docker compose exec timescaledb sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "
  SELECT (SELECT count(*) FROM sensor_readings) AS readings,
         (SELECT sum(reading_count) FROM sensor_metrics_1m) AS in_metrics,
         (SELECT count(*) FROM anomalies) AS anomalies"'
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 --topic sensor-readings-dlq
```

Compare with the simulator's `Final counts`, added up over every run since the last reset:

- `readings` equals `valid`.
- The dead-letter offset (the last number) equals `malformed`.
- `in_metrics` can be slightly below `readings`, because very late readings are stored but left out of the 1-minute windows.
- `anomalies` is below `spike` for short runs, because each sensor needs 30 readings of history first.

**6. Check Grafana.** Open http://localhost:3000, sign in with the `.env` values, go to
Connections → Data sources → TimescaleDB and click **Test**.

**7. Test the streaming logic** inside the Spark container. Outside it, `pytest` runs the simulator tests and skips these.

```bash
docker compose exec spark python3 -m pytest -p no:cacheprovider /tests/test_stream_job.py
```

## Stop or reset

```bash
docker compose down         # keeps data
docker compose down -v      # deletes all data; needed after editing db/init.sql
```

## Troubleshooting

- **Port 5432 is in use:** set `POSTGRES_PORT=5433` in `.env`.
- **Database password fails after editing `.env`:** the old password is stored in the volume. Reset with `down -v`.
- **The streaming job reports missing offsets:** it was stopped for longer than Kafka's 24-hour retention. Reset with `down -v`.
- **Topic is not available:** run `docker compose logs kafka-init`.

## Design decisions

- **Messages are keyed by machine.** Kafka orders messages only within a partition, so this keeps each machine's messages in one partition.
- **Kafka advertises two addresses.** Clients reconnect to the address the broker gives them: `localhost:9092` on the host, `kafka:29092` inside Docker.
- **Primary keys support idempotent writes.** `(machine_id, sensor_type, event_time)` identifies a reading, so replaying a batch after a restart can't add a second row. TimescaleDB also requires the time column in the key.
- **Three queries with separate checkpoints.** Raw readings, metrics and dead letters each track their own progress in Kafka.
- **At-least-once processing, idempotent database writes.** Spark can replay a batch after a crash. Upserts absorb the repeat in TimescaleDB. The dead-letter topic has no such key, so it may receive a duplicate.
- **Upserts go through a temporary table.** Spark's JDBC writer can't upsert, so each partition copies its rows in and merges them in one transaction.
- **Metrics use `update` mode with a 2-minute watermark.** Windows appear within seconds and are corrected as late data arrives. `append` mode would delay each window by about 3 minutes.
- **Anomalies use a robust z-score.** Each reading is compared with the median and interquartile range of up to 120 earlier readings from the same sensor. A spike would inflate a mean and standard deviation and hide the rest of itself. The cutoff is 6, because 3 would raise about one false alarm per second at 300 readings per second.
- **Dead letters keep the original bytes.** The reason and source offset travel as Kafka headers, so a record can be traced and replayed.
- **Topics are created explicitly.** Auto-creation is off, so a mistyped topic name fails instead of creating a new topic.
- **The simulator separates data from delivery.** `Factory` contains no Kafka code, so its behavior is tested without a broker.

## Project layout

```
├── docker-compose.yml     Kafka, TimescaleDB, Grafana and Spark
├── producer/              sensor simulator
├── streaming/             Spark job, database writes and Spark image
├── db/init.sql            tables and hypertables
├── grafana/provisioning/  data source, loaded at startup
└── tests/                 simulator and streaming tests
```

## Roadmap

- [x] Docker Compose stack, database schema and sensor simulator
- [x] Spark job: validation, dead-letter topic, 1-minute windows, idempotent writes
- [x] Anomaly detection
- [ ] Grafana dashboard
- [ ] Restart test and load test, with measured results
- [ ] GitHub Actions
