# Real-time sensor pipeline

A streaming data pipeline for factory equipment. Simulated machines send temperature, vibration and pressure readings to Kafka. Spark validates and aggregates them, flags anomalies, and stores the results in TimescaleDB for live Grafana dashboards.

**Status: in progress.** The infrastructure, database schema and sensor simulator are written. The Spark streaming job is next; see the [roadmap](#roadmap).

## Architecture

```mermaid
flowchart LR
    sim["Sensor simulator<br/>(Python)"] --> raw["Kafka<br/>sensor-readings"]
    raw --> spark["Spark Structured<br/>Streaming"]
    spark -.-> db[("TimescaleDB")]
    db -.-> grafana["Grafana"]
    spark -.->|bad records| dlq["Kafka<br/>sensor-readings-dlq"]
```

Solid arrows have code in this repo today. Dotted arrows are planned.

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
docker compose up -d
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

**4. Check that Spark can read Kafka.** The first run downloads the connector.

```bash
docker compose exec spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/opt/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 \
  /app/check_kafka.py
```

The connector's `2.13` and `4.0.2` must match the Scala and Spark versions in the image tag.

**5. Check the tables.**

```bash
docker compose exec timescaledb sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dt"'
```

Expect `sensor_readings`, `sensor_metrics_1m` and `anomalies`, all empty until Day 2.

**6. Check Grafana.** Open http://localhost:3000, sign in with the `.env` values, go to
Connections → Data sources → TimescaleDB and click **Test**.

## Stop or reset

```bash
docker compose down         # keeps data
docker compose down -v      # deletes all data; needed after editing db/init.sql
```

## Troubleshooting

- **Port 5432 is in use:** set `POSTGRES_PORT=5433` in `.env`.
- **Database password fails after editing `.env`:** the old password is stored in the volume. Reset with `down -v`.
- **Topic is not available:** run `docker compose logs kafka-init`.

## Design decisions

- **Messages are keyed by machine.** Kafka orders messages only within a partition, so this keeps each machine's messages in one partition.
- **Kafka advertises two addresses.** Clients reconnect to the address the broker gives them: `localhost:9092` on the host, `kafka:29092` inside Docker.
- **Primary keys support idempotent writes.** `(machine_id, sensor_type, event_time)` identifies a reading, so replaying a batch after a restart can't add a second row. TimescaleDB also requires the time column in the key.
- **Topics are created explicitly.** Auto-creation is off, so a mistyped topic name fails instead of creating a new topic.
- **The simulator separates data from delivery.** `Factory` contains no Kafka code, so its behavior is tested without a broker.

## Project layout

```
├── docker-compose.yml     Kafka, TimescaleDB, Grafana and Spark
├── producer/              sensor simulator
├── streaming/             Spark jobs (currently a connection check)
├── db/init.sql            tables and hypertables
├── grafana/provisioning/  data source, loaded at startup
└── tests/                 simulator tests
```

## Roadmap

- [x] Docker Compose stack, database schema and sensor simulator
- [ ] Spark job: validation, dead-letter topic, 1-minute windows, idempotent writes
- [ ] Anomaly detection
- [ ] Grafana dashboard
- [ ] Restart test and load test, with measured results
- [ ] GitHub Actions
