#!/bin/bash
# Run a job from this folder inside the spark container:
#   docker compose exec spark bash /app/run.sh stream_job.py
# The connector's Scala (2.13) and Spark (4.0.2) versions must match the image.
#
# Python starts Spark here, instead of spark-submit starting Python. That way
# Ctrl+C reaches only Python, which can then stop Spark in an orderly way.
set -euo pipefail
export PYSPARK_SUBMIT_ARGS="--conf spark.jars.ivy=/opt/ivy \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 pyspark-shell"
exec python3 "/app/${1:-stream_job.py}"
