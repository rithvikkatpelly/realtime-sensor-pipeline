"""Increase the message rate step by step and measure throughput and latency.

    python scripts/load_test.py
    python scripts/load_test.py --machines 100 1000 --duration 30

Latency runs from the moment a reading is taken to the moment it is written to
the database. The job starts a batch every 10 seconds, so most of the latency at
low rates is waiting for the next batch.
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import date

from common import (
    finish_simulator, machine_description, query, require_idle_stack, save_result,
    start_simulator, streaming_job, totals, wait_for_totals,
)

SENSORS_PER_MACHINE = 3
# A step keeps up if the backlog clears within two 10-second batches of the end.
KEEPS_UP_SECONDS = 20


def clock_difference() -> float:
    """Seconds the database clock is ahead of this computer's clock."""
    before = time.time()
    database = float(query("SELECT extract(epoch FROM clock_timestamp())")[0])
    return database - (before + time.time()) / 2


def run_step(machines: int, duration: int) -> dict:
    before = totals()
    clock = clock_difference()
    start = time.time()
    simulator = start_simulator("--machines", str(machines), "--duration", str(duration),
                                "--late-rate", "0")
    sent, output = finish_simulator(simulator)
    end = time.time()
    after, drain = wait_for_totals({"readings": before["readings"] + sent["valid"]}, timeout=300)
    p50, p95 = (float(value) - clock for value in query(f"""
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY latency),
               percentile_cont(0.95) WITHIN GROUP (ORDER BY latency)
        FROM (SELECT extract(epoch FROM ingested_at - event_time) AS latency
              FROM sensor_readings
              WHERE event_time BETWEEN to_timestamp({start - 1}) AND to_timestamp({end + 1})) AS step"""))
    return {
        "rate": sent["sent"] / duration,
        "p50": p50,
        "p95": p95,
        "drain": drain,
        "complete": after["readings"] - before["readings"] == sent["valid"],
        "simulator_behind": "behind" in output,
    }


def verdict(step: dict) -> str:
    if not step["complete"]:
        return "No: counts do not match"
    if step["simulator_behind"]:
        return "Unclear: the simulator fell behind"
    return "Yes" if step["drain"] <= KEEPS_UP_SECONDS else "No"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--machines", type=int, nargs="+", default=[100, 1000, 2000, 4000])
    parser.add_argument("--duration", type=int, default=60, help="seconds per step")
    args = parser.parse_args()

    require_idle_stack()
    print("Starting the streaming job and warming it up...")
    rows = []
    with streaming_job():
        run_step(100, 20)

        for machines in args.machines:
            print(f"{machines} machines, about {machines * SENSORS_PER_MACHINE:,} messages/sec...")
            step = run_step(machines, args.duration)
            rows.append(f"| {machines:,} | {step['rate']:,.0f} | {step['p50']:.1f} s | {step['p95']:.1f} s "
                        f"| {step['drain']:.0f} s | {verdict(step)} |")
            print(rows[-1])
            if step["drain"] > 120:
                print("Stopping here: the job is far behind.")
                break

    save_result("load_test.md", f"""# Load test

{args.duration} seconds per step. Latency is from reading taken to reading stored, and includes
waiting for the next 10-second Spark batch.

| Machines | Messages/sec | p50 latency | p95 latency | Time to clear backlog | Keeps up |
|---|---|---|---|---|---|
{chr(10).join(rows)}

{date.today()}, {machine_description()}
""")
    return 0


if __name__ == "__main__":
    sys.exit(main())
