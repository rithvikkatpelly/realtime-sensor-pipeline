"""Kill Spark while data is flowing, restart it, and check that nothing is lost.

    python scripts/crash_test.py

SIGKILL gives the job no chance to clean up, like a power cut. The simulator
keeps sending the whole time, so the job must also catch up on what it missed.
"""
from __future__ import annotations

import sys
import time
from datetime import date

from common import (
    compose, finish_simulator, machine_description, require_idle_stack, save_result,
    start_job, start_simulator, streaming_job, totals, wait_for_totals,
)

DURATION = 120       # seconds of data; too short for any "very late" reading to be sent
KILL_AFTER = 45
DOWNTIME = 15


def main() -> int:
    require_idle_stack()
    print("Starting the streaming job...")
    with streaming_job():
        before = totals()

        print(f"Sending data for {DURATION} seconds...")
        simulator = start_simulator("--machines", "100", "--duration", str(DURATION))
        time.sleep(KILL_AFTER)
        at_kill = totals()["readings"] - before["readings"]
        if at_kill <= 0:
            simulator.terminate()
            sys.exit("Nothing had been processed before the kill, so the test would prove nothing.")

        print(f"{at_kill:,} readings stored. Killing the Spark container (SIGKILL)...")
        compose("kill", "spark")
        time.sleep(DOWNTIME)
        print("Restarting Spark and the job...")
        compose("up", "-d", "spark")
        start_job()

        sent, _ = finish_simulator(simulator)
        print("Simulator finished. Waiting for the job to catch up...")
        expected = {"readings": sent["valid"], "in_metrics": sent["valid"],
                    "dead_letters": sent.get("malformed", 0)}
        wait_for_totals({k: before[k] + v for k, v in expected.items()}, timeout=180)
        time.sleep(15)  # one more trigger, so extra rows would show up too
        after = totals()

    stored = {name: after[name] - before[name] for name in expected}
    passed = stored == expected
    labels = {"readings": "Valid readings stored", "in_metrics": "Readings counted in 1-minute metrics",
              "dead_letters": "Invalid records recorded"}
    rows = "\n".join(f"| {labels[k]} | {expected[k]:,} | {stored[k]:,} |" for k in expected)
    save_result("crash_test.md", f"""# Crash test: {"passed" if passed else "FAILED"}

Spark was killed with SIGKILL after {at_kill:,} readings were stored, stayed down for
{DOWNTIME} seconds, then restarted. The simulator kept sending throughout.

| | Sent | After recovery |
|---|---|---|
{rows}

{date.today()}, {machine_description()}
""")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
