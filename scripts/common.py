"""Helpers shared by the crash and load tests. Both run on the host, not in Docker."""
from __future__ import annotations

import json
import os
import platform
import re
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RESULTS = ROOT / "results"


def compose(*args: str, check: bool = True) -> str:
    result = subprocess.run(["docker", "compose", *args], cwd=ROOT, text=True, capture_output=True)
    if check and result.returncode:
        sys.exit(f"docker compose {' '.join(args[:4])} failed:\n{result.stderr or result.stdout}")
    return result.stdout.strip()


def query(sql: str) -> list[str]:
    """Run SQL in the database container and return the first row's columns."""
    output = compose("exec", "-T", "timescaledb", "sh", "-c",
                     'psql -v ON_ERROR_STOP=1 -At -F "|" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"',
                     "sh", sql)
    return output.split("|")


def totals() -> dict[str, int]:
    names = ("readings", "in_metrics", "dead_letters")
    values = query("""
        SELECT (SELECT count(*) FROM sensor_readings),
               (SELECT coalesce(sum(reading_count), 0) FROM sensor_metrics_1m),
               (SELECT count(*) FROM dead_letters)""")
    return dict(zip(names, map(int, values)))


def job_is_running() -> bool:
    return bool(compose("exec", "-T", "spark", "pgrep", "-f", "[s]tream_job.py", check=False))


def start_job() -> None:
    compose("exec", "-d", "spark", "bash", "-c",
            "exec bash /app/run.sh stream_job.py > /tmp/stream_job.log 2>&1")
    for _ in range(90):
        time.sleep(2)
        log = job_log()
        if "Streaming job is running" in log:
            return
        if not job_is_running():
            break
    sys.exit(f"The streaming job did not start:\n{job_log()[-3000:]}")


def job_log() -> str:
    return compose("exec", "-T", "spark", "cat", "/tmp/stream_job.log", check=False)


def stop_job() -> None:
    compose("exec", "-T", "spark", "pkill", "-TERM", "-f", "[s]tream_job.py", check=False)
    for _ in range(40):
        if not job_is_running():
            return
        time.sleep(1)


@contextmanager
def streaming_job() -> Iterator[None]:
    """Run the streaming job for the length of a with block.

    The job lives in the container, so it would outlive this script if the
    script failed or was interrupted. This stops it either way.
    """
    try:
        start_job()
        yield
    finally:
        print("Stopping the streaming job...")
        stop_job()


def require_idle_stack() -> None:
    running = compose("ps", "--services", "--status", "running").split()
    missing = {"kafka", "timescaledb", "spark"} - set(running)
    if missing:
        sys.exit(f"Not running: {', '.join(sorted(missing))}. Start with: docker compose up -d --build")
    if job_is_running():
        sys.exit("The streaming job is already running. Stop it with Ctrl+C; this test starts its own.")
    if query("SELECT to_regclass('dead_letters') IS NOT NULL") != ["t"]:
        sys.exit("The database schema is out of date. Reset with: "
                 "docker compose down -v && docker compose up -d --build")


def start_simulator(*args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, str(ROOT / "producer" / "sensor_simulator.py"), *args],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def finish_simulator(process: subprocess.Popen) -> tuple[dict[str, int], str]:
    """Wait for the simulator; return its final counts and its full output."""
    output, _ = process.communicate()
    match = re.search(r"Final counts: (\{.*\})", output)
    if process.returncode or not match:
        sys.exit(f"The simulator failed:\n{output[-2000:]}")
    return json.loads(match.group(1)), output


def wait_for_totals(expected: dict[str, int], timeout: float) -> tuple[dict[str, int], float]:
    """Poll until every total reaches its expected value or time runs out."""
    start = time.monotonic()
    while True:
        current = totals()
        waited = time.monotonic() - start
        if all(current[name] >= value for name, value in expected.items()) or waited > timeout:
            return current, waited
        time.sleep(1)


def machine_description() -> str:
    chip = platform.processor() or platform.machine()
    if sys.platform == "darwin":
        chip = subprocess.run(["sysctl", "-n", "machdep.cpu.brand_string"],
                              text=True, capture_output=True).stdout.strip() or chip
    docker = subprocess.run(["docker", "info", "--format", "{{.NCPU}} CPUs, {{.MemTotal}}"],
                            text=True, capture_output=True).stdout.strip()
    if ", " in docker:
        cpus, memory = docker.split(", ")
        docker = f"{cpus} and {int(memory) / 2**30:.0f} GB for Docker"
    return f"{chip}, {os.cpu_count()} cores; {docker}"


def save_result(name: str, text: str) -> None:
    RESULTS.mkdir(exist_ok=True)
    path = RESULTS / name
    path.write_text(text)
    print(f"\n{text}\nSaved to {path.relative_to(ROOT)}")
