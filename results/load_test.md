# Load test

60 seconds per step. Latency is from reading taken to reading stored, and includes
waiting for the next 10-second Spark batch.

| Machines | Messages/sec | p50 latency | p95 latency | Time to clear backlog | Keeps up |
|---|---|---|---|---|---|
| 100 | 300 | 5.7 s | 10.3 s | 11 s | Yes |
| 1,000 | 3,000 | 6.5 s | 10.7 s | 9 s | Yes |
| 2,000 | 6,000 | 6.3 s | 11.1 s | 10 s | Yes |
| 4,000 | 12,000 | 6.9 s | 10.9 s | 9 s | Yes |

2026-12-25, Apple M4, 10 cores; 10 CPUs and 8 GB for Docker
