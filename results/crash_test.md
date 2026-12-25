# Crash test: passed

Spark was killed with SIGKILL after 12,736 readings were stored, stayed down for
15 seconds, then restarted. The simulator kept sending throughout.

| | Sent | After recovery |
|---|---|---|
| Valid readings stored | 35,700 | 35,700 |
| Readings counted in 1-minute metrics | 35,700 | 35,700 |
| Invalid records recorded | 168 | 168 |

2026-12-25, Apple M4, 10 cores; 10 CPUs and 8 GB for Docker
