# Project plan

Each step ends with a check that shows it works.

| # | task | deliverable | check |
|---|---|---|---|
| 1 | Skeleton, job model, input splitting | `job.py`, `splitter.py` | each line read exactly once for every split size |
| 2 | Storage layer | `storage.py`: partitioning, atomic writes, external merge | storage tests |
| 3 | Map and reduce tasks | `tasks.py`: spills, combiner | word count compared with `Counter` |
| 4 | Master and workers | `master.py`, `worker.py` | same result with different settings |
| 5 | Fault tolerance | `faults.py`, retries, timeouts, cleanup | injected crash, hang, error; signal tests |
| 6 | Command line and examples | `cli.py`, 4 examples | run each example |
| 7 | Automated tests | `tests/` | `python3 -m unittest` |
| 8 | Benchmark and scripts | benchmark, demo, observation | scripts finish successfully |
| 9 | Documentation | README, architecture, concepts, report | commands and numbers match the code |
| 10 | Final verification | clean clone | tests and demo pass |

## Scope

Included: one machine, several processes, files as intermediate storage.
Not included: network, distributed file system, replication of the master.
