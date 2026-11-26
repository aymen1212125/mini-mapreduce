# Architecture

## Overview

```
 input files
     |  cut into byte ranges ("splits")
     v
 +--------+   tasks / results (one duplex pipe per worker)   +-----------+
 | master | <----------------------------------------------> | workers   |
 +--------+                                                  +-----------+

 MAP     split -> mapper -> buffer -> (sort, combine, spill) -> merge
                                         one sorted file per partition
 ------------------- barrier: all map tasks must succeed ---------------
 REDUCE  partition p of every map task -> k-way merge -> group -> reducer
 COMMIT  master renames results to part-0000p.jsonl, then creates _SUCCESS
```

With M map tasks and R reducers, the shuffle uses M x R intermediate files.

## Modules

| file | responsibility |
|---|---|
| `job.py` | what the user provides: mapper, reducer, combiner |
| `splitter.py` | byte-range splits aligned on lines |
| `storage.py` | record format, partitioning, atomic writes, merge |
| `tasks.py` | execution of one map or reduce task |
| `worker.py` | worker process loop, exit if the master dies |
| `master.py` | process pool, scheduler, failure detection, commit |
| `faults.py` | fault injection |
| `cli.py` | command line |

## Messages

| direction | message |
|---|---|
| master to worker | `(task, attempt)` or `None` (stop) |
| worker to master | `("done", phase, task_id, attempt, output, counters)` |
| worker to master | `("error", phase, task_id, attempt, traceback)` |

A worker holds at most one task, so the master always knows which task is lost
when a worker dies. Only small messages (paths, counters) go through the pipes.
The data itself goes through files.

## Scheduler

The master repeats three steps until every task of the phase succeeded:

1. give a pending task to each idle worker;
2. sleep in `multiprocessing.connection.wait()` on the pipes and process
   sentinels of busy workers (at most 0.1 s, to check timeouts);
3. for each busy worker, handle a result, a death or a timeout.

Faster workers receive more tasks, which balances the load.

## Failures

| failure | detection | reaction |
|---|---|---|
| exception in user code | `error` message | retry; the worker is kept |
| worker killed or crashed | process no longer alive | new worker, retry |
| task stuck | duration above `--timeout` | `SIGKILL`, new worker, retry |
| too many failures | attempt count | `JobFailed`, stop workers, clean up |
| Ctrl+C (`SIGINT`) | `KeyboardInterrupt` in master | stop workers, clean up, exit 130 |
| master killed | a thread in each worker waits for the parent | worker exits |

## Why a retry is safe

- Every attempt writes files with its own name (`...-a2-...`), so a half
  finished attempt cannot damage the next one.
- A file appears under its final name only when complete (`os.replace`).
- The master uses only paths reported by a successful attempt.
- Counters are added only for successful attempts.
- Workers never write into the output directory.

This assumes that mapper and reducer have **no external side effects** and give
the same result when run again.

## Limits

- One machine only, and the master is a single point of failure.
- If the master is killed with `SIGKILL` or `SIGTERM`, workers exit but the
  `.mr-work-*` directory stays next to the output directory.
- Each part file is renamed atomically, but the set of files is not.
  The output is complete only if `_SUCCESS` exists.
- Files are flushed with `fsync`, but directories are not: durability after a
  power failure is not guaranteed.
- The buffer is limited in number of records, not in bytes. A reducer that
  collects all values of a key (inverted index) keeps them in memory.
- Output is sorted inside each part, by the JSON text of the key, so the number
  10 comes before 9.
- No speculative execution: a slow task is only replaced after the timeout.
  A long but healthy task needs a larger `--timeout`.
- Processes started by user code are not tracked or killed by the master.
