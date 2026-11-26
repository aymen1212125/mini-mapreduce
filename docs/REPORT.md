# Report: Mini-framework MapReduce local

**Course:** Advanced Operating Systems
**School:** USTO Oran, 4th year engineering, computer security
**Students:** MEKHATRI Amine, BENMESSAOUD Mohamed Aymen
**Date:** November 2026
**Source code:** https://github.com/aymen1212125/mini-mapreduce

## Abstract
This project is a small MapReduce framework that runs on one machine, written in
Python with the standard library only. A master process distributes map and
reduce tasks to worker processes. The framework recovers from crashed workers,
stuck tasks and exceptions. It is used here to study processes, inter-process
communication, signals, scheduling and safe file handling. Its 25 automated
tests pass. In a word count benchmark on 2 CPUs, two workers were 1.64 times
faster than one, but a simple sequential loop was faster than the framework.

## Contents
1. Introduction
2. Objectives and requirements
3. Operating system concepts
4. Architecture and design
5. Implementation
6. Fault tolerance
7. Example applications
8. User guide
9. Tests and validation
10. Performance
11. Technical points that needed care
12. Limits and future work
13. Conclusion

## 1. Introduction
MapReduce is a programming model introduced by Google (Dean and Ghemawat, OSDI
2004) to process large amounts of data. The programmer writes two functions:

- **map** reads input data and produces key/value pairs;
- **reduce** receives all the values of one key and combines them.

The framework does the rest: it splits the data, runs tasks in parallel, groups
the pairs by key and handles failures.

For word count, map produces the pair (word, 1) for every word, and reduce adds
the values of each word.

This project builds a **local** version: several processes on one computer take
the place of a cluster. This keeps the main operating system problems visible:
how to run work in parallel, exchange information and survive failures.

## 2. Objectives and requirements
- Run map and reduce tasks in parallel processes.
- Give correct results for any number of workers, reducers and splits.
- Survive worker crashes, stuck tasks and exceptions.
- Process intermediate data through bounded buffers and disk.
- Leave no worker process behind when the job is interrupted.
- Include an example related to artificial intelligence.

The scope is one machine. Network communication, a distributed file system and
replication of the master are not included.

## 3. Operating system concepts

| concept | where it is used |
|---|---|
| Process | one master and several workers, each with its own memory |
| fork / spawn | creation of workers; fork is the default when available |
| Inter-process communication | one duplex pipe per worker (a Unix socket pair on Linux) |
| Blocking wait | the master sleeps until a message, a process end or a short timeout |
| Scheduling | an idle worker receives the next pending task |
| Signals | SIGINT to interrupt the job, SIGKILL to stop a stuck worker |
| Zombie and orphan processes | the master reaps workers; workers exit if the master dies |
| Synchronisation | a barrier separates the map phase and the reduce phase |
| Atomic file operations | temporary file, fsync, then rename |
| Limited resources | bounded record buffer, limit of 64 files per merge pass |

Processes are used instead of threads because, in standard CPython, the global
interpreter lock (GIL) lets only one thread run Python code at a time. Processes
also isolate failures: one worker can crash while the others continue.

## 4. Architecture and design

![Architecture of the framework](img/architecture.png)

The picture shows 3 map tasks and 2 reduce tasks as an example. With M map tasks
and R reducers, the shuffle uses M x R intermediate files.

### Modules

| file | responsibility |
|---|---|
| job.py | what the user provides: mapper, reducer, combiner |
| splitter.py | byte-range splits aligned on lines |
| storage.py | record format, partitioning, atomic writes, merge |
| tasks.py | execution of one map or reduce task |
| worker.py | worker process loop, exit if the master dies |
| master.py | process pool, scheduler, failure detection, publication |
| faults.py | fault injection for tests and demonstrations |
| cli.py | command line interface |

### Messages

| direction | message |
|---|---|
| master to worker | (task, attempt), or None to stop |
| worker to master | ("done", phase, task_id, attempt, output, counters) |
| worker to master | ("error", phase, task_id, attempt, traceback) |

The pipes carry only small control messages. Intermediate data goes through files.

### Design choices

| choice | reason | cost |
|---|---|---|
| processes, not threads | parallel CPU use despite the GIL, isolation | creation and communication cost |
| one pipe per worker | the master knows who does what; killing a worker cannot damage another channel | several channels to manage |
| intermediate data in files | larger than the buffer, survives a worker death | disk and serialisation cost |
| JSON lines | readable, easy to inspect | slower than a binary format, limited types |
| CRC32 partitioning | same result in every process | keys may be unevenly spread |
| attempt files, master publishes | safe retries | temporary disk space |

## 5. Implementation

### 5.1 Input splitting
Each input file is cut into byte ranges, and each range becomes one map task. A
range can end in the middle of a line, so one rule is applied: **a line belongs
to the split in which it starts**. A test checks every split size on text with
empty lines, Windows line endings, non-ASCII characters and no final newline.

### 5.2 Map task
The worker reads its split and applies the mapper. Each pair goes into the buffer
of its partition, chosen with CRC32 of the key modulo the number of reducers.
When the buffer is full, it is sorted, optionally combined, and written to disk
(a **spill**). At the end, the spills are merged into one sorted file per
partition.

Python's hash() is not used, because string hashes can differ between
interpreter processes.

### 5.3 Shuffle and reduce task
Reduce task p reads partition p of every map task. The sorted files are combined
with a k-way merge, equal keys are grouped and the reducer is called once for
each key. If there are more than 64 files, the merge runs in several passes.

### 5.4 Scheduler
Until all tasks of a phase succeed, the master repeats three steps:

1. give a pending task to each idle worker;
2. sleep until a busy worker sends a message or ends, for at most 0.1 s;
3. handle each result, dead worker or timeout.

A faster worker finishes sooner and therefore receives more tasks.

### 5.5 Safe file writing

```
tmp = f"{path}.tmp-{os.getpid()}"
with open(tmp, "w", encoding="utf-8") as f:
    yield f
    f.flush()
    os.fsync(f.fileno())
os.replace(tmp, path)
```

This is the core of atomic_write (error cleanup omitted). A reader never sees a
half written file under its final name, because rename is atomic inside one file
system.

## 6. Fault tolerance

| failure | detection | reaction |
|---|---|---|
| exception in user code | error message | retry; the worker is kept |
| killed or crashed worker | process no longer alive | new worker, retry |
| stuck task | duration above the timeout | SIGKILL, new worker, retry |
| repeated failure | attempt limit (3 by default) | job fails, workers stopped, files cleaned |
| Ctrl+C (SIGINT) | KeyboardInterrupt in the master | workers stopped, files cleaned, exit code 130 |
| master killed | watcher thread in each worker | the worker exits |

A retry is safe because each attempt writes its own files, the master only uses
files reported by a successful attempt, counters of failed attempts are ignored,
and only the master writes into the output directory. This assumes that mapper
and reducer give the same result when run again and have no external side effects.

Each worker starts this thread to avoid becoming an orphan:

```
def watch():
    parent.join()   # returns when the master ends
    os._exit(1)

threading.Thread(target=watch, daemon=True).start()
```

Failures can be simulated with the option --inject, with the kinds crash, hang
and error.

## 7. Example applications

| application | map | reduce |
|---|---|---|
| word count | (word, 1) | sum |
| inverted index | (word, file name) | sorted list of files |
| grep | matching lines, with file and position | keeps the lines |
| K-means | (nearest centroid, sum and count) | new centroid |

### K-means, the artificial intelligence example
K-means is an unsupervised machine learning algorithm that groups points into k
clusters. Each iteration is one MapReduce job. The mapper assigns each point to
its nearest centroid. The combiner adds up the points and counts them. The
reducer computes the new average. The loop stops when the centroids no longer
move, or after 20 iterations.

The combiner sends **sums and counts**, not averages: an average of partial
averages would be wrong when the groups have different sizes.

On 600 generated points around (0, 0), (10, 10) and (-10, 8), the program
finished after 3 iterations with these centroids:

| centroid found | true centre |
|---|---|
| (-9.912, 8.034) | (-10, 8) |
| (-0.011, -0.019) | (0, 0) |
| (9.947, 9.716) | (10, 10) |

## 8. User guide
Requirements: Python 3 on Linux or WSL. No package to install.

```
git clone https://github.com/aymen1212125/mini-mapreduce.git
cd mini-mapreduce
python3 -m unittest -v
bash scripts/demo.sh
bash scripts/observe.sh
python3 benchmarks/benchmark.py
python3 -m mapreduce run wordcount -i data/*.txt -o out -w 2 -r 2 -v
python3 -m examples.kmeans data/points.csv -k 3
```

The output directory of a job must be empty or not exist.

## 9. Tests and validation
The project has 25 automated tests.

| area | what is verified |
|---|---|
| splitting | each line read once; empty and missing files |
| storage | special characters, CRC32, multi-pass merge, atomic write |
| correctness | word count equals a reference; independent of settings; fork and spawn |
| examples | inverted index, grep, K-means on a small known data set |
| faults | crash in map and reduce, hang, exception, repeated failure |
| signals | Ctrl+C cleans up; no worker survives a killed master |

All 25 tests passed in the development environment (Python 3.12 and 3.13), and
the GitHub Actions run of the first published version succeeded. They also passed
on one of the authors' computers: **Ran 25 tests in 6.507s, OK**.

### Observation of the running processes
The script observe.sh was run on the same computer. It makes one worker hang on
purpose so that the processes can be inspected with ps and /proc.

| PID | PPID | role | state | wait channel (truncated by ps) |
|---|---|---|---|---|
| 549 | 546 | master | S | poll_schedule_timeou |
| 551 | 549 | worker with injected hang | Sl | hrtimer_nanosleep |
| 552 | 549 | idle worker | Sl | unix_stream_read_gen |
| 553 | 549 | idle worker | Sl | unix_stream_read_gen |

Observations:
- The three workers have the master as parent and share process group 549.
- All processes were sleeping. The master was waiting for events, one worker was
  in the injected sleep and two were waiting to read from a socket.
- Each worker had 2 threads (main and watcher); the master had 1.
- **Descriptor inheritance:** the master held socket 1407. Workers 552 and 553,
  created with fork, also showed socket 1407. A process can therefore hold a copy
  of a channel it does not use, so end of file is not reliable for detecting that
  the master died.
- After SIGINT, the master returned exit code 130 and workers 551, 552 and 553
  no longer existed.

## 10. Performance
Word count on 20 MB of generated text, median of 5 runs, Python 3.13.18,
**2 CPUs**, cloud Linux container. These measurements were not made on the
authors' computer, and results depend on the machine.

![Execution time of word count](img/benchmark.png)

| configuration | time (s) | speedup vs 1 worker | shuffle records |
|---|---|---|---|
| sequential, no framework | 0.61 | - | - |
| 1 worker | 2.27 | 1.00x | 540 |
| 2 workers | 1.38 | 1.64x | 540 |
| 4 workers | 1.45 | 1.57x | 540 |
| 2 workers, no combiner | 8.15 | 0.28x | 2,933,139 |

- **The sequential loop was fastest**, about 2.3 times faster than the framework
  with 2 workers. It keeps one small dictionary in memory. The framework also
  creates processes, builds and sorts pairs, serialises them and writes files.
  The text has few distinct words, which favours the sequential version.
- **From 1 to 2 workers** the speedup was 1.64. It is below 2, which is expected
  when part of the work is not parallel or adds overhead.
- **4 workers did not help** on 2 CPUs, since the processes share the cores.
- **The combiner mattered most:** shuffle records fell from 2,933,139 to 540, and
  with 2 workers the time fell from 8.15 s to 1.38 s.
- **Profiling** showed that key encoding was a large cost. A faster path for
  string keys reduced the profiled time of one map task on 4 MB from 2.53 s to
  1.87 s (one profiled run each).

Parallelism may pay off when the computation per line is expensive compared with
the cost of moving data. This benchmark did not measure that case.

## 11. Technical points that needed care
- **Dead master:** with fork, inherited descriptors make end of file unreliable.
  A thread therefore waits for the parent process.
- **Stuck workers:** a first version checked the master only between tasks, so a
  stuck worker could stay alive after the master was killed. The thread fixed this.
- **Result then death:** a worker may send its result and end immediately. The
  master checks whether it is dead before reading the pipe, so that a result
  already sent is not lost.
- **Hash randomisation:** hash() is unsuitable for partitioning.

## 12. Limits and future work

Current limits:
- One machine only, and the master is a single point of failure.
- If the master is killed with SIGKILL or SIGTERM, its temporary directory stays.
- Each output file is renamed atomically, but not the whole set. The output is
  complete only if the _SUCCESS file exists.
- Directories are not synchronised with fsync, so durability after a power
  failure is not guaranteed.
- The buffer limit counts records, not bytes. The inverted index keeps all values
  of one key in memory.
- Keys are sorted by their JSON text, so the number 10 comes before 9.
- A long but healthy task needs a larger timeout.
- Processes started by user code are not managed by the master.

Possible improvements: speculative execution, a memory limit in bytes, a binary
and compressed intermediate format, and workers on several machines through
network sockets.

## 13. Conclusion
The framework runs jobs in parallel processes and, in the tests, recovers from
crashes, stuck tasks and exceptions with correct results. The project connects
operating system concepts to observable behaviour: parent and child processes,
sleeping states, sockets and signals. The measurements also show that
parallelism has a cost, and that reducing intermediate data was the most
effective improvement among those measured.

## Reference
J. Dean and S. Ghemawat, *MapReduce: Simplified Data Processing on Large
Clusters*, OSDI 2004.

## Appendix: questions to prepare for the presentation
1. **Why processes instead of threads?** The GIL and isolation.
2. **How is a dead worker detected?** The process is no longer alive; its
   sentinel wakes the master.
3. **How is a stuck worker detected?** Only by timeout.
4. **Why can a task be run again safely?** Attempt files, atomic rename,
   publication by the master, functions without side effects.
5. **What is the shuffle here?** Reducer p reads partition p of every map task.
6. **Why a barrier between map and reduce?** A reducer needs all values of a key.
7. **When can a combiner be used?** When partial reduction does not change the
   result. A sum works; an average of averages does not.
8. **What is the difference with Hadoop?** One machine, local files, no
   replication and a single master.
