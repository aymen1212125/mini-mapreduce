# Report: Mini-framework MapReduce local

**Course:** Advanced Operating Systems
**School:** USTO Oran, 4th year engineering, computer security
**Student(s):** _to be completed_
**Teacher:** _to be completed_

## 1. Introduction
MapReduce is a programming model introduced by Google (Dean and Ghemawat,
OSDI 2004). The programmer writes a *map* function, which produces key/value
pairs, and a *reduce* function, which combines the values of one key. The
framework handles parallel execution and failures.

**Goal:** build a local version of such a framework to study how an operating
system supports parallel and fault-tolerant execution.

## 2. Requirements
- Run map and reduce tasks in parallel processes.
- Give correct results for any number of workers, reducers and splits.
- Survive worker crashes, hung tasks and exceptions.
- Process intermediate data through bounded buffers and disk.
- Leave no worker process behind.

## 3. Design
See [ARCHITECTURE.md](ARCHITECTURE.md). Main choices:

| choice | reason | cost |
|---|---|---|
| processes, not threads | parallel CPU use despite the GIL, isolation | creation and communication cost |
| one pipe per worker | the master knows who does what; killing a worker cannot damage another channel | master manages several channels |
| intermediate data in files | larger than the buffer, survives a worker death | disk and serialisation cost |
| JSON lines | readable, easy to inspect | slower than a binary format, limited types |
| CRC32 partitioning | same result in every process | keys may be unevenly spread |
| attempt files and master commit | safe retries | temporary disk space |

## 4. Implementation
The operating system mechanisms are explained in
[OS_CONCEPTS.md](OS_CONCEPTS.md).

**Map task:** read a byte range, apply the mapper, place each pair in the buffer
of its partition. When the buffer is full: sort, combine, spill. At the end,
merge the spills into one sorted file per partition.

**Reduce task:** merge the files of one partition, group equal keys, apply the
reducer, write the result.

**Line boundaries:** a line belongs to the split in which it starts. A test
checks every split size on a file with empty lines, Windows line endings,
non-ASCII text and no final newline.

**K-means:** each iteration is one job. The mapper assigns points to the nearest
centroid, the combiner sums points, the reducer computes the new centroid. The
loop stops when centroids no longer move or after 20 iterations.

## 5. Tests
`python3 -m unittest -v` runs 25 tests:

| area | what is verified |
|---|---|
| splitting | each line read once; empty and missing files |
| storage | special characters, stable CRC32, multi-pass merge, atomic write |
| correctness | word count equals a reference; independent of settings; fork and spawn |
| examples | inverted index, grep, K-means on a small known data set |
| faults | crash in map and reduce, hang, exception, repeated failure |
| signals | Ctrl+C cleans up; no worker survives a killed master |

All 25 passed in the development environment.

## 6. Performance
Word count, 20 MB of generated text, median of 5 runs, Python 3.13.18,
**2 CPUs**, cloud Linux container. Re-run the benchmark on your machine: the
numbers will differ.

| configuration | time (s) | speedup vs 1 worker | shuffle records |
|---|---|---|---|
| sequential, no framework | 0.61 | - | - |
| 1 worker | 2.27 | 1.00x | 540 |
| 2 workers | 1.38 | 1.64x | 540 |
| 4 workers | 1.45 | 1.57x | 540 |
| 2 workers, no combiner | 8.15 | 0.28x | 2933139 |

Analysis:
- **The sequential loop is faster** than the framework (about 2.3 times faster
  than 2 workers). It keeps one small dictionary in memory. The framework also
  creates processes, builds and sorts pairs, serialises them and writes files
  with `fsync`. The vocabulary here has few distinct words, which favours the
  sequential version.
- **Going from 1 to 2 workers** gave a speedup of 1.64. It is below 2, as
  expected when part of the work is not parallel or has overhead.
- **4 workers did not help** on 2 CPUs: the processes share the same cores.
- **The combiner matters a lot:** shuffle records fell from 2,933,139 to 540,
  and with 2 workers the time fell from 8.15 s to 1.38 s.
- **Profiling** showed that key encoding was a large cost of a map task. A fast
  path for string keys reduced the profiled time of one map task on 4 MB from
  2.53 s to 1.87 s (single profiled runs).

A local MapReduce is therefore mainly useful here as a study of OS mechanisms.
Parallelism can pay off when the computation per line is expensive compared with
the cost of moving data, but this benchmark did not measure that case.

## 7. Technical points that needed care
- **Inherited descriptors:** with `fork`, end of file is not a reliable way to
  detect a dead master. Solution: a thread waits for the parent process.
- **Stuck workers:** a first version checked the master only between tasks, so a
  stuck worker stayed alive after the master was killed. The thread fixed this.
- **Result then death:** a worker may send its result and die right after. The
  master checks whether it is dead *before* reading the pipe, so a result
  already sent is not lost.
- **Hash randomisation:** `hash()` is unsuitable for partitioning.

## 8. Limits and future work
Limits are listed in [ARCHITECTURE.md](ARCHITECTURE.md#limits). Possible
improvements: speculative execution, a memory limit in bytes, a binary
intermediate format, compression, workers on several machines through sockets.

## 9. Conclusion
The framework runs jobs in parallel processes and, in the tests, recovers from
crashes, hangs and exceptions with correct results. The measurements show that
parallelism has a cost, and that reducing intermediate data was the most
important optimisation observed.

## Appendix: questions to prepare for the presentation
1. **Why processes instead of threads?** The GIL and isolation.
2. **How do you detect a dead worker?** The process is no longer alive; its
   sentinel wakes the master.
3. **How do you detect a stuck worker?** Only by timeout.
4. **Why can a task be run again safely?** Attempt files, atomic rename, master
   commit, functions without side effects.
5. **What is the shuffle here?** Reducer p reads partition p of every map task.
6. **Why a barrier between map and reduce?** A reducer needs all values of a key.
7. **When can a combiner be used?** When partial reduction does not change the
   result. A sum works; a plain average of averages does not, so K-means sends
   sums and counts.
8. **What is the difference with Hadoop?** One machine, local files, no
   replication, and a single master.

## Reference
J. Dean and S. Ghemawat, *MapReduce: Simplified Data Processing on Large
Clusters*, OSDI 2004.
