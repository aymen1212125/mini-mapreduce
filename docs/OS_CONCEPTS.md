# Operating system concepts used in this project

Written for a reader who is new to Linux processes. Read in order.

## 1. Process
A program is a file. A **process** is that program running, with its own memory
and a number, the **PID**. Here there is one *master* process and several
*worker* processes. Processes do not share variables.

Why processes and not threads? In standard CPython the global interpreter lock
(GIL) lets only one thread run Python code at a time. Separate processes can use
several CPU cores. A crashed process also does not take the others with it.

## 2. Creating processes: fork and spawn
With `fork`, Linux creates a child that starts as a copy of the parent. Memory
is copied only when one side modifies it (**copy-on-write**). With `spawn`, a new
Python interpreter starts and imports the code again: slower, but nothing is
inherited by accident. See `_Worker` in `master.py`.

## 3. File descriptors
An open file, pipe or socket is identified by a small number, the **file
descriptor**. `ls -l /proc/<PID>/fd` shows them. A forked child inherits the
descriptors of its parent. A process has a maximum number of open descriptors
(`ulimit -n`), which is why `merge_sorted_files` merges at most 64 files at once.

## 4. Inter-process communication (IPC)
Because memory is not shared, processes must exchange messages.
`multiprocessing.Pipe(duplex=True)` gives two connected ends. On Linux it is a
Unix **socket pair**, shown as `socket:[...]` in `/proc/<PID>/fd`.
Objects are serialised with `pickle` before being sent.

**A trap:** a reader gets "end of file" only when *every* copy of the other end
is closed. With `fork`, other workers may hold inherited copies. This is why a
worker does not rely on end of file to know that the master died.

## 5. Waiting without wasting CPU
A loop that keeps asking "finished yet?" wastes the processor (**busy waiting**).
`connection.wait()` asks the kernel to put the master to sleep until a pipe has
data, a process ends, or 0.1 s pass. The process state is then `S` (sleeping).

## 6. Scheduling
The Linux scheduler decides which process runs on which CPU. Our master does a
second, higher level scheduling: which *task* goes to which *worker*. With more
CPU-bound workers than cores, the workers must share the cores.

## 7. Signals
A **signal** is a short notification sent to a process.

| signal | meaning here |
|---|---|
| `SIGINT` | Ctrl+C. Sent to the whole foreground process group. Workers ignore it; the master handles it and stops them. |
| `SIGKILL` | Cannot be caught or ignored. Used to kill a stuck worker, and to simulate a crash. |
| `SIGTERM` | Polite request to terminate. Workers keep the default action. |

## 8. Zombies and orphans
- A **zombie** is a finished process whose parent has not yet read its exit
  status. `process.join()` (which uses `waitpid`) removes it.
- An **orphan** is a process whose parent died. To avoid workers running for
  nothing, each worker has a thread that waits for the master and then calls
  `os._exit`.

A negative exit code in Python means "killed by a signal": `-9` is `SIGKILL`.

## 9. Failure detection
The kernel tells the master when a process ends. It cannot tell whether a
running process is stuck. That is why a **timeout** is needed. A timeout cannot
distinguish "stuck" from "very slow".

## 10. Files, atomic rename and fsync
Writing a large file takes many operations. If the process dies in the middle,
the file is incomplete. Solution in `atomic_write`:

1. write to a temporary file;
2. `flush()` (Python buffer to kernel) and `fsync()` (kernel cache to disk);
3. `os.replace()`: inside one file system, `rename` is **atomic**.

Readers see the old state or the complete new file, never a half file.

## 11. Memory limits and external sorting
Data may be larger than memory. The map task keeps a limited number of pairs,
sorts them and writes them to disk (**spill**). Sorted files are then combined
with a **k-way merge** (`heapq.merge`), which keeps only one record per file in
memory, plus the I/O buffers. The virtual memory system uses a similar idea of
moving data to disk, but here the program controls it.

## 12. Synchronisation: the barrier
A reducer needs the data of *all* map tasks. The master therefore starts reduce
tasks only after the last map task succeeded. This waiting point is a **barrier**.
No lock is needed: each file has one writer and is read after it is complete.

## 13. Determinism between processes
Python's `hash()` of a string changes between interpreter runs. If two workers
computed different partitions for one word, the word would be counted twice,
separately. We use **CRC32**, which always gives the same value.

## See it yourself
Run `bash scripts/observe.sh`. Typical things to find:

- all workers have the master's PID as **PPID**;
- state `S`: sleeping;
- `WCHAN` is the kernel function where the process sleeps (the name depends on
  the kernel, and WSL may show less information);
- the worker with the injected hang sleeps in a timer, the idle ones wait to
  read from their socket;
- each worker has 2 threads: the main one and the one watching the master.
