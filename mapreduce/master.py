"""The master: creates worker processes, schedules tasks, handles failures."""

import multiprocessing
import os
import shutil
import tempfile
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from multiprocessing.connection import wait

from .splitter import make_splits
from .storage import decode_key, read_records
from .tasks import MapTask, ReduceTask
from .worker import STOP, worker_main


class JobFailed(RuntimeError):
    """A task failed more times than allowed."""


@dataclass
class JobResult:
    output_files: list
    counters: dict
    history: list = field(default_factory=list)  # one entry per task attempt (with start time)
    seconds: float = 0.0

    def items(self):
        """Yield every (key, value) of the final output."""
        for path in self.output_files:
            for encoded_key, value in read_records(path):
                yield decode_key(encoded_key), value


class _Worker:
    """Master-side handle: the process, its pipe, and what it is doing."""

    def __init__(self, context, job, faults):
        self.conn, child_conn = context.Pipe(duplex=True)
        self.process = context.Process(
            target=worker_main, args=(child_conn, job, faults), daemon=True)
        self.process.start()
        child_conn.close()  # the master keeps only its own end
        self.task = None
        self.attempt = 0
        self.started = 0.0

    def assign(self, task, attempt):
        self.task, self.attempt, self.started = task, attempt, time.monotonic()
        self.conn.send((task, attempt))

    def stop(self):
        """Ask politely if idle, otherwise kill. Always reap the process."""
        if self.task is None and self.process.is_alive():
            try:
                self.conn.send(STOP)
            except OSError:
                pass
            self.process.join(1.0)
        if self.process.is_alive():
            self.process.kill()
        self.process.join()  # waitpid(): no zombie is left behind
        self.conn.close()


class _Pool:
    def __init__(self, context, job, faults, size, max_attempts, task_timeout, log):
        self._spawn = lambda: _Worker(context, job, faults)
        self.size = size
        self.max_attempts = max_attempts
        self.task_timeout = task_timeout
        self.log = log
        self.workers = []
        self.history = []
        self.counters = Counter()
        self.t0 = time.monotonic()  # origin of the "start" times in history

    def start(self):
        while len(self.workers) < self.size:
            self.workers.append(self._spawn())

    def shutdown(self):
        for worker in self.workers:
            worker.stop()
        self.workers.clear()

    def _replace(self, worker):
        worker.stop()
        self.workers[self.workers.index(worker)] = self._spawn()
        self.counters["workers_restarted"] += 1

    def _record(self, worker, status):
        entry = {"phase": worker.task.phase, "task": worker.task.task_id,
                 "attempt": worker.attempt, "pid": worker.process.pid,
                 "status": status,
                 "start": round(worker.started - self.t0, 4),
                 "seconds": round(time.monotonic() - worker.started, 4)}
        self.history.append(entry)
        self.log("{phase} task {task} attempt {attempt} on pid {pid}: "
                 "{status} ({seconds:.2f}s)".format(**entry))

    def run_phase(self, tasks):
        """Run all tasks. Returns {task_id: output} of successful attempts.

        A phase ends only when every task succeeded: this is the barrier
        between map and reduce.
        """
        pending = deque((task, 1) for task in tasks)
        results = {}

        def retry(task, attempt, reason):
            if attempt >= self.max_attempts:
                raise JobFailed(f"{task.phase} task {task.task_id} failed "
                                f"{attempt} times. Last failure: {reason}")
            self.counters["task_retries"] += 1
            pending.appendleft((task, attempt + 1))

        while len(results) < len(tasks):
            # 1. Give work to idle workers (dynamic load balancing).
            for worker in list(self.workers):
                if worker.task is None and pending:
                    if not worker.process.is_alive():
                        self._replace(worker)
                        continue
                    task, attempt = pending.popleft()
                    try:
                        worker.assign(task, attempt)
                    except OSError:
                        pending.appendleft((task, attempt))
                        worker.task = None
                        self._replace(worker)

            # 2. Sleep until a worker sends a message or a process ends.
            busy = [w for w in self.workers if w.task is not None]
            if not busy:
                continue
            wait([w.conn for w in busy] + [w.process.sentinel for w in busy], timeout=0.1)

            # 3. Look at what happened to each busy worker.
            for worker in busy:
                task, attempt = worker.task, worker.attempt
                # Check death BEFORE the pipe: a result sent just before the
                # process ended must not be lost.
                dead = not worker.process.is_alive()
                message = None
                try:
                    if worker.conn.poll(0):
                        message = worker.conn.recv()
                except (EOFError, OSError):
                    dead = True

                if message is not None:
                    if message[0] == "done":
                        self._record(worker, "done")
                        results[task.task_id] = message[4]
                        self.counters.update(message[5])
                    else:
                        self._record(worker, "error")
                        retry(task, attempt, message[4])
                    worker.task = None
                elif dead:
                    worker.process.join()
                    code = worker.process.exitcode
                    self._record(worker, "crashed")
                    self._replace(worker)
                    retry(task, attempt, f"worker died (exit code {code})")
                elif (self.task_timeout is not None
                      and time.monotonic() - worker.started > self.task_timeout):
                    self._record(worker, "timeout")
                    self._replace(worker)  # SIGKILL the stuck process
                    retry(task, attempt, f"timeout after {self.task_timeout}s")
        return results


def _prepare_output_dir(output_dir):
    os.makedirs(output_dir, exist_ok=True)
    if os.listdir(output_dir):
        raise FileExistsError(f"output directory is not empty: {output_dir}")


def run_job(job, inputs, output_dir, num_workers=None, num_reducers=4,
            split_size=1 << 20, buffer_records=100_000, max_attempts=3,
            task_timeout=60.0, faults=(), keep_intermediate=False,
            start_method=None, log=None):
    """Run a job and return a JobResult.

    num_workers     worker processes (default: number of CPUs)
    num_reducers    number of reduce tasks and of output files
    split_size      bytes of input per map task
    buffer_records  pairs kept in memory by a map task before spilling
    max_attempts    attempts allowed for one task before the job fails
    task_timeout    seconds before an attempt is considered stuck (None: never)
    start_method    "fork", "spawn" or "forkserver" (default: fork if possible)
    """
    num_workers = num_workers if num_workers is not None else (os.cpu_count() or 1)
    for name, value in (("num_workers", num_workers), ("num_reducers", num_reducers),
                        ("buffer_records", buffer_records), ("max_attempts", max_attempts)):
        if value < 1:
            raise ValueError(f"{name} must be at least 1")
    if start_method is None:
        start_method = "fork" if "fork" in multiprocessing.get_all_start_methods() else "spawn"

    started = time.monotonic()
    splits = make_splits(inputs, split_size)
    output_dir = os.path.abspath(output_dir)
    _prepare_output_dir(output_dir)
    # Same file system as the output, so the final rename is atomic.
    work_dir = tempfile.mkdtemp(prefix=".mr-work-", dir=os.path.dirname(output_dir))
    pool = _Pool(multiprocessing.get_context(start_method), job, tuple(faults),
                 num_workers, max_attempts, task_timeout, log or (lambda text: None))
    try:
        pool.start()
        pool.log(f"job '{job.name}': {len(splits)} map tasks, "
                 f"{num_reducers} reduce tasks, {num_workers} workers")
        map_tasks = [MapTask(i, split, num_reducers, work_dir, buffer_records)
                     for i, split in enumerate(splits)]
        map_outputs = pool.run_phase(map_tasks)

        # Shuffle: reducer p reads partition p of every map task.
        reduce_tasks = [
            ReduceTask(p, tuple(map_outputs[i][p] for i in range(len(map_tasks))), work_dir)
            for p in range(num_reducers)]
        reduce_outputs = pool.run_phase(reduce_tasks)

        # Commit: only the master publishes results.
        output_files = []
        for p in range(num_reducers):
            final = os.path.join(output_dir, f"part-{p:05d}.jsonl")
            os.replace(reduce_outputs[p], final)
            output_files.append(final)
        with open(os.path.join(output_dir, "_SUCCESS"), "w"):
            pass

        counters = dict(pool.counters)
        counters.update(map_tasks=len(map_tasks), reduce_tasks=num_reducers)
        counters.setdefault("task_retries", 0)
        counters.setdefault("workers_restarted", 0)
        return JobResult(output_files, counters, pool.history, time.monotonic() - started)
    finally:
        pool.shutdown()
        if keep_intermediate:
            pool.log(f"intermediate files kept in {work_dir}")
        else:
            shutil.rmtree(work_dir, ignore_errors=True)
