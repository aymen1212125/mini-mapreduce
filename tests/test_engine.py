import multiprocessing
import os
import signal
import subprocess
import sys
import time
import unittest
from collections import Counter

from examples import grep, inverted_index, wordcount
from examples.kmeans import kmeans
from mapreduce import Fault, Job, JobFailed, run_job
from tests.test_core import TempDirTest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TEXT = ("the kernel schedules the process\n" * 40
        + "a pipe connects one process to another process\n" * 25)
EXPECTED = Counter(TEXT.split())


class EngineTest(TempDirTest):
    def setUp(self):
        super().setUp()
        self.input = self.write("in.txt", TEXT.encode())
        self.runs = 0

    def tearDown(self):
        # No worker process and no temporary directory may remain.
        self.assertEqual(multiprocessing.active_children(), [])
        self.assertEqual([n for n in os.listdir(self.dir) if n.startswith(".mr-work-")], [])

    def run_wordcount(self, job=None, **options):
        self.runs += 1
        settings = dict(num_workers=3, num_reducers=3, split_size=200,
                        buffer_records=20, task_timeout=20)
        settings.update(options)
        return run_job(job or wordcount.make_job({}), [self.input],
                       os.path.join(self.dir, f"out{self.runs}"), **settings)

    def test_wordcount_is_correct(self):
        result = self.run_wordcount()
        self.assertEqual(dict(result.items()), dict(EXPECTED))
        self.assertGreater(result.counters["spills"], result.counters["map_tasks"])

    def test_result_does_not_depend_on_configuration(self):
        for workers, reducers, split, buffer in [(1, 1, 10**6, 10**6), (2, 5, 37, 1), (6, 2, 500, 7)]:
            result = self.run_wordcount(num_workers=workers, num_reducers=reducers,
                                        split_size=split, buffer_records=buffer)
            self.assertEqual(dict(result.items()), dict(EXPECTED))

    def test_without_combiner_same_result_but_more_shuffle(self):
        plain = Job("plain", wordcount.mapper, wordcount.reducer)
        without = self.run_wordcount(job=plain)
        combined = self.run_wordcount()
        self.assertEqual(dict(without.items()), dict(combined.items()))
        self.assertLess(combined.counters["shuffle_records"],
                        without.counters["shuffle_records"])

    def test_spawn_start_method(self):
        result = self.run_wordcount(start_method="spawn", num_workers=2)
        self.assertEqual(dict(result.items()), dict(EXPECTED))

    def check_recovery(self, kind, phase, status, **options):
        result = self.run_wordcount(faults=[Fault(kind, phase, 1)], **options)
        self.assertEqual(dict(result.items()), dict(EXPECTED))
        self.assertEqual(result.counters["task_retries"], 1)
        self.assertEqual([h["status"] for h in result.history if h["status"] != "done"],
                         [status])
        # Counters of failed attempts are not added twice.
        self.assertEqual(result.counters["map_input_lines"], 65)
        return result

    def test_recovers_from_crashed_map_worker(self):
        self.assertEqual(self.check_recovery("crash", "map", "crashed")
                         .counters["workers_restarted"], 1)

    def test_recovers_from_crashed_reduce_worker(self):
        self.check_recovery("crash", "reduce", "crashed")

    def test_recovers_from_hung_worker(self):
        self.check_recovery("hang", "map", "timeout", task_timeout=1.0)

    def test_recovers_from_exception(self):
        self.assertEqual(self.check_recovery("error", "reduce", "error")
                         .counters["workers_restarted"], 0)

    def test_job_fails_after_max_attempts_and_publishes_nothing(self):
        with self.assertRaisesRegex(JobFailed, "failed 3 times"):
            self.run_wordcount(faults=[Fault("crash", "reduce", 0, attempts=99)])
        self.assertEqual(os.listdir(os.path.join(self.dir, "out1")), [])

    def test_refuses_non_empty_output(self):
        self.run_wordcount()
        self.runs = 0
        with self.assertRaises(FileExistsError):
            self.run_wordcount()

    def test_empty_input(self):
        self.input = self.write("empty.txt", b"")
        result = self.run_wordcount()
        self.assertEqual(list(result.items()), [])

    def test_invalid_settings(self):
        for bad in ({"num_workers": 0}, {"num_reducers": 0}, {"buffer_records": 0}):
            with self.assertRaises(ValueError):
                self.run_wordcount(**bad)

    def test_inverted_index(self):
        a = self.write("a.txt", b"kernel pipe\nkernel\n")
        b = self.write("b.txt", b"pipe socket\n")
        result = run_job(inverted_index.make_job({}), [a, b],
                         os.path.join(self.dir, "index"), num_workers=2,
                         split_size=5, buffer_records=1)
        self.assertEqual(dict(result.items()), {
            "kernel": ["a.txt"], "pipe": ["a.txt", "b.txt"], "socket": ["b.txt"]})

    def test_grep(self):
        result = run_job(grep.make_job({"pattern": "pipe"}), [self.input],
                         os.path.join(self.dir, "grep"), num_workers=2, split_size=100)
        self.assertEqual(len(list(result.items())), 25)

    def test_kmeans_finds_clusters(self):
        rows = [f"{cx + dx},{cy + dy}" for cx, cy in [(0, 0), (10, 10), (-10, 8)]
                for dx in (-1, 0, 1) for dy in (-1, 0, 1)]
        path = self.write("points.csv", ("\n".join(rows) + "\n").encode())
        centroids, _ = kmeans(path, 3, num_workers=2, split_size=40)
        for got, want in zip(sorted(centroids), [(-10, 8), (0, 0), (10, 10)]):
            self.assertAlmostEqual(got[0], want[0])
            self.assertAlmostEqual(got[1], want[1])


def _running(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except FileNotFoundError:
        return False


def _children(pid):
    try:
        with open(f"/proc/{pid}/task/{pid}/children") as f:
            return [int(p) for p in f.read().split()]
    except FileNotFoundError:
        return []


@unittest.skipUnless(os.path.exists("/proc/self/task"), "needs Linux /proc")
class SignalTest(TempDirTest):
    def start_hanging_job(self):
        path = self.write("in.txt", TEXT.encode())
        process = subprocess.Popen(
            [sys.executable, "-m", "mapreduce", "run", "wordcount", "-i", path,
             "-o", os.path.join(self.dir, "out"), "-w", "2",
             "--inject", "hang:map:0:99", "--timeout", "60"],
            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True)
        self.addCleanup(process.wait)
        self.addCleanup(lambda: process.poll() is None and process.kill())
        deadline = time.time() + 10
        while len(_children(process.pid)) < 2 and time.time() < deadline:
            time.sleep(0.05)
        workers = _children(process.pid)
        self.assertEqual(len(workers), 2)
        time.sleep(0.5)
        return process, workers

    def assert_all_exit(self, pids):
        deadline = time.time() + 10
        while any(map(_running, pids)) and time.time() < deadline:
            time.sleep(0.05)
        self.assertEqual([p for p in pids if _running(p)], [])

    def test_ctrl_c_stops_workers_and_cleans_up(self):
        process, workers = self.start_hanging_job()
        os.killpg(process.pid, signal.SIGINT)  # what the terminal does
        self.assertEqual(process.wait(10), 130)
        self.assert_all_exit(workers)
        self.assertEqual([n for n in os.listdir(self.dir) if n.startswith(".mr-work-")], [])

    def test_all_workers_exit_if_master_is_killed(self):
        # One worker is stuck inside a task, the other one is idle.
        process, workers = self.start_hanging_job()
        process.kill()  # SIGKILL: the master cannot clean up anything
        process.wait()
        self.assert_all_exit(workers)


if __name__ == "__main__":
    unittest.main()
