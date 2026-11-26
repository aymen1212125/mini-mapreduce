#!/usr/bin/env python3
"""Compare a plain sequential word count with the framework.

Usage: python3 benchmarks/benchmark.py [--size-mb 20] [--repeat 3]
"""

import argparse
import os
import platform
import statistics
import sys
import tempfile
import time
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]

from examples import wordcount  # noqa: E402
from generate_data import text  # noqa: E402
from mapreduce import Job, run_job  # noqa: E402


def sequential(path):
    counts = Counter()
    with open(path, encoding="utf-8") as f:
        for line in f:
            counts.update(wordcount.WORD.findall(line.lower()))
    return dict(counts)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--size-mb", type=float, default=20)
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    cpus = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
    print(f"Python {platform.python_version()}, {cpus} CPUs, "
          f"{args.size_mb} MB input, median of {args.repeat} runs\n")

    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "input.txt")
        text(path, args.size_mb, seed=42)
        times = []
        for _ in range(args.repeat):
            start = time.perf_counter()
            expected = sequential(path)
            times.append(time.perf_counter() - start)
        base = statistics.median(times)
        print("| configuration | time (s) | speedup vs 1 worker | shuffle records |")
        print("|---|---|---|---|")
        print(f"| sequential, no framework | {base:.2f} | - | - |")

        no_combiner = Job("plain", wordcount.mapper, wordcount.reducer)
        combined = wordcount.make_job({})
        configs = [("1 worker", combined, 1), ("2 workers", combined, 2),
                   ("4 workers", combined, 4),
                   (f"{cpus} workers, no combiner", no_combiner, cpus)]
        one_worker = None
        run_number = 0
        for label, job, workers in configs:
            times = []
            for _ in range(args.repeat):
                run_number += 1
                start = time.perf_counter()
                result = run_job(job, [path], os.path.join(tmp, f"out{run_number}"),
                                 num_workers=workers, task_timeout=None)
                times.append(time.perf_counter() - start)
                assert dict(result.items()) == expected, "wrong result"
            median = statistics.median(times)
            one_worker = one_worker or median
            print(f"| {label} | {median:.2f} | {one_worker / median:.2f}x "
                  f"| {result.counters['shuffle_records']} |")


if __name__ == "__main__":
    main()
