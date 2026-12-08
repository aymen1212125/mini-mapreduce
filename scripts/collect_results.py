#!/usr/bin/env python3
"""Run the real framework and record what really happened.

Nothing here is simulated: every number comes from a real run on this computer.
The results are written to web/results.json and web/results.js. The web page
reads results.js (a plain script, so index.html also works when opened
straight from disk).

    python3 scripts/collect_results.py            # full recording, about 1-2 minutes
    python3 scripts/collect_results.py --quick    # smaller inputs, for a fast check
"""

import argparse
import datetime
import glob
import json
import math
import multiprocessing
import os
import platform
import re
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]

from examples import kmeans as km  # noqa: E402
from examples import wordcount  # noqa: E402
from generate_data import text  # noqa: E402
from mapreduce import Fault, Job, run_job  # noqa: E402
from mapreduce import storage  # noqa: E402

DATA_FILES = sorted(glob.glob(os.path.join(ROOT, "data", "*.txt")))


def say(message):
    print(f"[collect] {message}", flush=True)


def cpu_count():
    return len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()


def count_words(path):
    counts = Counter()
    with open(path, encoding="utf-8") as f:
        for line in f:
            counts.update(wordcount.WORD.findall(line.lower()))
    return dict(counts)


# ---------------------------------------------------------------- environment

def environment():
    model = platform.processor() or "unknown"
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.lower().startswith("model name"):
                    model = line.split(":", 1)[1].strip()
                    break
    except OSError:
        pass
    methods = multiprocessing.get_all_start_methods()
    return {
        "cpu_model": model,
        "cpus": cpu_count(),
        "python": platform.python_version(),
        "system": f"{platform.system()} {platform.release()}",
        "start_method": "fork" if "fork" in methods else "spawn",
        "wsl": "microsoft" in platform.release().lower(),
    }


# ---------------------------------------------------------------------- tests

def run_tests():
    say("running the test suite")
    started = time.perf_counter()
    done = subprocess.run([sys.executable, "-m", "unittest", "-v"], cwd=ROOT,
                          capture_output=True, text=True)
    wall = time.perf_counter() - started
    groups = {}
    pattern = r"^(test\w+) \(tests\.\w+\.(\w+)(?:\.\w+)?\) \.\.\. (\w+)"
    for name, cls, status in re.findall(pattern, done.stderr, re.M):
        groups.setdefault(cls, []).append({"name": name, "status": status})
    ran = re.search(r"Ran (\d+) tests? in ([\d.]+)s", done.stderr)
    return {
        "ok": done.returncode == 0,
        "total": int(ran.group(1)) if ran else sum(len(v) for v in groups.values()),
        "seconds": float(ran.group(2)) if ran else round(wall, 3),
        "groups": groups,
    }


# -------------------------------------------------------------------- scaling

def scaling(tmp, size_mb, repeat, cpus):
    say(f"scaling: word count on {size_mb} MB, {repeat} run(s) per setting")
    path = os.path.join(tmp, "scaling.txt")
    text(path, size_mb, seed=42)
    expected = count_words(path)

    times = []
    for _ in range(repeat):
        start = time.perf_counter()
        count_words(path)
        times.append(time.perf_counter() - start)
    sequential = statistics.median(times)

    workers = sorted({w for w in (1, 2, 4, 8, 16, 32) if w <= max(4, cpus)} | {cpus})
    plain = Job("plain", wordcount.mapper, wordcount.reducer)
    combined = wordcount.make_job({})
    settings = [(f"{w} worker{'s' if w > 1 else ''}", combined, w, True) for w in workers]
    settings.append((f"{cpus} workers, no combiner" if cpus > 1 else "1 worker, no combiner",
                     plain, cpus, False))

    runs, serial, number = [], None, 0
    for label, job, w, has_combiner in settings:
        seconds, last = [], None
        for _ in range(repeat):
            number += 1
            start = time.perf_counter()
            result = run_job(job, [path], os.path.join(tmp, f"scale-{number}"),
                             num_workers=w, task_timeout=None)
            seconds.append(time.perf_counter() - start)
            if dict(result.items()) != expected:
                raise SystemExit(f"wrong result in '{label}'")
            last = result
        median = statistics.median(seconds)
        if w == 1 and has_combiner:
            serial = median
        runs.append({"label": label, "workers": w, "combiner": has_combiner,
                     "seconds": median, "all_seconds": seconds,
                     "map_tasks": last.counters["map_tasks"],
                     "shuffle_records": last.counters["shuffle_records"],
                     "map_output_records": last.counters["map_output_records"]})
        say(f"  {label}: {median:.2f}s")
    for run in runs:
        run["speedup"] = serial / run["seconds"] if serial else None
    return {"size_mb": size_mb, "repeat": repeat, "sequential_seconds": sequential,
            "distinct_words": len(expected), "runs": runs}


# ------------------------------------------------------- one real line, traced

def trace(tmp):
    say("tracing one real line through the pipeline")
    source = os.path.join(ROOT, "data", "os_intro.txt")
    with open(source, encoding="utf-8") as f:
        line = f.readline().rstrip("\n")
    reducers = 3
    pairs = list(wordcount.mapper((source, 0), line))
    encoded = [(storage.encode_key(k), v) for k, v in pairs]
    combined = [(storage.decode_key(k), v) for k, v in
                storage.apply_combiner(wordcount.reducer, sorted(encoded, key=lambda r: r[0]))]
    partition = {storage.decode_key(e): storage.partition_of(e, reducers) for e, _ in encoded}

    result = run_job(wordcount.make_job({}), DATA_FILES, os.path.join(tmp, "trace-out"),
                     num_workers=2, num_reducers=reducers, split_size=60)
    final = {}
    for index, part in enumerate(result.output_files):
        for key, value in storage.read_records(part):
            final[storage.decode_key(key)] = {"count": value, "reducer": index}
    for word, p in partition.items():
        if final[word]["reducer"] != p:
            raise SystemExit("partition mismatch: the page would show a wrong reducer")
    return {"file": "data/os_intro.txt", "line": line, "reducers": reducers,
            "files": [os.path.basename(p) for p in DATA_FILES],
            "map_pairs": [[k, v] for k, v in pairs],
            "combined": [[k, v] for k, v in combined],
            "words": {w: {"partition": partition[w], "count": final[w]["count"]}
                      for w in partition}}


# ----------------------------------------------------- timelines and shuffle

def timelines(tmp, size_mb):
    say("recording real runs: normal, crash, hang, error")
    path = os.path.join(tmp, "timeline.txt")
    text(path, size_mb, seed=7)
    expected = count_words(path)
    settings = {"num_workers": 3, "num_reducers": 4, "split_size": 256 * 1024,
                "task_timeout": 0.8}
    cases = [("normal", None), ("crash", Fault("crash", "map", 3)),
             ("hang", Fault("hang", "map", 4)), ("error", Fault("error", "reduce", 0))]
    runs, shuffle = {}, None
    for number, (key, fault) in enumerate(cases):
        kept = []
        result = run_job(wordcount.make_job({}), [path], os.path.join(tmp, f"tl-{key}"),
                         faults=[fault] if fault else [], keep_intermediate=(key == "normal"),
                         log=(lambda t: kept.append(t)) if key == "normal" else None, **settings)
        correct = dict(result.items()) == expected
        pids = []
        for entry in result.history:
            if entry["pid"] not in pids:
                pids.append(entry["pid"])
        runs[key] = {"fault": None if fault is None else
                     f"{fault.kind} in {fault.phase} task {fault.task_id}",
                     "correct": correct, "seconds": result.seconds,
                     "counters": result.counters, "pids": pids, "history": result.history}
        say(f"  {key}: {result.seconds:.2f}s, correct={correct}")
        if key == "normal":
            shuffle = shuffle_matrix(kept, result.counters["map_tasks"], settings["num_reducers"])
    runs["settings"] = dict(settings, input_mb=size_mb)
    return runs, shuffle


def shuffle_matrix(log_lines, map_tasks, reducers):
    """Count the records inside every intermediate file (map task x reducer)."""
    where = None
    for line in log_lines:
        found = re.search(r"intermediate files kept in (.+)$", line)
        if found:
            where = found.group(1)
    if not where:
        return None
    latest = {}
    for name in os.listdir(where):
        found = re.match(r"^map-(\d+)-a(\d+)-p(\d+)\.jsonl$", name)
        if found:
            task, attempt, part = map(int, found.groups())
            if attempt >= latest.get((task, part), (0, ""))[0]:
                latest[(task, part)] = (attempt, name)
    matrix = [[0] * reducers for _ in range(map_tasks)]
    for (task, part), (_, name) in latest.items():
        with open(os.path.join(where, name), encoding="utf-8") as f:
            matrix[task][part] = sum(1 for _ in f)
    shutil.rmtree(where, ignore_errors=True)
    return matrix


# --------------------------------------------------------------------- k-means

def kmeans_run(tmp, cpus):
    say("k-means on data/points.csv")
    path = os.path.join(ROOT, "data", "points.csv")
    with open(path, encoding="utf-8") as f:
        points = [km.parse_point(line) for line in f if line.strip()]
    centroids = km.initial_centroids(path, 3)

    def assign(cs):
        return [km.nearest(cs, p) for p in points]

    steps = [{"centroids": centroids, "shift": None, "assignment": assign(centroids)}]
    for iteration in range(1, 21):
        result = run_job(km.make_iteration_job(centroids), [path],
                         os.path.join(tmp, f"km-{iteration}"),
                         num_workers=min(2, cpus), split_size=16 * 1024)
        new = list(centroids)  # an empty cluster keeps its old centroid
        for cluster, centroid in result.items():
            new[cluster] = centroid
        shift = max(math.dist(a, b) for a, b in zip(centroids, new))
        centroids = new
        steps.append({"centroids": centroids, "shift": shift, "assignment": assign(centroids),
                      "seconds": result.seconds,
                      "map_tasks": result.counters["map_tasks"]})
        say(f"  iteration {iteration}: shift {shift:.6f}")
        if shift <= 1e-6:
            break
    return {"points": points, "steps": steps,
            "generator_centres": [[0, 0], [10, 10], [-10, 8]]}  # see scripts/generate_data.py


# ---------------------------------------------------------- Linux /proc view

def read_proc(pid):
    with open(f"/proc/{pid}/status") as f:
        fields = dict(line.split(":", 1) for line in f if ":" in line)
    with open(f"/proc/{pid}/stat") as f:
        after_name = f.read().rsplit(")", 1)[1].split()
    kinds, sockets = Counter(), []
    for fd in os.listdir(f"/proc/{pid}/fd"):
        try:
            target = os.readlink(f"/proc/{pid}/fd/{fd}")
        except OSError:
            continue
        if target.startswith("socket:"):
            kinds["socket"] += 1
            sockets.append(target)
        elif target.startswith("pipe:"):
            kinds["pipe"] += 1
        elif target.startswith("/dev/null"):
            kinds["/dev/null"] += 1
        elif target.startswith("/dev/pts"):
            kinds["terminal"] += 1
        else:
            kinds["other"] += 1
    try:
        with open(f"/proc/{pid}/wchan") as f:
            wchan = f.read().strip()
        wchan = None if wchan in ("", "0") else wchan
    except OSError:
        wchan = None
    state = fields["State"].strip()
    return {"pid": pid, "ppid": int(fields["PPid"]), "pgid": int(after_name[2]),
            "state": state.split()[0], "state_text": state.split("(")[-1].rstrip(")"),
            "threads": int(fields["Threads"]),
            "rss_kb": int(fields["VmRSS"].split()[0]) if "VmRSS" in fields else None,
            "wchan": wchan, "fds": dict(kinds), "sockets": sorted(sockets)}


def is_running(pid):
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except FileNotFoundError:
        return False


def linux_snapshot(tmp):
    if not os.path.exists("/proc/self/status"):
        return None
    say("observing the live processes with /proc")
    command = [sys.executable, "-m", "mapreduce", "run", "wordcount", "-i", *DATA_FILES,
               "-o", os.path.join(tmp, "observe-out"), "-w", "3", "--split-size", "1000000",
               "--inject", "hang:map:0:99", "--timeout", "60"]
    job = subprocess.Popen(command, cwd=ROOT, stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL, start_new_session=True,
                           preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL))
    try:
        children = []
        deadline = time.time() + 10
        while len(children) < 3 and time.time() < deadline:
            time.sleep(0.05)
            try:
                with open(f"/proc/{job.pid}/task/{job.pid}/children") as f:
                    children = [int(p) for p in f.read().split()]
            except FileNotFoundError:
                break
        time.sleep(0.6)
        master = read_proc(job.pid)
        workers = [read_proc(pid) for pid in children]
        shared = sorted(set(master["sockets"]) & set(workers[-1]["sockets"])) if workers else []
        os.killpg(job.pid, signal.SIGINT)  # exactly what Ctrl+C does
        code = job.wait(15)
        time.sleep(0.5)
        return {"master": master, "workers": workers, "shared_sockets": shared,
                "exit_code": code,
                "workers_gone": [not is_running(w["pid"]) for w in workers]}
    except Exception as error:  # an unusual /proc (container, restricted system)
        say(f"  /proc snapshot skipped: {error}")
        return None
    finally:
        if job.poll() is None:
            os.killpg(job.pid, signal.SIGKILL)
            job.wait()


# ------------------------------------------------------------------------ main

def main():
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--quick", action="store_true", help="smaller inputs, one run per setting")
    parser.add_argument("--skip-tests", action="store_true", help="do not run the unit tests")
    parser.add_argument("--size-mb", type=float, help="input size of the scaling test")
    parser.add_argument("--repeat", type=int, help="runs per setting (median is kept)")
    parser.add_argument("--out", default=os.path.join(ROOT, "web"), help="output folder")
    args = parser.parse_args()
    size_mb = args.size_mb or (3 if args.quick else 20)
    repeat = args.repeat or (1 if args.quick else 3)
    cpus = cpu_count()

    data = {"schema": 1,
            "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "mode": "quick" if args.quick else "full",
            "environment": environment()}
    with tempfile.TemporaryDirectory(prefix="mr-collect-") as tmp:
        data["tests"] = None if args.skip_tests else run_tests()
        data["trace"] = trace(tmp)
        data["runs"], data["shuffle"] = timelines(tmp, 1.5 if args.quick else 3)
        data["kmeans"] = kmeans_run(tmp, cpus)
        data["linux"] = linux_snapshot(tmp)
        data["scaling"] = scaling(tmp, size_mb, repeat, cpus)

    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "results.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)
    with open(os.path.join(args.out, "results.js"), "w", encoding="utf-8") as f:
        f.write("// Generated by scripts/collect_results.py from real runs. Do not edit by hand.\n")
        f.write("window.MR_RESULTS = " + json.dumps(data) + ";\n")
    say(f"saved {os.path.join(args.out, 'results.js')}")


if __name__ == "__main__":
    main()
