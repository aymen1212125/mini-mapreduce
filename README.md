# Mini-framework MapReduce local

A small MapReduce framework that runs on **one machine**, written in Python
with the standard library only. Project for the Advanced Operating Systems course.

It shows operating system mechanisms in action: processes, inter-process
communication, scheduling, signals, failure detection, atomic file operations
and external sorting.

## Features

- A master and several worker **processes**, connected by pipes
- Dynamic scheduling: an idle worker receives the next task
- Map, optional combiner, hash partitioning, sort, reduce
- Bounded record buffer with **spills to disk** and multi-pass merge
- **Fault tolerance** for crashed workers, hung tasks and exceptions
- Results published by the master only, with atomic renames
- No orphan workers when the master is interrupted or killed
- Examples: word count, inverted index, grep, **K-means clustering**

## Requirements

Python 3 on Linux or WSL (tests run here with Python 3.12 and 3.13).
Nothing to install.

## Quick start

```bash
git clone https://github.com/aymen1212125/mini-mapreduce.git
cd mini-mapreduce
python3 -m mapreduce run wordcount -i data/*.txt -o out -w 2 -r 2 -v
cat out/part-*.jsonl
```

The output directory must be empty or not exist (`rm -rf out` before a new run).

## Results interface

`web/index.html` is a page that shows what the framework really did: one line traced
through the pipeline, the master and worker processes seen through `/proc`, the shuffle
files, a replayable timeline of crash, hang and error recovery, scaling measurements,
K-means iterations and the test results. Nothing in it is simulated. All the numbers come
from `scripts/collect_results.py`, which runs the real framework and records the output.

```bash
python3 scripts/collect_results.py          # about 1 minute, rewrites web/results.js
python3 -m http.server -d web               # then open http://localhost:8000
```

The committed results were recorded on the machine named at the top of the page. Run the
first command on your own computer to see your own CPU. Use `--quick` for a fast, smaller run.

## All commands, in order

```bash
python3 -m unittest -v                  # 1. tests
bash scripts/demo.sh                    # 2. guided demonstration
bash scripts/observe.sh                 # 3. observe processes with ps and /proc
python3 benchmarks/benchmark.py         # 4. performance measurements
```

## Examples

```bash
python3 -m mapreduce run inverted_index -i data/*.txt -o out-index
python3 -m mapreduce run grep -p pattern=kernel -i data/*.txt -o out-grep
python3 -m examples.kmeans data/points.csv -k 3

# simulate a failure: kill the worker that runs map task 0
python3 -m mapreduce run wordcount -i data/*.txt -o out-crash --inject crash:map:0 -v
```

## Write your own job

Create `examples/line_length.py`:

```python
from mapreduce import Job

def mapper(key, line):            # key = (file path, byte offset)
    yield len(line), 1

def reducer(length, counts):
    yield length, sum(counts)

def make_job(params):
    return Job("line_length", mapper, reducer, combiner=reducer)
```

Then run `python3 -m mapreduce run line_length -i data/*.txt -o out-len`.

## Main options

| option | meaning | default |
|---|---|---|
| `-w` | number of worker processes | CPU count |
| `-r` | number of reduce tasks (output files) | 4 |
| `--split-size` | bytes of input per map task | 1048576 |
| `--buffer-records` | pairs kept in memory before a spill | 100000 |
| `--max-attempts` | attempts per task before the job fails | 3 |
| `--timeout` | seconds before an attempt is considered stuck | 60 |
| `--inject kind:phase:task[:n]` | simulate `crash`, `hang` or `error` | none |
| `--start-method` | `fork`, `spawn` or `forkserver` | fork if available |
| `--keep-intermediate` | keep intermediate files to inspect them | off |
| `-v` | show every task attempt | off |

## Layout

```
mapreduce/   the framework
examples/    jobs that use it
tests/       automated tests
benchmarks/  performance measurements
scripts/     demo, process observation, data generation
data/        small input files
docs/        plan, architecture, OS concepts, report
```

## Documentation

- [Project plan](docs/PLAN.md)
- [Architecture](docs/ARCHITECTURE.md)
- [OS concepts explained](docs/OS_CONCEPTS.md): start here if processes are new to you
- [Report](docs/REPORT.md)
