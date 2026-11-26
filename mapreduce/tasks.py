"""The work done inside a worker: one map task or one reduce task."""

import os
from dataclasses import dataclass

from . import storage
from .splitter import Split, read_split


@dataclass(frozen=True)
class MapTask:
    task_id: int
    split: Split
    num_reducers: int
    work_dir: str
    buffer_records: int
    phase: str = "map"


@dataclass(frozen=True)
class ReduceTask:
    task_id: int
    input_paths: tuple  # one sorted file per map task
    work_dir: str
    phase: str = "reduce"


def run_map_task(job, task, attempt):
    """Read a split, run the mapper, and write one sorted file per reducer.

    Pairs are kept in a bounded memory buffer. When it is full it is sorted
    and written to disk (a "spill"). At the end the spills are merged.
    Returns ({partition: path}, counters).
    """
    prefix = os.path.join(task.work_dir, f"map-{task.task_id:05d}-a{attempt}")
    buffers = [[] for _ in range(task.num_reducers)]
    spills = [[] for _ in range(task.num_reducers)]
    counters = {"map_input_lines": 0, "map_output_records": 0,
                "spills": 0, "shuffle_records": 0, "shuffle_bytes": 0}
    buffered = 0

    def spill():
        number = counters["spills"]
        for partition, records in enumerate(buffers):
            if not records:
                continue
            records.sort(key=lambda r: r[0])
            stream = records
            if job.combiner:
                stream = storage.apply_combiner(job.combiner, records)
            path = f"{prefix}-spill{number}-p{partition}"
            storage.write_records(path, stream)
            spills[partition].append(path)
            records.clear()
        counters["spills"] += 1

    for offset, line in read_split(task.split):
        counters["map_input_lines"] += 1
        for key, value in job.mapper((task.split.path, offset), line):
            encoded = storage.encode_key(key)
            buffers[storage.partition_of(encoded, task.num_reducers)].append((encoded, value))
            counters["map_output_records"] += 1
            buffered += 1
            if buffered >= task.buffer_records:
                spill()
                buffered = 0
    if buffered:
        spill()

    outputs = {}
    for partition in range(task.num_reducers):
        merged = storage.merge_sorted_files(spills[partition], f"{prefix}-p{partition}")
        if job.combiner and len(spills[partition]) > 1:
            merged = storage.apply_combiner(job.combiner, merged)
        path = f"{prefix}-p{partition}.jsonl"
        counters["shuffle_records"] += storage.write_records(path, merged)
        counters["shuffle_bytes"] += os.path.getsize(path)
        outputs[partition] = path
        for spill_path in spills[partition]:
            os.remove(spill_path)
    return outputs, counters


def run_reduce_task(job, task, attempt):
    """Merge the sorted map outputs of one partition and run the reducer.

    The result goes to a file private to this attempt. Only the master
    publishes it into the output directory. Returns (path, counters).
    """
    prefix = os.path.join(task.work_dir, f"reduce-{task.task_id:05d}-a{attempt}")
    path = f"{prefix}.jsonl"
    counters = {"reduce_input_groups": 0, "reduce_output_records": 0}

    def results():
        merged = storage.merge_sorted_files(task.input_paths, prefix)
        for encoded_key, values in storage.group_by_key(merged):
            counters["reduce_input_groups"] += 1
            for key, value in job.reducer(storage.decode_key(encoded_key), values):
                yield storage.encode_key(key), value

    counters["reduce_output_records"] = storage.write_records(path, results())
    return path, counters
