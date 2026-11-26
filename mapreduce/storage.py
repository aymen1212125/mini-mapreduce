"""Intermediate data on disk: encoding, partitioning, sorted files, merging.

A record file contains one JSON array [key, value] per line, sorted by the
encoded key. In memory a record is the tuple (encoded_key, value).
"""

import heapq
import json
import os
import zlib
from contextlib import contextmanager
from itertools import groupby
from json.encoder import encode_basestring
from operator import itemgetter

MERGE_FAN_IN = 64  # maximum number of files merged (open) at the same time


def encode_key(key):
    """Canonical text form of a key: equal keys give equal strings."""
    if type(key) is str:  # fast path for the most common type, same result
        return encode_basestring(key)
    return json.dumps(key, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _to_hashable(obj):
    if isinstance(obj, list):
        return tuple(_to_hashable(item) for item in obj)
    return obj


def decode_key(text):
    return _to_hashable(json.loads(text))


def partition_of(encoded_key, num_partitions):
    """Choose the reducer of a key.

    Python's hash() of a string changes from one interpreter to another
    (hash randomisation), so two workers could disagree. CRC32 is stable.
    """
    return zlib.crc32(encoded_key.encode("utf-8")) % num_partitions


@contextmanager
def atomic_write(path):
    """Write a file so that readers see either nothing or the complete file.

    Data goes to a temporary file, is flushed to disk with fsync(), then the
    file is renamed. rename() is atomic inside one file system.
    """
    tmp = f"{path}.tmp-{os.getpid()}"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            yield f
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def format_record(encoded_key, value):
    # JSON escapes newlines and tabs, so one record is always one line.
    return f"[{encoded_key},{json.dumps(value, ensure_ascii=False)}]\n"


def write_records(path, records):
    """Write (encoded_key, value) records. Returns how many were written."""
    count = 0
    with atomic_write(path) as f:
        for encoded_key, value in records:
            f.write(format_record(encoded_key, value))
            count += 1
    return count


def read_records(path):
    with open(path, "r", encoding="utf-8", newline="\n") as f:
        for line in f:
            key, value = json.loads(line)
            yield encode_key(key), value


def group_by_key(sorted_records):
    """Yield (encoded_key, values_iterator) from records sorted by key."""
    for encoded_key, group in groupby(sorted_records, key=itemgetter(0)):
        yield encoded_key, (value for _, value in group)


def apply_combiner(combiner, sorted_records):
    for encoded_key, values in group_by_key(sorted_records):
        for key, value in combiner(decode_key(encoded_key), values):
            new_key = encode_key(key)
            if new_key != encoded_key:
                raise ValueError("a combiner must not change the key")
            yield new_key, value


def _merge(paths):
    return heapq.merge(*(read_records(p) for p in paths), key=itemgetter(0))


def merge_sorted_files(paths, scratch_prefix, fan_in=MERGE_FAN_IN):
    """Merge many sorted files into one sorted stream (external merge sort).

    A process can only open a limited number of files (see `ulimit -n`), so
    when there are more than `fan_in` files they are merged in several passes.
    """
    if fan_in < 2:
        raise ValueError("fan_in must be at least 2")
    paths = list(paths)
    created = []
    try:
        pass_number = 0
        while len(paths) > fan_in:
            next_paths = []
            for i in range(0, len(paths), fan_in):
                target = f"{scratch_prefix}-merge{pass_number}-{i}"
                write_records(target, _merge(paths[i:i + fan_in]))
                created.append(target)
                next_paths.append(target)
            paths = next_paths
            pass_number += 1
        yield from _merge(paths)
    finally:
        for path in created:
            if os.path.exists(path):
                os.remove(path)
