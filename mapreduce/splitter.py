"""Cut input files into splits. Each split becomes one map task."""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Split:
    path: str
    start: int
    end: int  # exclusive


def make_splits(paths, split_size):
    """Cut every file into byte ranges of at most `split_size` bytes.

    Only the file size is read here (stat), never the content.
    """
    if split_size <= 0:
        raise ValueError("split_size must be positive")
    splits = []
    for path in paths:
        if not os.path.isfile(path):
            raise FileNotFoundError(f"input file not found: {path}")
        size = os.path.getsize(path)
        for start in range(0, size, split_size):
            splits.append(Split(os.path.abspath(path), start, min(start + split_size, size)))
    return splits


def read_split(split):
    """Yield (byte_offset, line) for every line that STARTS inside the split.

    A byte range can begin or end in the middle of a line. The rule "a line
    belongs to the split where it starts" gives every line to exactly one task.
    """
    with open(split.path, "rb") as f:
        if split.start > 0:
            # Look at the byte before the range: if it is not a newline we are
            # inside a line owned by the previous split, so we skip its rest.
            f.seek(split.start - 1)
            f.readline()
        while True:
            offset = f.tell()
            if offset >= split.end:
                break
            raw = f.readline()
            if not raw:
                break
            yield offset, raw.decode("utf-8", errors="replace").rstrip("\r\n")
