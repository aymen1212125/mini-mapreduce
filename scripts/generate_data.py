#!/usr/bin/env python3
"""Create input data. A fixed seed makes the files reproducible."""

import argparse
import random

WORDS = ("process thread memory kernel scheduler pipe signal file system page "
         "cache lock semaphore deadlock fork exec socket inode buffer disk "
         "model data training cluster vector gradient tensor").split()


def text(path, size_mb, seed):
    rng = random.Random(seed)
    target, written = int(size_mb * 1024 * 1024), 0
    weights = [1 / (rank + 1) for rank in range(len(WORDS))]  # Zipf-like
    with open(path, "w", encoding="utf-8") as f:
        while written < target:
            line = " ".join(rng.choices(WORDS, weights, k=rng.randint(5, 15))) + "\n"
            f.write(line)
            written += len(line)


def points(path, count, seed):
    rng = random.Random(seed)
    centers = [(0, 0), (10, 10), (-10, 8)]
    with open(path, "w", encoding="utf-8") as f:
        for i in range(count):
            x, y = centers[i % 3]
            f.write(f"{rng.gauss(x, 1.5):.4f},{rng.gauss(y, 1.5):.4f}\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("kind", choices=["text", "points"])
    parser.add_argument("path")
    parser.add_argument("--size-mb", type=float, default=5)
    parser.add_argument("--count", type=int, default=3000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    if args.kind == "text":
        text(args.path, args.size_mb, args.seed)
    else:
        points(args.path, args.count, args.seed)
