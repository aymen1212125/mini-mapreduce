"""K-means clustering (unsupervised machine learning) on top of MapReduce.

Each iteration is one job:
  map    : assign each point to its nearest centroid
  combine: add up the points of a cluster locally
  reduce : average them to get the new centroid

Run:  python -m examples.kmeans data/points.csv -k 3
"""

import argparse
import math
import os
import shutil
import sys
import tempfile
from functools import partial

from mapreduce import Job, run_job


def parse_point(line):
    return [float(x) for x in line.split(",")]


def nearest(centroids, point):
    return min(range(len(centroids)), key=lambda i: math.dist(point, centroids[i]))


def mapper(centroids, key, line):
    if line.strip():
        point = parse_point(line)
        # value = [sum of coordinates, number of points]
        yield nearest(centroids, point), [point, 1]


def combiner(cluster, values):
    total, count = None, 0
    for point_sum, n in values:
        total = point_sum if total is None else [a + b for a, b in zip(total, point_sum)]
        count += n
    yield cluster, [total, count]


def reducer(cluster, values):
    for _, (total, count) in combiner(cluster, values):
        yield cluster, [x / count for x in total]


def make_iteration_job(centroids):
    return Job("kmeans", partial(mapper, centroids), reducer, combiner=combiner)


def initial_centroids(path, k):
    """Farthest-point initialisation: deterministic and well spread."""
    with open(path, encoding="utf-8") as f:
        points = [parse_point(line) for line in f if line.strip()]
    if not 1 <= k <= len(points):
        raise ValueError("k must be between 1 and the number of points")
    chosen = [points[0]]
    while len(chosen) < k:
        chosen.append(max(points, key=lambda p: min(math.dist(p, c) for c in chosen)))
    return chosen


def kmeans(path, k, max_iterations=20, tolerance=1e-6, **options):
    """Return (centroids, number_of_iterations)."""
    centroids = initial_centroids(path, k)
    base = tempfile.mkdtemp(prefix="kmeans-")
    try:
        for iteration in range(1, max_iterations + 1):
            result = run_job(make_iteration_job(centroids), [path],
                             os.path.join(base, f"iter-{iteration}"), **options)
            new = list(centroids)  # an empty cluster keeps its old centroid
            for cluster, centroid in result.items():
                new[cluster] = centroid
            shift = max(math.dist(a, b) for a, b in zip(centroids, new))
            centroids = new
            if shift <= tolerance:
                break
        return centroids, iteration
    finally:
        shutil.rmtree(base, ignore_errors=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description="K-means on mini MapReduce")
    parser.add_argument("input", help="CSV file, one point per line")
    parser.add_argument("-k", type=int, default=3)
    parser.add_argument("-w", "--workers", type=int)
    parser.add_argument("--iterations", type=int, default=20)
    args = parser.parse_args(argv)
    # Import by module name so that the functions can be sent to any worker.
    from examples.kmeans import kmeans as run
    centroids, iterations = run(args.input, args.k, args.iterations,
                                num_workers=args.workers, split_size=16 * 1024)
    print(f"finished after {iterations} iterations")
    for i, centroid in enumerate(sorted(centroids)):
        print(f"  centroid {i}: " + ", ".join(f"{x:.3f}" for x in centroid))
    return 0


if __name__ == "__main__":
    sys.exit(main())
