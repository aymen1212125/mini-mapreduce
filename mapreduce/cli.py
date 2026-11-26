"""Command line interface: python -m mapreduce run <job> -i FILES -o DIR"""

import argparse
import importlib
import os
import sys

from .faults import Fault
from .master import JobFailed, run_job


def load_job(module_name, params):
    """Import `module_name` and call its make_job(params)."""
    if "." not in module_name:
        module_name = f"examples.{module_name}"
    sys.path.insert(0, os.getcwd())
    module = importlib.import_module(module_name)
    if not hasattr(module, "make_job"):
        raise ValueError(f"module {module_name} has no make_job(params) function")
    return module.make_job(params)


def parse_params(items):
    params = {}
    for item in items:
        name, separator, value = item.partition("=")
        if not separator:
            raise ValueError(f"bad parameter '{item}', expected name=value")
        params[name] = value
    return params


def build_parser():
    parser = argparse.ArgumentParser(prog="mapreduce", description="Local mini MapReduce")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run a job")
    run.add_argument("job", help="example name (wordcount) or module name")
    run.add_argument("-i", "--input", nargs="+", required=True, help="input files")
    run.add_argument("-o", "--output", required=True, help="empty output directory")
    run.add_argument("-w", "--workers", type=int, help="worker processes")
    run.add_argument("-r", "--reducers", type=int, default=4, help="reduce tasks")
    run.add_argument("--split-size", type=int, default=1 << 20, help="bytes per map task")
    run.add_argument("--buffer-records", type=int, default=100_000,
                     help="pairs kept in memory before a spill")
    run.add_argument("--max-attempts", type=int, default=3)
    run.add_argument("--timeout", type=float, default=60.0, help="seconds per attempt")
    run.add_argument("--start-method", choices=["fork", "spawn", "forkserver"])
    run.add_argument("-p", "--param", action="append", default=[], metavar="NAME=VALUE",
                     help="parameter of the job (repeatable)")
    run.add_argument("--inject", action="append", default=[],
                     metavar="KIND:PHASE:TASK[:N]", help="inject a fault (repeatable)")
    run.add_argument("--keep-intermediate", action="store_true")
    run.add_argument("-v", "--verbose", action="store_true", help="show every attempt")
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    log = (lambda text: print(f"[master] {text}", file=sys.stderr, flush=True)) \
        if args.verbose else None
    try:
        job = load_job(args.job, parse_params(args.param))
        result = run_job(
            job, args.input, args.output, num_workers=args.workers,
            num_reducers=args.reducers, split_size=args.split_size,
            buffer_records=args.buffer_records, max_attempts=args.max_attempts,
            task_timeout=args.timeout, faults=[Fault.parse(t) for t in args.inject],
            keep_intermediate=args.keep_intermediate,
            start_method=args.start_method, log=log)
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130
    except (JobFailed, OSError, ValueError, ImportError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    print(f"job '{job.name}' finished in {result.seconds:.2f}s")
    for name in sorted(result.counters):
        print(f"  {name:<24}{result.counters[name]}")
    print(f"output: {args.output}")
    return 0
