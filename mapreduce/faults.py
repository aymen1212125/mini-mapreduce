"""Fault injection: make a chosen attempt fail, to test fault tolerance."""

import os
import signal
import time
from dataclasses import dataclass

KINDS = ("crash", "hang", "error")


@dataclass(frozen=True)
class Fault:
    kind: str          # "crash", "hang" or "error"
    phase: str         # "map" or "reduce"
    task_id: int
    attempts: int = 1  # the first `attempts` attempts of the task fail

    def __post_init__(self):
        if self.kind not in KINDS:
            raise ValueError(f"unknown fault kind: {self.kind}")
        if self.phase not in ("map", "reduce"):
            raise ValueError(f"unknown phase: {self.phase}")

    @classmethod
    def parse(cls, text):
        """Parse "kind:phase:task[:attempts]", e.g. "crash:map:0"."""
        parts = text.split(":")
        if len(parts) not in (3, 4):
            raise ValueError(f"bad fault '{text}', expected kind:phase:task[:attempts]")
        return cls(parts[0], parts[1], *(int(p) for p in parts[2:]))


def trigger(faults, phase, task_id, attempt):
    """Called in the worker just before it reports the result of a task."""
    for fault in faults:
        if fault.phase == phase and fault.task_id == task_id and attempt <= fault.attempts:
            if fault.kind == "crash":
                os.kill(os.getpid(), signal.SIGKILL)  # no cleanup at all
            if fault.kind == "hang":
                time.sleep(3600)
            raise RuntimeError(f"injected error in {phase} task {task_id}")
