"""Main loop of a worker process."""

import multiprocessing
import signal
import traceback

from . import faults as fault_module
from .tasks import run_map_task, run_reduce_task

STOP = None  # message that asks a worker to exit


def worker_main(conn, job, faults):
    """Receive tasks from the master through `conn` and send back results.

    Messages worker -> master:
        ("done",  phase, task_id, attempt, output, counters)
        ("error", phase, task_id, attempt, traceback_text)
    """
    # Ctrl+C is sent to the whole process group. Only the master handles it,
    # then it stops the workers itself.
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    parent = multiprocessing.parent_process()
    try:
        while True:
            # With "fork", sibling workers inherit copies of pipe descriptors,
            # so we cannot rely on end-of-file to learn that the master died.
            while not conn.poll(0.2):
                if parent is not None and not parent.is_alive():
                    return  # do not stay behind as an orphan process
            message = conn.recv()
            if message is STOP:
                return
            task, attempt = message
            try:
                run = run_map_task if task.phase == "map" else run_reduce_task
                output, counters = run(job, task, attempt)
                fault_module.trigger(faults, task.phase, task.task_id, attempt)
            except Exception:
                conn.send(("error", task.phase, task.task_id, attempt, traceback.format_exc()))
            else:
                conn.send(("done", task.phase, task.task_id, attempt, output, counters))
    except (EOFError, BrokenPipeError, ConnectionResetError):
        return
    finally:
        conn.close()
