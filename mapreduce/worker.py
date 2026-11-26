"""Main loop of a worker process."""

import multiprocessing
import os
import signal
import threading
import traceback

from . import faults as fault_module
from .tasks import run_map_task, run_reduce_task

STOP = None  # message that asks a worker to exit


def _exit_when_master_dies():
    """Never stay behind as an orphan process.

    With "fork", sibling workers inherit copies of pipe descriptors, so we
    cannot rely on end-of-file to learn that the master died. A thread waits
    for the parent instead. It works even while a task is running or stuck.
    """
    parent = multiprocessing.parent_process()
    if parent is None:
        return

    def watch():
        parent.join()
        os._exit(1)

    threading.Thread(target=watch, daemon=True).start()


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
    _exit_when_master_dies()
    try:
        while True:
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
