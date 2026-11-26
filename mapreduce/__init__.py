"""Mini-framework MapReduce that runs on a single machine."""

from .faults import Fault
from .job import Job
from .master import JobFailed, JobResult, run_job

__all__ = ["Fault", "Job", "JobFailed", "JobResult", "run_job"]
