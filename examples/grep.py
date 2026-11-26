"""Find the lines that match a regular expression: -p pattern=REGEX"""

import os
import re
from functools import partial

from mapreduce import Job


def mapper(pattern, key, line):
    path, offset = key
    if re.search(pattern, line):
        yield (os.path.basename(path), offset), line


def reducer(key, lines):
    for line in lines:
        yield key, line


def make_job(params):
    if "pattern" not in params:
        raise ValueError("grep needs -p pattern=REGEX")
    re.compile(params["pattern"])
    return Job("grep", partial(mapper, params["pattern"]), reducer)
