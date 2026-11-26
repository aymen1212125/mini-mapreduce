"""For each word, list the files that contain it (the base of a search engine)."""

import os
import re

from mapreduce import Job

WORD = re.compile(r"\w+")


def mapper(key, line):
    path, _offset = key
    name = os.path.basename(path)
    for word in set(WORD.findall(line.lower())):
        yield word, name


def combiner(word, names):
    for name in sorted(set(names)):
        yield word, name


def reducer(word, names):
    yield word, sorted(set(names))


def make_job(params):
    return Job("inverted_index", mapper, reducer, combiner=combiner)
