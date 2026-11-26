"""Count how many times each word appears."""

import re

from mapreduce import Job

WORD = re.compile(r"\w+")


def mapper(key, line):
    for word in WORD.findall(line.lower()):
        yield word, 1


def reducer(word, counts):
    yield word, sum(counts)


def make_job(params):
    # Addition is associative and commutative: the reducer is a valid combiner.
    return Job("wordcount", mapper, reducer, combiner=reducer)
