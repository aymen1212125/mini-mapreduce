"""Description of a MapReduce job (what to compute, not how to run it)."""

from dataclasses import dataclass
from typing import Callable, Iterable, Iterator, Optional, Tuple

Pair = Tuple[object, object]
# mapper((file_path, byte_offset), line) -> pairs
Mapper = Callable[[tuple, str], Iterable[Pair]]
# reducer(key, iterator_of_values) -> pairs
Reducer = Callable[[object, Iterator], Iterable[Pair]]


@dataclass
class Job:
    """User-defined functions of a job.

    Functions must be defined at module level (or be functools.partial of such
    functions) so that they can also be sent to workers started with "spawn".

    Keys and values must be JSON-serialisable. Tuples come back as tuples when
    used in keys, but as lists when used inside values.

    A combiner is optional. It runs on the map side to shrink the intermediate
    data, so it must be safe to apply zero, one or many times: it must emit
    pairs with the same key and the same value type that it receives.
    """

    name: str
    mapper: Mapper
    reducer: Reducer
    combiner: Optional[Reducer] = None
