from __future__ import annotations

import os
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import pytest

TESTDATA = Path(__file__).absolute().parent / 'testdata'


def skip_if_no_data() -> None:
    if 'CI' in os.environ and not TESTDATA.exists():
        pytest.skip('test only works on @karlicoss private data for now')


@dataclass
class Res:
    pruned: list[Path]
    remaining: list[Path]


def actions(*, paths: list[Path], Normaliser, threads: int | None = None) -> Res:
    from bleanser.core.common import Keep, Prune
    from bleanser.core.processor import compute_instructions

    instructions = list(compute_instructions(paths, Normaliser=Normaliser, threads=threads))
    pruned = []
    remaining = []
    for i in instructions:
        if isinstance(i, Prune):
            pruned.append(i.path)
        elif isinstance(i, Keep):
            remaining.append(i.path)
        else:
            raise TypeError(type(i))
    return Res(pruned=pruned, remaining=remaining)


@dataclass
class Res2:
    pruned: list[str]
    remaining: list[str]


def actions2(*, path: Path, rglob: str, Normaliser, threads: int | None = None) -> Res2:
    from bleanser.core.cli import _get_paths

    pp = str(path) + os.sep + rglob
    paths = _get_paths(path=pp, glob=True, from_=None, to=None)
    res = actions(paths=paths, Normaliser=Normaliser, threads=threads)
    pruned = res.pruned
    remaining = res.remaining
    return Res2(
        pruned   =[str(c.relative_to(path)) for c in pruned   ],
        remaining=[str(c.relative_to(path)) for c in remaining],
    )  # fmt: skip


def retained_memory(*, paths: Sequence[Path], Normaliser, base_tmp_dir: Path) -> int:
    """
    Returns how many bytes (as seen by tracemalloc) are still allocated while normalised contexts for all paths are open.

    This mimics the way processor uses normalisers: a context stays open for as long as its normalised file is needed, and that can be long.
    """
    import gc
    import tracemalloc
    from contextlib import ExitStack

    with ExitStack() as stack:
        tracemalloc.start()
        stack.callback(tracemalloc.stop)
        (before, _peak) = tracemalloc.get_traced_memory()
        for path in paths:
            normaliser = Normaliser(original=path, base_tmp_dir=base_tmp_dir)
            stack.enter_context(normaliser.do_normalise())
        gc.collect()
        (after, _peak) = tracemalloc.get_traced_memory()
        return after - before


def open_fds() -> int:
    """
    Returns the number of file descriptors open in the current process.
    """
    # /dev/fd lists descriptors of the calling process, both on Linux and macOS
    return len(list(Path('/dev/fd').iterdir()))


def check_open_fds[T](items: Iterable[T], *, slack: int = 10) -> Iterator[T]:
    """
    Yields the items, checking before each one that the process hasn't accumulated open file descriptors since the start.

    Meant for lazy results of the processor, so the check runs while inputs are still being processed.
    """
    before = open_fds()
    for item in items:
        fds = open_fds()
        assert fds - before <= slack, (before, fds)
        yield item


@contextmanager
def hack_attribute(Normaliser, key, value):
    prev = getattr(Normaliser, key)
    try:
        # TODO meh.. maybe instead instantiate an instance instead of class?
        setattr(Normaliser, key, value)
        yield
    finally:
        setattr(Normaliser, key, prev)
