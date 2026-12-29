"""
Edge cases of the grouping loop in bleanser.core.processor: unusual normalised files, a broken normaliser, invalid settings.

Expected keep/prune decisions come from model_keep, the reference model in processor_properties.py.
The property test over there only produces tidy normalised files: sorted, without duplicates, every line terminated.
"""

from __future__ import annotations

import subprocess
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from hypothesis import example, given, settings
from hypothesis import strategies as st

from ..common import Instruction, Keep
from ..processor import BaseNormaliser, compute_instructions
from .processor_properties import export_histories, model_keep
from .processor_property_checks import Snapshot, assert_instruction_safety

_TWOWAY_EXACT     = pytest.param(False, False, id='twoway-exact')  # fmt: skip
_TWOWAY_DOMINATED = pytest.param(False, True , id='twoway-dominated')  # fmt: skip
_MULTIWAY         = pytest.param(True , True , id='multiway')  # fmt: skip


_HEADER = b'#header\n'  # start of every input file, so inputs are never empty (BaseNormaliser asserts size > 0)


def _check_matches_model(contents: list[str], *, multiway: bool, prune_dominated: bool) -> None:
    """
    contents: what the normaliser writes for each input, passed to the processor as is
    """

    class TestNormaliser(BaseNormaliser):
        MULTIWAY = multiway
        PRUNE_DOMINATED = prune_dominated

        @contextmanager
        def normalise(self, *, path: Path) -> Generator[Path]:
            normalised = self.tmp_dir / 'normalised'
            normalised.write_bytes(path.read_bytes().removeprefix(_HEADER))
            yield normalised

    # splitlines treats the end of a file the same way as sort does:
    #   '' has no lines, '\n' is a single empty line, and 'a' is the same as 'a\n'.
    snapshots: list[Snapshot] = [frozenset(content.splitlines()) for content in contents]
    expected = model_keep(snapshots, multiway=multiway, prune_dominated=prune_dominated)

    # NOTE: can't use tmp_path fixture since hypothesis reuses them across samples
    with TemporaryDirectory() as td:
        paths = [Path(td) / f'{i:04}.txt' for i in range(len(contents))]
        for path, content in zip(paths, contents, strict=True):
            path.write_bytes(_HEADER + content.encode())
        instructions = list(compute_instructions(paths, Normaliser=TestNormaliser, threads=None))

    assert [isinstance(instruction, Keep) for instruction in instructions] == expected
    assert_instruction_safety(snapshots=snapshots, paths=paths, instructions=instructions)


@st.composite
def _untidy_files(draw: st.DrawFn) -> list[str]:
    """
    Same histories as in processor_properties.py, but with shuffled and repeated lines, and sometimes no newline in the end
    """
    contents = []
    for snapshot in draw(export_histories()):
        if isinstance(snapshot, Exception):
            # Without a normalised file there is nothing to make untidy.
            # The first snapshot is never an error, so there is always at least one file.
            continue
        atoms = sorted(snapshot)
        repeated = draw(st.lists(st.sampled_from(atoms), max_size=3)) if len(atoms) > 0 else []
        lines = draw(st.permutations(atoms + repeated))
        # One of the atoms stands for an empty line.
        content = ''.join('\n' if line == 'f' else f'{line}\n' for line in lines)
        if draw(st.booleans()):
            # If the last line is empty, this removes the line itself, so the file might become a different set of lines.
            # That's fine, since the model gets its sets from the final contents.
            content = content.removesuffix('\n')
        contents.append(content)
    return contents


@pytest.mark.parametrize(('multiway', 'prune_dominated'), [_TWOWAY_EXACT, _TWOWAY_DOMINATED, _MULTIWAY])
@given(contents=_untidy_files())
# same set of lines every time, so the middle ones are pruned in all modes
@example(contents=['a\nb\n', 'b\na\n', 'b\na\nb\n', 'a\nb'])
@example(contents=['a\n', 'a', 'a\n'])
@example(contents=['\n', '\n\n', '\n'])
# each one contains the previous one
@example(contents=['b', 'b\na', 'c\nb\na', 'a\nd\nc\nb'])
# the middle one is only covered by both of its neighbours together
@example(contents=['b\na', 'c\nb', 'd\nc'])
# an empty line is still a line: the middle one has it, its neighbours don't
@example(contents=['', '\n', ''])
@example(contents=['a', 'a\n\n', 'a\n'])
# derandomize to have the same examples in every run: the cases above already cover what we know can go wrong
@settings(max_examples=25, deadline=None, database=None, derandomize=True)
def test_untidy_files_match_model(*, multiway: bool, prune_dominated: bool, contents: list[str]) -> None:
    """
    Normalised files are compared as sets of lines, even if the normaliser didn't sort them or remove duplicates
    """
    _check_matches_model(contents, multiway=multiway, prune_dominated=prune_dominated)


_ADD_NUL = str.maketrans({atom: f'\0{atom}' for atom in 'abcdef'})


@pytest.mark.parametrize(
    ('multiway', 'prune_dominated'),
    [
        _TWOWAY_EXACT,
        # _TWOWAY_DOMINATED is left out on purpose, since it doesn't match the model here.
        # This mode relies on diff to tell whether one file contains the other, and diff doesn't compare files with NUL bytes line by line.
        # So an input is only pruned if it's identical to the next one: safe, but not something worth pinning in a test.
        _MULTIWAY,
    ],
)
@given(contents=_untidy_files().map(lambda contents: [content.translate(_ADD_NUL) for content in contents]))
# each one contains the previous one, so the middle one is pruned in multiway mode
@example(contents=['\0x\n', '\0x\n\0y\n', '\0x\n\0y\n\0z\n'])
# the middle one isn't contained in the last one, but it's covered by its neighbours together, so it's pruned in multiway mode
@example(contents=['\0w\n\0x\n', '\0x\n\0y\n', '\0y\n\0z\n'])
# same, but \0y is lost without the middle one, so it's kept
@example(contents=['\0w\n\0x\n', '\0x\n\0y\n', '\0x\n\0z\n'])
# identical, so the middle one is pruned in both modes
@example(contents=['\0x\n', '\0x\n', '\0x\n'])
@settings(max_examples=25, deadline=None, database=None, derandomize=True)
def test_nul_bytes_match_model(*, multiway: bool, prune_dominated: bool, contents: list[str]) -> None:
    """
    NUL bytes in normalised files don't prevent pruning
    """
    _check_matches_model(contents, multiway=multiway, prune_dominated=prune_dominated)


@pytest.mark.parametrize('broken', [0, 2, 4])
@pytest.mark.parametrize(('multiway', 'prune_dominated'), [_TWOWAY_EXACT, _TWOWAY_DOMINATED, _MULTIWAY])
def test_missing_normalised_file(*, tmp_path: Path, multiway: bool, prune_dominated: bool, broken: int) -> None:
    """
    A normaliser that yields a path which doesn't exist has a bug, so it should abort the whole run.

    This is different from an exception inside normalise: that one is expected for corrupt inputs, so such an input is kept and the run goes on.
    """
    paths = []
    for i in range(5):
        path = tmp_path / f'{i}.txt'
        path.write_text(f'{i}\n')
        paths.append(path)

    class TestNormaliser(BaseNormaliser):
        MULTIWAY = multiway
        PRUNE_DOMINATED = prune_dominated

        @contextmanager
        def normalise(self, *, path: Path) -> Generator[Path]:
            yield self.tmp_dir / 'never-written' if path == paths[broken] else path

    instructions: list[Instruction] = []
    # The type depends on what happens to touch the file first: a sort subprocess, or python code.
    # NOTE: only checking this without a process pool, since with it a failure to clean up after the workers might replace the original exception.
    with pytest.raises((subprocess.CalledProcessError, FileNotFoundError), match='never-written'):
        # if this raises, the list still has everything that was emitted before that
        instructions.extend(compute_instructions(paths, Normaliser=TestNormaliser, threads=None))

    # Earlier inputs might have been processed by then, but there should be no decision about the broken one.
    assert {instruction.path for instruction in instructions} <= set(paths[:broken])


def test_multiway_without_prune_dominated(tmp_path: Path) -> None:
    """
    This combination of settings doesn't make sense, so it should be rejected instead of falling back to some other mode
    """

    class TestNormaliser(BaseNormaliser):
        MULTIWAY = True
        PRUNE_DOMINATED = False

    # Need at least two inputs that normalise fine, since the settings are only guaranteed to be checked once there is something to compare.
    paths = [tmp_path / '0.txt', tmp_path / '1.txt']
    for path in paths:
        path.write_text('a\n')

    with pytest.raises(AssertionError):
        list(compute_instructions(paths, Normaliser=TestNormaliser, threads=None))
