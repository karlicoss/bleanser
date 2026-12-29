from __future__ import annotations

import inspect
import os
import shutil
import subprocess
import sys
import warnings
from collections.abc import Callable, Generator, Iterable, Iterator, Sequence
from concurrent.futures import Future, ProcessPoolExecutor
from contextlib import AbstractContextManager, ExitStack, contextmanager
from functools import cache
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory
from time import time
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    NoReturn,
    Self,
    assert_never,
    override,
)

import click
import more_itertools
from kompress import CPath, is_compressed

from .common import (
    Dry,
    Group,
    Instruction,
    Keep,
    Mode,
    Move,
    Prune,
    Remove,
    divide_by_size,
    logger,
)
from .ext.dummy_executor import DummyExecutor


def run_sort(*args: str | Path) -> None:
    # Use bytewise collation for internal canonicalisation sorts; locale-aware sort can be much slower and may vary across environments, and bleanser compares exact dump lines rather than human-collated text.
    env = {**os.environ, 'LC_ALL': 'C'}
    subprocess.run(['sort', *(str(a) for a in args)], env=env, check=True)


@contextmanager
def bleanser_tmp_directory() -> Generator[Path]:
    # TODO add a --tmp-dir cli setting and use it here?
    with TemporaryDirectory(prefix='bleanser') as tdir:
        yield Path(tdir)


# helper functions for normalisers
def unique_file_in_tempdir(*, input_filepath: Path, dir: Path, suffix: str | None = None) -> Path:  # noqa: A002
    '''
    this doesn't actually create the temp dir, dir is already made/cleaned up somewhere above

    say for a file like /home/user/data/something/else.json
    this creates a file like:

    /tmpdir/home/user/data/something/else-cleaned

    If suffix is not provided, it is NOT assumed/added automatically
    '''
    # make sure these are absolute
    input_filepath = input_filepath.absolute().resolve()
    assert dir.is_absolute()

    # is useful to keep the suffix the same, or let the user customize
    # in case some library code elsewhere a user might
    # use to process this uses the filetype to detect the filetype
    suffix = suffix or ''
    cleaned_dir = dir / Path(*input_filepath.parts[1:])
    cleaned_path = cleaned_dir / (input_filepath.stem + '-cleaned' + suffix)

    # FIXME vvv where is this happening?...
    # if this already exists somehow, use tempfile to add some random noise to the filename
    cleaned_path.parent.mkdir(parents=True, exist_ok=True)
    return cleaned_path


# meh... see Fileset._union
# this gives it a bit of a speedup when comparing
def sort_file(filepath: str | Path) -> None:
    run_sort('-o', filepath, filepath)


Input = Path
Normalised = Path


class BaseNormaliser:
    ## user overridable configs
    PRUNE_DOMINATED: ClassVar[bool] = False
    MULTIWAY: ClassVar[bool] = False
    ##

    def __init__(self, *, original: Input, base_tmp_dir: Path) -> None:
        ## some sanity checks just in case
        assert original.is_absolute(), original
        assert original.exists(), original
        assert original.stat().st_size > 0, original
        ###

        """
        Original filepath, could possibly be compressed
        """
        self.original = original

        """
        "Base" temporary directory used by all of this Normaliser instances
        """
        # add the full class name for convenience while debugging
        self._base_tmp_dir = base_tmp_dir / self._relative_base_tmp_dir()

        """
        Temporary directory used during normalisation of one specific source file

        It's guaranteed to exist by the time "normalise" is called, and will be cleaned up after.
        So you can create temporary files in it if necessary without the need to clean up
        """
        without_root = Path(*self.original.parts[1:])
        self.tmp_dir = self._base_tmp_dir / without_root

    @classmethod
    def _relative_base_tmp_dir(cls) -> Path:
        mm = inspect.getmodule(cls)
        assert mm is not None
        spec = mm.__spec__
        assert spec is not None
        mname = spec.name
        parts = [*mname.split('.'), cls.__name__]
        rpath = Path(*parts)
        assert not rpath.is_absolute()  # just in case
        return rpath

    @contextmanager
    def normalise(self, *, path: Path) -> Generator[Normalised]:
        '''
        path: input file to clean up
              Note that it's not necessarily the same as self.original, e.g. if the original file was compressed

        subclasses would typically override this, reading from 'path' as the input file

        NOTE: the caller stays inside this context for as long as it needs the normalised file, see _compute_groups_serial.
        That can be long: a file at the boundary of a group is needed until the group ends, and a few contexts are open at the same time.
        Local variables of a generator stay alive while it's suspended at yield, so parsed data kept in them stays in memory for all that time.
        To avoid that, parse and process in a separate function/method, so its local variables are gone by the time we yield.
        '''
        yield path

        # e.g., subclasses would read/parse data from path,
        # write to some unique tempfile (probably using unique_file_in_tempdir)
        # and yield that tempfile back to the caller
        #
        # for an example, see modules/json.py

    @contextmanager
    def do_normalise(self) -> Generator[Normalised]:
        """
        This method does set up for normalise method, and generally shouldn't require overriding
        """
        self.tmp_dir.mkdir(parents=True)
        try:
            with self.unpacked(path=self.original, wdir=self.tmp_dir) as unpacked:
                ## backwards compatibility -- do_cleanup used to take input path and tmp dir
                do_cleanup = getattr(self, 'do_cleanup', None)
                if do_cleanup is None:
                    with self.normalise(path=unpacked) as normalised:
                        yield normalised
                else:
                    warnings.warn(
                        "'do_cleanup' is deprecated. Remove wdir argument and rename it to 'normalise'", stacklevel=2
                    )
                    with do_cleanup(path=unpacked, wdir=self.tmp_dir) as normalised:
                        yield normalised
        finally:
            # ugh, kinda annoying that TemporaryDirectory doesn't allow creating a dir with exact name
            # so here we at least reuse its cleanup method
            TemporaryDirectory._rmtree(str(self.tmp_dir))  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]

    if TYPE_CHECKING:
        # deliberately keep this during type checking to indicate users need to migrate to normalise()
        def do_cleanup(self) -> None: ...

    @contextmanager
    def unpacked(self, path: Path, *, wdir: Path) -> Generator[Path]:
        '''
        path: input filepath. this could be compressed or not, CPath with transparently decompress
        wdir: working directory, where temporary files are written

        this takes the input file from the user, and uses CPath to decompress it if its a compressed file
        otherwise, this just reads the file as normal and writes to the temporary directory

        subclasses could override this to do some custom type of unpacking. e.g. if its a zipfile
        and you need to extract it and return a particular file as the 'cleaned_path', you can
        do that here

        Then, in do_normalise, it uses the unpacked/extracted file from here
        '''
        if not is_compressed(path):
            # if not compressed, no need to create copies
            yield path
            return

        # TODO maybe keep track of original files in the Normaliser and assert before removing anything
        # this would ensure the logic for using extra files is safe

        # TODO not sure if cleaned path _has_ to be in wdir? can we return the orig path?
        # maybe if the cleanup method is not implemented?
        cleaned_path = unique_file_in_tempdir(input_filepath=path, dir=wdir)

        # todo ok, kinda annoying that a lot of time is spent unpacking xz files...
        # not sure what to do about it
        # NOTE: copying in chunks instead of reading the whole file into a variable.
        # Such a variable would stay in memory while we're suspended at the yield below, see the note in normalise.
        with CPath(str(path)).open(mode='rb') as fi, cleaned_path.open('wb') as fo:
            shutil.copyfileobj(fi, fo)
        # writing to tmp does take a while... hmm
        yield cleaned_path

    @classmethod
    def main(cls) -> None:
        from .main import main as run_main

        run_main(Normaliser=cls)


def compute_groups(
    paths: Sequence[Path],
    *,
    Normaliser: type[BaseNormaliser],
    threads: int | None = None,
    multiway: bool | None = None,
    prune_dominated: bool | None = None,
) -> Iterator[Group]:
    """
    threads: None processes everything lazily in the current process, otherwise uses a process pool (0 means all cpus)
    multiway/prune_dominated: override Normaliser's settings unless None
    """
    assert len(paths) == len(set(paths)), paths  # just in case
    assert len(paths) > 0  # just in case

    pool = DummyExecutor() if threads is None else ProcessPoolExecutor(max_workers=None if threads == 0 else threads)
    # The pool goes last, so it's shut down first: otherwise workers might still be writing to the directory while it's being removed.
    with bleanser_tmp_directory() as base_tmp_dir, pool:
        workers = getattr(pool, '_max_workers')
        workers = min(workers, len(paths))  # no point in using too many workers
        logger.info('using %d workers', workers)

        futures: list[Future] = []
        for paths_chunk in divide_by_size(buckets=workers, paths=paths):
            pp = list(paths_chunk)
            if len(pp) == 0:
                continue
            # force iterator if we're using more than one thread
            # otherwise it'll still be basically serial execution
            # in addition, multiprocess would fail to pickle returned iterator
            func: Callable[..., Iterable[Group]]
            # note: separate declaration and if statement makes mypy happy
            if threads is not None:
                func = _compute_groups_serial_as_list
            else:
                func = _compute_groups_serial
            futures.append(
                pool.submit(
                    func,
                    paths=pp,
                    Normaliser=Normaliser,
                    # Resolve the settings in this process: workers spawned by the pool wouldn't see overridden class attributes.
                    multiway=Normaliser.MULTIWAY if multiway is None else multiway,
                    prune_dominated=Normaliser.PRUNE_DOMINATED if prune_dominated is None else prune_dominated,
                    base_tmp_dir=base_tmp_dir,
                )
            )
        emitted: set[Path] = set()
        for f in futures:
            rit = f.result()
            for r in rit:
                emitted |= set(r.items)
                yield r
    assert emitted == set(paths), (paths, emitted)  # just in case


@cache
def _get_gnu_diff_binary() -> str:
    diff = 'diff'
    version = subprocess.check_output([diff, '--version'], text=True)
    # it's important to use consistent diff version for pruning
    # otherwise we might delete some files by accident
    assert 'GNU' in version, (
        version,
        "GNU diff isn't detected, make sure to run 'brew install diffutils' if you are on OSX",
    )
    return diff


def _subtract_files(lfile: Path, rfile: Path) -> str | None:
    """
    If lfile is fully contained in rfile, returns None. Otherwise returns the diff.
    """
    # Use custom group format to only show actual changes without the line number ranges/action codes
    #  %< means lines only in left file, %> means lines only in right file
    # Just in case, I benchmarked with hyperfine and seems like using custom formats makes no difference to speed.
    custom_diff_format = ["--changed-group-format=%<", "--unchanged-group-format="]

    res = subprocess.run(
        [_get_gnu_diff_binary(), lfile, rfile, *custom_diff_format], check=False, text=True, capture_output=True
    )
    if res.returncode not in (0, 1):
        res.check_returncode()

    if len(res.stdout) == 0:
        return None

    # TODO maybe log in a separate file
    # TODO not sure what's the best way to provide some quick debug means...
    # need grep -C or something like that...
    print_diff = True
    if print_diff:
        logger.debug('diff %s %s', lfile, rfile)
        logger.debug('vvvvvvvvvvvvv DIFF vvvvvvvvvvvvv')
        if sys.stdin.isatty():
            # only log when running interactively... otherwise spams syslog too much
            for line in res.stdout.splitlines():
                logger.debug(line)
        else:
            logger.debug('non-interactive session, skipping diff logging (otherwise spams syslog too much)')
        logger.debug('^^^^^^^^^^^^^ DIFF ^^^^^^^^^^^^^')

    return res.stdout


# TODO shit. it has to own tmp dir...
# we do need a temporary copy after all?
class FileSet(AbstractContextManager):
    def __init__(self, items: Sequence[Path] = (), *, wdir: Path) -> None:
        self.wdir = wdir
        self.items: list[Path] = []
        tfile = NamedTemporaryFile(dir=self.wdir, delete=False)  # noqa: SIM115
        self.merged = Path(tfile.name)
        self._union(*items)

    def _copy(self) -> FileSet:
        fs = FileSet(wdir=self.wdir)
        fs.items = list(self.items)
        shutil.copy(str(self.merged), str(fs.merged))
        return fs

    def union(self, *paths: Path) -> FileSet:
        u = self._copy()
        u._union(*paths)
        return u

    def _union(self, *paths: Path) -> None:
        extra = [p for p in paths if p not in self.items]
        extra = list(more_itertools.unique_everseen(extra))

        if len(extra) == 0:
            # short circuit
            return

        # todo so we could also sort individual dumps... then could use sort --merged to just merge...
        # it seems to be marginally better, like 25% maybe
        # makes it a bit more compliacted on
        # if I do implement it:
        # - add '--merge' flag below
        # - add sort --unique in sqlite.py
        # - add sort --check after we got cleaned file
        #   NOTE: can't make it in-place either because might modify the input file in case of 'idenity' cleaner

        # note:
        # safe to reuse the same file as input & output
        # 'This file can be the same as one of the input files.'
        # https://pubs.opengroup.org/onlinepubs/9699919799/utilities/sort.html

        # allow it not to have merged file if set is empty
        tomerge = ([] if len(self.items) == 0 else [self.merged]) + extra

        # If every input is already sorted, sort --unique --merge can be a nice optimization because merge is linear and avoids re-sorting all lines from scratch.
        # In practice it also needs a sort --check pass, and with LC_ALL=C the full sort --unique path is already cheap for current sqlite dumps: about 0.10s for one ~70MB dump and about 0.16-0.20s for two ~70MB dumps on observed Firefox history data.
        # TODO: re-evaluate --merge if useful; uutils sort 0.8.0 can corrupt long lines in --merge mode.
        run_sort('--unique', *tomerge, '-o', self.merged)

        self.items.extend(extra)

    def issame(self, other: FileSet) -> bool:
        lfile = self.merged
        rfile = other.merged
        # TODO meh. maybe get rid of cmp, it's not really faster
        # even on exactly same file (copy) it seemed to be slower
        # https://unix.stackexchange.com/questions/153286/is-cmp-faster-than-diff-q
        res = subprocess.run(['cmp', '--silent', lfile, rfile], check=False)
        if res.returncode not in (0, 1):
            res.check_returncode()
        return res.returncode == 0

    def issubset(self, other: FileSet) -> bool:
        # short circuit
        # this doesn't really speed up much though? so guess better to keep the code more uniform..
        # if set(self.items) <= set(other.items):
        #     return True
        lfile = self.merged
        rfile = other.merged
        # upd: hmm, this function is actually super fast... guess diff is quite a bit optimized

        # TODO tbh should just use cmp/comm for the rest... considering it's all sorted
        # first check if they are identical (should be super fast, stops at the first byte difference)
        # TODO this is more or less usefless ATM.. because files in fileset are always different
        if self.issame(other):
            # short circuit
            return True

        difference = _subtract_files(lfile, rfile)
        return difference is None

    def __repr__(self) -> str:
        return repr((self.items, self.merged))

    @override
    def __enter__(self) -> Self:
        return self

    @override
    def __exit__(self, type, value, tb) -> None:
        self.close()

    def close(self) -> None:
        self.merged.unlink(missing_ok=True)


# just for process pool
def _compute_groups_serial_as_list(*args: Any, **kwargs: Any) -> Iterable[Group]:
    return list(_compute_groups_serial(*args, **kwargs))


type IRes = Exception | Normalised


# todo these are already normalized paths?
# although then harder to handle exceptions... ugh
def _compute_groups_serial(
    paths: Sequence[Path],
    *,
    Normaliser: type[BaseNormaliser],
    multiway: bool,
    prune_dominated: bool,
    base_tmp_dir: Path,
) -> Iterable[Group]:
    assert len(paths) > 0

    cleaned2orig: dict[IRes, Path] = {}
    cleaned = []
    # Normalisation context of each input, open for as long as its normalised file is needed, see release_tmp_output.
    contexts: dict[Normalised, ExitStack] = {}

    def iter_results() -> Iterator[IRes]:
        # NOTE: this stack is only here to make sure every context is closed in the end, most of them are closed much earlier.
        with ExitStack() as exit_stack:
            for idx, input in enumerate(paths):  # noqa: A001
                normaliser = Normaliser(original=input, base_tmp_dir=base_tmp_dir)

                logger.info('processing %s (%d/%d)', input, idx, len(paths))

                res: IRes
                # ds = total_dir_size(wdir)
                # logger.debug('total wdir(%s) size: %s', wdir, ds)
                before = time()
                context = exit_stack.enter_context(ExitStack())
                try:
                    res = context.enter_context(normaliser.do_normalise())
                except Exception as e:
                    logger.exception(e)
                    res = e
                else:
                    contexts[res] = context
                after = time()
                logger.debug('cleanup(%s): took %.2f seconds', input, after - before)
                # TODO ugh. Exception isn't hashable in general, so at least assert to avoid ambiguity
                # not sure what would be the proper fix...
                assert res not in cleaned2orig, res
                cleaned2orig[res] = input
                cleaned.append(res)
                yield res

    fileset_wdir = base_tmp_dir / 'fileset'
    fileset_wdir.mkdir(parents=True, exist_ok=True)

    def fset(*paths: Path) -> FileSet:
        return FileSet(paths, wdir=fileset_wdir)

    def release_tmp_output(cleaned: Path) -> None:
        # Closing the context removes the whole temporary dir of the input: the normalised file, the unpacked copy of a compressed input etc.
        # This bounds the filesystem use by a few inputs at a time, and the same goes for anything a normaliser keeps in memory while its context is open.
        # It never touches user files, even for 'identity' cleanup: the context only owns its temporary dir.
        # todo no need to release in debug mode?
        contexts[cleaned].close()

    total = len(paths)

    # ok. this is a bit hacky
    # ... but making it properly iterative would be complicated and error prone
    # since sometimes we do need lookahead (for right + 1)
    # so using peekable seems like a good compromise
    ires = more_itertools.peekable(iter_results())
    # it would be nice to also release older iterator entries (calling next())
    # but it seems to change indexing... so a bit of a mess.

    ires[0]  # ugh. a bit crap, but we're nudging it to initialize wdir...

    left = 0
    # empty fileset is easier than optional
    items = fset()
    while left < total:
        lfile = ires[left]

        if isinstance(lfile, Exception):
            # todo ugh... why are we using exception as a dict index??
            # fmt: off
            yield Group(
                items =[cleaned2orig[lfile]],
                pivots=[cleaned2orig[lfile]],
                error=True,
            )
            # fmt: on
            left += 1
            continue

        items.close()
        items = fset(lfile)

        lpivot = left  # noqa: F841  # TODO why is this unused? maybe was meaning to use lpivot instead of left?
        lpfile = lfile

        rpivot = left
        rpfile = lfile
        # invaraint
        # - items, lpivot, rpivot are all valid
        # - sets corresponding to lpivot + rpivot contain all of 'items'
        # next we attempt to
        # - rpivot: hopefully advance as much as possible
        # - items : expand to include as much as possible

        right = left + 1
        while True:
            with ExitStack() as rstack:
                pivots = rstack.enter_context(fset(lpfile, rpfile))

                def group(*, rm_last: bool) -> Group:
                    gitems = items.items
                    # fmt: off
                    citems  = [cleaned2orig[i] for i in gitems]
                    cpivots = [cleaned2orig[i] for i in pivots.items]
                    g = Group(
                        items =citems,
                        pivots=cpivots,
                        error=False,
                    )
                    # fmt: on
                    logger.debug('emitting group pivoted on %s, size %d', list(map(str, cpivots)), len(citems))
                    to_unlink = gitems[: len(gitems) if rm_last else -1]
                    for i in to_unlink:
                        release_tmp_output(i)
                    return g

                if right == total:
                    # end of sequence, so the whole tail is in the same group
                    left = total
                    yield group(rm_last=True)
                    break

                # else try to advance right while maintaining invariants
                right_res = ires[right]

                next_state: tuple[FileSet, Path] | None
                if isinstance(right_res, Exception):
                    # short circuit... error itself will be handled when right_res is the leftmost element
                    next_state = None
                else:
                    nitems = items.union(right_res)

                    if multiway:
                        # otherwise doesn't make sense?
                        assert prune_dominated

                        # in multiway mode we check if the boundaries (pivots) contain the rest
                        npivots = rstack.enter_context(fset(lpfile, right_res))
                        dominated = nitems.issubset(npivots)
                    else:
                        # in two-way mode we check if successive paths include each other
                        before_right = nitems.items[-2]
                        s1 = rstack.enter_context(fset(before_right))
                        s2 = rstack.enter_context(fset(right_res))

                        if not prune_dominated:
                            dominated = s1.issame(s2)
                        else:
                            dominated = s1.issubset(s2)

                    if dominated:
                        next_state = (nitems, right_res)
                    else:
                        next_state = None
                        rstack.push(nitems)  # won't need it anymore, recycle

                if next_state is None:
                    # ugh. a bit crap, but seems that a special case is necessary
                    # otherwise left won't ever get advanced?
                    if len(pivots.items) == 2:
                        left = rpivot
                        rm_last = False
                    else:
                        left = rpivot + 1
                        rm_last = True
                    yield group(rm_last=rm_last)
                    break

                # else advance it, keeping lpivot unchanged
                (nitems, rres) = next_state
                rstack.push(items)  # recycle
                items = nitems
                rpivot = right
                rpfile = rres
                # right will not be read anymore?

                # intermediate files won't be used anymore
                for i in items.items[1:-1]:
                    release_tmp_output(i)

                right += 1

    items.close()

    # meh. hacky but sort of does the trick
    cached = len(getattr(ires, '_cache'))
    assert cached == total, 'Iterator should be fully processed!'

    # TODO: this is not thread safe, should check this above the call stack when Pool is finished
    # stale_files = [p for p in base_tmp_dir.rglob('*') if p.is_file()]
    # TODO at the moment this assert fails sometimes -- need to investigate
    # assert len(stale_files) == 0, stale_files


# todo config is unused here?
def groups_to_instructions(groups: Iterable[Group]) -> Iterator[Instruction]:
    done: dict[Path, Instruction] = {}

    for group in groups:
        # TODO groups can overlap on their pivots.. but nothing else

        # TODO add split method??
        for i in group.items:
            if i in group.pivots:
                # pivots might be already emitted py the previous groups
                pi = done.get(i)
                if pi is None:
                    keep = Keep(path=i, group=group)
                    yield keep
                    done[i] = keep
                else:
                    if not isinstance(pi, Keep):
                        raise RuntimeError(f'{i}: used both as pivot and non-pivot: {group} AND {pi}')
            else:
                if i in done:
                    raise RuntimeError(f'{i}: occurs in multiple groups: {group} AND {done[i]}')
                assert i not in done, (i, done)
                deli = Prune(path=i, group=group)
                yield deli
                done[i] = deli


def assert_instruction_structure(
    *,
    paths: Sequence[Path],
    instructions: Sequence[Instruction],
) -> None:
    assert len(paths) > 0
    assert len(paths) == len(set(paths)), paths

    # Each source must receive exactly one instruction, in caller-supplied order.
    assert len(instructions) == len(paths)
    assert [instruction.path for instruction in instructions] == list(paths)

    keep_by_path = {instruction.path: isinstance(instruction, Keep) for instruction in instructions}
    positions_by_path = {path: index for index, path in enumerate(paths)}

    # Each instruction must describe its own group membership.
    for instruction in instructions:
        assert isinstance(instruction, (Keep, Prune))
        assert instruction.path in instruction.group.items

    # Several instructions reference the same group object, while adjacent groups may share a pivot.
    # Deduplicating by identity retains distinct instruction-visible groups.
    groups = list({id(instruction.group): instruction.group for instruction in instructions}.values())
    for group in groups:
        assert all(item in positions_by_path for item in group.items), group
        positions = [positions_by_path[item] for item in group.items]
        assert positions == list(range(positions[0], positions[0] + len(group.items))), group

        # A group is bounded by its first and last items, except that a singleton has only one pivot.
        expected_pivots = [group.items[0]] if len(group.items) == 1 else [group.items[0], group.items[-1]]
        assert list(group.pivots) == expected_pivots, group

        # Every visible group must agree with the final decision, including paths shared with another group.
        for item in group.items:
            assert keep_by_path[item] == (item in group.pivots), (item, group)

        if group.error:
            assert len(group.items) == 1, group

    # The outer history boundaries are never safe to discard.
    assert keep_by_path[paths[0]]
    assert keep_by_path[paths[-1]]

    # A declared normalisation failure and its immediate neighbours form a retained barrier.
    for group in groups:
        if not group.error:
            continue
        [error_path] = group.items
        error_position = positions_by_path[error_path]
        for neighbour_position in (error_position - 1, error_position, error_position + 1):
            if 0 <= neighbour_position < len(paths):
                assert keep_by_path[paths[neighbour_position]]

    error_paths = {group.items[0] for group in groups if group.error}
    for group in groups:
        if group.error:
            continue
        # A successful group cannot cross or absorb a declared normalisation failure.
        assert all(item not in error_paths for item in group.items), group


def compute_instructions(
    paths: Sequence[Path],
    *,
    Normaliser: type[BaseNormaliser],
    threads: int | None,
    multiway: bool | None = None,
    prune_dominated: bool | None = None,
) -> Iterator[Instruction]:
    groups: Iterable[Group] = compute_groups(
        paths=paths,
        Normaliser=Normaliser,
        threads=threads,
        multiway=multiway,
        prune_dominated=prune_dominated,
    )
    instructions: Iterable[Instruction] = groups_to_instructions(groups)
    total = len(paths)
    # TODO eh. could at least dump dry mode stats here...
    done = 0
    for i, ins in enumerate(instructions):
        logger.debug(f'{i:<3}/{total:<3} %s : %s', ins.path, type(ins).__name__)
        yield ins
        done += 1
    assert done == len(paths)  # just in case


def apply_instructions(
    instructions: Iterable[Instruction],
    *,
    paths: Sequence[Path],
    mode: Mode = Dry(),  # noqa: B008
    need_confirm: bool = True,
    prune_empty_dirs: bool,
) -> NoReturn:
    instructions = list(instructions)
    assert_instruction_structure(paths=paths, instructions=instructions)

    totals = f'{len(instructions):>3}'

    rm_action = {
        Dry   : click.style('REMOVE (dry mode)', fg='yellow'),
        Move  : click.style('MOVE             ', fg='yellow'),
        Remove: click.style('REMOVE           ', fg='red'   ),
    }[type(mode)]  # fmt: skip  # ty: ignore[invalid-argument-type]

    tot_files = 0
    rem_files = 0
    tot_bytes = 0
    rem_bytes = 0

    def stat() -> str:
        tmb = tot_bytes / 2**20
        rmb = rem_bytes / 2**20
        return f'pruned so far: {int(rmb):>4} Mb /{int(tmb):>4} Mb , {rem_files:>3} /{tot_files:>3} files'

    errored: list[Path] = []

    to_delete = []
    for idx, ins in enumerate(instructions):
        if ins.group.error:
            # TODO would be nice to print actual error or something.. but for now it's ok
            errored.append(ins.path)

        ip = ins.path
        sz = ip.stat().st_size
        tot_bytes += sz
        tot_files += 1
        action: str
        if isinstance(ins, Keep):
            action = click.style('will keep        ', fg='green')
        elif isinstance(ins, Prune):
            action = rm_action
            rem_bytes += sz
            rem_files += 1
            to_delete.append(ins.path)
        else:
            raise TypeError(ins)
        click.echo(f'processing {idx:>4}/{totals:>4} {ip} : {action}  ; {stat()}')

    click.echo(f'SUMMARY: {stat()}')

    for e in errored:
        logger.error('error while processing %s', e)

    exit_code = 0 if len(errored) == 0 else 1

    if isinstance(mode, Dry):
        logger.info('dry mode! not touching anything')
        sys.exit(exit_code)

    from .utils import under_pytest

    assert not under_pytest  # just a paranoid check to prevent deleting something under tests by accident

    if len(to_delete) == 0:
        logger.info('no files to prune!')
        sys.exit(exit_code)

    if need_confirm and not click.confirm(f'Ready to {rm_action.strip().lower()} {len(to_delete)} files?', abort=True):
        sys.exit(exit_code)

    move_to: Path | None = None
    if isinstance(mode, Move):
        move_to = mode.path
        # just in case
        assert move_to.is_absolute(), move_to
    elif isinstance(mode, Remove):
        pass
    else:
        assert_never(mode)

    for i in instructions:
        # just in case, to make sure no one messed with files in the meantime
        assert i.path.exists(), i.path

    for p in to_delete:
        assert p.is_absolute(), p  # just in case
        if move_to is not None:
            tgt = move_to / Path(*p.parts[1:])
            tgt.parent.mkdir(parents=True, exist_ok=True)
            logger.info('mv %s %s', p, tgt)
            shutil.move(str(p), str(tgt))
        else:
            logger.info('rm %s', p)
            p.unlink()
        if prune_empty_dirs:
            try:
                p.parent.rmdir()
            except OSError:
                # easier to handle defensively (kind of like rmdir --ignore-fail-on-non-empty)
                pass

    sys.exit(exit_code)
