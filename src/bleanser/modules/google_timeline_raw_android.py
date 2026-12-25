"""Raw signals from Google Play services' on-device Timeline LevelDB (app_semanticlocation_rawsignal_db)."""

import re
import struct
import tarfile
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

from dfindexeddb.leveldb import definitions, record  # type: ignore[import-untyped]

from bleanser.core.modules.extract import ExtractObjectsNormaliser

_DIR = 'app_semanticlocation_rawsignal_db'
_FILE = re.compile(r'CURRENT|LOCK|MANIFEST-[0-9]+|[0-9]+\.(?:log|ldb)')


def _unpack(*, path: Path, dest: Path) -> Path:
    with tarfile.open(path) as archive:
        # Only what the manifest lists gets compared, so anything that isn't a LevelDB file needs a look first.
        for member in archive.getmembers():
            if member.isdir() and member.name == _DIR:
                continue
            parent, _, name = member.name.rpartition('/')
            assert member.isreg(), member.name
            assert parent == _DIR, member.name
            assert _FILE.fullmatch(name) is not None, member.name
        archive.extractall(dest, filter='data')
    return dest / _DIR


def _live(db: Path) -> dict[bytes, bytes]:
    """
    Current value of every key that isn't deleted.

    The phone writes each record as a stub, rewrites it in full right away, and deletes it after about a month.
    LevelDB keeps the earlier versions and the deletion markers until it compacts them, each under a sequence number.
    These differ between snapshots without the signals differing, so only the highest sequence number of a key counts.
    """
    version = record.FolderReader(db).GetLatestVersion()
    assert version.current_log is not None, db
    # Only the tables that the manifest lists are part of the database: compaction can leave others behind while the phone is taking the snapshot.
    # NOTE: LevelDB would also replay a log numbered above the manifest's, which exists briefly before the manifest catches up, and it's knowingly not read here.
    # Its records stay on the phone for about a month and show up in the following snapshots, so skipping it is like taking the snapshot a moment earlier.
    # That could only lose data if this snapshot got pruned and then no other one was taken for a month, so think again before pruning with --remove.
    files = [version.current_log, *(name for tables in version.active_files.values() for name in tables)]

    latest: dict[bytes, tuple[int, bytes | None]] = {}
    for name in files:
        for found in record.LevelDBRecord.FromFile(db / name):
            write = found.record
            seen = latest.get(write.key)
            assert seen is None or seen[0] != write.sequence_number, write.key
            if seen is None or seen[0] < write.sequence_number:
                is_value = definitions.InternalRecordType(write.record_type) == definitions.InternalRecordType.VALUE
                latest[write.key] = (write.sequence_number, write.value if is_value else None)

    live = {key: value for key, (_, value) in latest.items() if value is not None}
    # Nothing at all would pass for a subset of every other snapshot.
    assert len(live) > 0, db
    return live


class Normaliser(ExtractObjectsNormaliser):
    PRUNE_DOMINATED = True
    MULTIWAY = True

    @contextmanager
    def unpacked(self, path: Path, *, wdir: Path) -> Generator[Path]:  # noqa: ARG002
        # The base class would take the tar for a compressed file and try to decompress it.
        yield path

    def extract_objects(self, path: Path) -> Iterator[str]:
        with TemporaryDirectory(dir=self.tmp_dir) as td:
            for key, value in _live(_unpack(path=path, dest=Path(td))).items():
                yield f'{key.hex()} {value.hex()}'


def _frame(body: bytes) -> bytes:
    # A journal record: a checksum, the length, and 1 for a record that isn't split.
    # The reader doesn't verify the checksum, but takes a zero one for the end of the journal.
    return struct.pack('<IHB', 1, len(body), 1) + body


def _put(key: bytes, value: bytes) -> bytes:
    return bytes([definitions.InternalRecordType.VALUE, len(key)]) + key + bytes([len(value)]) + value


def _delete(key: bytes) -> bytes:
    return bytes([definitions.InternalRecordType.DELETED, len(key)]) + key


def _database(*, writes: list[bytes]) -> dict[str, bytes]:
    return {
        'CURRENT': b'MANIFEST-000001\n',
        'MANIFEST-000001': _frame(b'\x02\x02'),  # The active log is 000002.log.
        'LOCK': b'',
        '000002.log': _frame(struct.pack('<QI', 1, len(writes)) + b''.join(writes)),
    }


def _snapshot(path: Path, *, files: dict[str, bytes]) -> Path:
    with tarfile.open(path, 'w') as archive:
        for filename, data in files.items():
            member = tarfile.TarInfo(f'{_DIR}/{filename}')
            member.size = len(data)
            archive.addfile(member, BytesIO(data))
    return path


def test_live_records(tmp_path: Path) -> None:
    from bleanser.tests.common import actions

    def snapshot(name: str, *, writes: list[bytes]) -> Path:
        return _snapshot(tmp_path / name, files=_database(writes=writes))

    first = snapshot('1.tar', writes=[_put(b'k1', b'a')])
    # k2 was written as a stub and then in full.
    middle = snapshot('2.tar', writes=[_put(b'k1', b'a'), _put(b'k2', b'stub'), _put(b'k2', b'b')])
    # k1 got deleted, and nothing is left of the stub.
    last = snapshot('3.tar', writes=[_put(b'k1', b'a'), _put(b'k2', b'b'), _delete(b'k1'), _put(b'k3', b'c')])
    assert actions(paths=[first, middle, last], Normaliser=Normaliser).remaining == [first, last]

    # A value that only the middle snapshot holds as current keeps it.
    different = snapshot('2b.tar', writes=[_put(b'k1', b'a'), _put(b'k2', b'x')])
    assert actions(paths=[first, different, last], Normaliser=Normaliser).remaining == [first, different, last]

    # Deleting a key and writing it again makes it current again.
    again = snapshot('2c.tar', writes=[_put(b'k1', b'a'), _delete(b'k1'), _put(b'k1', b'a')])
    assert actions(paths=[first, again, last], Normaliser=Normaliser).remaining == [first, last]


def test_refused(tmp_path: Path) -> None:
    import pytest
    from dfindexeddb import errors  # type: ignore[import-untyped]

    def live(name: str, *, files: dict[str, bytes]) -> dict[bytes, bytes]:
        return _live(_unpack(path=_snapshot(tmp_path / f'{name}.tar', files=files), dest=tmp_path / name))

    files = _database(writes=[_put(b'k1', b'a'), _put(b'k2', b'b')])
    assert live('whole', files=files) == {b'k1': b'a', b'k2': b'b'}

    # A snapshot taken in the middle of a write must fail to read, not come out short.
    with pytest.raises(errors.DecoderError):
        live('torn', files={**files, '000002.log': files['000002.log'][:-3]})

    # A file that LevelDB doesn't have could hold data that would never get compared.
    with pytest.raises(AssertionError):
        live('extra', files={**files, 'signals.db': b'x'})

    with pytest.raises(AssertionError):
        live('empty', files=_database(writes=[_put(b'k1', b'a'), _delete(b'k1')]))


if __name__ == '__main__':
    Normaliser.main()
