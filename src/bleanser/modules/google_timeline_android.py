"""Google Play services' on-device Timeline database (odlh-storage.db)."""

from pathlib import Path
from sqlite3 import Connection
from typing import Any

from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

from bleanser.core.modules.sqlite import SqliteNormaliser, Tool

_VISIT = 1
_ACTIVITY = 2
_PATH = 3
_MEMORY = 4  # e.g. a trip

# Finalization status of a segment, a field of the semantic_segment protobuf.
# Google doesn't document it; the names are from microG's reverse-engineered definition.
# https://github.com/microg/GmsCore/blob/e4a45f18312261cbd5cff1ebec875d2579f0dcd5/play-services-core-proto/src/main/proto/segment.proto
_UNFINISHED = 0
_STATUSES = {
    _UNFINISHED,
    1,  # stabilized
    2,  # finalized
    3,  # user edited
    4,  # backfilled
}


def _make_segment_class() -> Any:
    field = descriptor_pb2.FieldDescriptorProto
    segment = descriptor_pb2.DescriptorProto(name='Segment')
    # The visit, activity, path or memory itself, which there is no need to parse.
    segment.field.add(name='segment_data', number=3, type=field.TYPE_BYTES, label=field.LABEL_OPTIONAL)
    segment.field.add(name='finalization_status', number=9, type=field.TYPE_INT32, label=field.LABEL_OPTIONAL)
    # The other fields are skipped as unknown.

    # Without a syntax the file is proto2, where HasField() tells a missing field from a zero.
    file = descriptor_pb2.FileDescriptorProto(name='google_timeline_android.proto', package='bleanser')
    file.message_type.add().CopyFrom(segment)
    pool = descriptor_pool.DescriptorPool()
    pool.Add(file)
    return message_factory.GetMessageClass(pool.FindMessageTypeByName('bleanser.Segment'))


# Typed as Any since type checkers can't see the fields of a class built at runtime.
_Segment = _make_segment_class()


def _status(segment: bytes) -> int | None:
    message = _Segment.FromString(segment)
    return message.finalization_status if message.HasField('finalization_status') else None


def _visits_and_activities(c: Connection) -> list[tuple[int, int, int | None]]:
    """Start, end and finalization status of each visit and activity."""
    return [
        (start, end, _status(segment))
        for start, end, segment in c.execute(
            'SELECT start_timestamp_seconds, end_timestamp_seconds, semantic_segment FROM semantic_segment_table WHERE segment_type IN (?, ?)',
            (_VISIT, _ACTIVITY),
        )
    ]


def _last_finished(segments: list[tuple[int, int, int | None]]) -> int:
    return max(end for _, end, status in segments if status is not None and status != _UNFINISHED)


class Normaliser(SqliteNormaliser):
    PRUNE_DOMINATED = True
    MULTIWAY = True

    def check(self, c: Connection) -> None:
        tables = Tool(c).get_tables()
        for table in ('semantic_segment_table', 'edited_segment_table'):
            assert tables[table]['semantic_segment'] == 'BLOB', table

        # cleanup() treats all types alike, so a new one needs a look before it is trusted.
        types = {t for (t,) in c.execute('SELECT DISTINCT segment_type FROM semantic_segment_table')}
        assert types <= {_VISIT, _ACTIVITY, _PATH, _MEMORY}, types

        # cleanup() leaves segments out by their finalization status, and leaving out too much would go unnoticed.
        # So the rest fails if the status stops meaning what cleanup() relies on.
        segments = _visits_and_activities(c)
        with_status = [(start, end, status) for start, end, status in segments if status is not None]
        assert len(with_status) > 0, len(segments)
        unknown = {status for _, _, status in with_status} - _STATUSES
        assert len(unknown) == 0, unknown

        # Older history has no status, but everything recorded after it must.
        first_with_status = min(start for start, _, _ in with_status)
        without_status = [start for start, _, status in segments if status is None and start >= first_with_status]
        assert len(without_status) == 0, without_status

        # In four months of hourly snapshots at least 99.5% had a non-zero status.
        finished = [end for _, end, status in with_status if status != _UNFINISHED]
        assert len(finished) >= 0.9 * len(with_status), (len(finished), len(with_status))

    def cleanup(self, c: Connection) -> None:
        self.check(c)

        # Timeline keeps rewriting a visit or an activity while it lasts, along with the path recorded during it.
        # Each snapshot holds versions that the next one replaces, so nothing could be pruned if they were compared.
        # A visit or an activity gets a non-zero status once it is over,
        #   so everything that ends after the last such segment is left out.
        last_finished = _last_finished(_visits_and_activities(c))
        deleted = c.execute(
            'DELETE FROM semantic_segment_table WHERE end_timestamp_seconds > ?', (last_finished,)
        ).rowcount
        # check() only looks at visits and activities, so this is what bounds how much is left out.
        # E.g. paths would pile up here if visits stopped being recorded.
        # In four months of hourly snapshots it was at most 86, during an activity that stayed open for eight days.
        assert deleted <= 250, deleted

        tool = Tool(c)
        tool.drop('geller_sync_status')  # Sync checkpoints over batches of segments, rewritten as syncing goes on.
        tool.drop_cols(
            table='semantic_segment_table',
            cols=[
                '_id',  # Row number, reassigned when Timeline rewrites a row or rebuilds the table.
                'timestamp_millis',  # When the row was last written.
                'origin_id',  # Row number in the database that wrote the row, also reassigned on rewrites.
            ],
        )


def _segment(*, status: int | None, version: int = 0) -> bytes:
    message = _Segment(segment_data=bytes([version]))
    if status is not None:
        message.finalization_status = status
    return message.SerializeToString()


def _snapshot(path: Path, *, segments: list[tuple[str, int, int, int, bytes]]) -> Path:
    import sqlite3
    from contextlib import closing

    with closing(sqlite3.connect(path)) as c, c:
        # The real _id is a primary key, which bleanser strips before cleanup() and test_asserts doesn't.
        c.execute(
            'CREATE TABLE semantic_segment_table(_id INTEGER, timestamp_millis INTEGER, origin_id INTEGER, segment_id TEXT, segment_type INTEGER, start_timestamp_seconds INTEGER, end_timestamp_seconds INTEGER, semantic_segment BLOB)'
        )
        c.execute('CREATE TABLE edited_segment_table(_id INTEGER PRIMARY KEY, semantic_segment BLOB)')
        c.executemany(
            'INSERT INTO semantic_segment_table(segment_id, segment_type, start_timestamp_seconds, end_timestamp_seconds, semantic_segment) VALUES (?, ?, ?, ?, ?)',
            segments,
        )
    return path


# Old history without a status, then finished visits one hour each.
_HISTORY = [
    *[(f'old{i}', _VISIT, i, i + 1, _segment(status=None)) for i in range(5)],
    *[(f'visit{i}', _VISIT, 100 + i, 101 + i, _segment(status=1)) for i in range(20)],
]


def test_unfinished(tmp_path: Path) -> None:
    from bleanser.tests.common import actions

    first = _snapshot(
        tmp_path / '1.db',
        segments=[
            *_HISTORY,
            ('current', _VISIT, 120, 121, _segment(status=0)),
            ('path', _PATH, 120, 122, _segment(status=None)),
        ],
    )
    # The visit in progress got longer and its path got more points.
    middle = _snapshot(
        tmp_path / '2.db',
        segments=[
            *_HISTORY,
            ('current', _VISIT, 120, 125, _segment(status=0)),
            ('path', _PATH, 120, 122, _segment(status=None, version=1)),
        ],
    )
    last = _snapshot(
        tmp_path / '3.db',
        segments=[
            *_HISTORY,
            ('current', _VISIT, 120, 130, _segment(status=1)),
            ('path', _PATH, 120, 122, _segment(status=None, version=2)),
            ('next', _ACTIVITY, 130, 131, _segment(status=0)),
        ],
    )
    assert actions(paths=[first, middle, last], Normaliser=Normaliser).remaining == [first, last]

    # A finished visit that only the middle snapshot has must keep it.
    different = _snapshot(
        tmp_path / '2b.db',
        segments=[
            *_HISTORY,
            ('gone', _VISIT, 119, 120, _segment(status=1, version=1)),
            ('current', _VISIT, 120, 125, _segment(status=0)),
        ],
    )
    assert actions(paths=[first, different, last], Normaliser=Normaliser).remaining == [first, different, last]


def test_asserts(tmp_path: Path) -> None:
    import sqlite3
    from contextlib import closing

    import pytest

    def cleanup(name: str, *, segments: list[tuple[str, int, int, int, bytes]]) -> None:
        db = _snapshot(tmp_path / name, segments=segments)
        with closing(sqlite3.connect(db)) as c:
            Normaliser(original=db, base_tmp_dir=tmp_path).cleanup(c)

    cleanup('ok.db', segments=[*_HISTORY, ('current', _VISIT, 120, 121, _segment(status=0))])
    for name, segments in [
        # A type this module doesn't know.
        ('type.db', [*_HISTORY, ('summary', 5, 120, 121, _segment(status=None))]),
        # No segment has a status.
        ('none.db', _HISTORY[:5]),
        # A new segment has no status.
        ('missing.db', [*_HISTORY, ('current', _VISIT, 120, 121, _segment(status=None))]),
        # A status this module doesn't know.
        ('unknown.db', [*_HISTORY, ('current', _VISIT, 120, 121, _segment(status=7))]),
        # Hardly anything is finished.
        ('few.db', [*_HISTORY[:7], *[(f'current{i}', _VISIT, 120 + i, 121 + i, _segment(status=0)) for i in range(5)]]),
        # Visits stopped being recorded while paths carry on.
        ('paths.db', [*_HISTORY, *[(f'path{i}', _PATH, 120 + i, 122 + i, _segment(status=None)) for i in range(251)]]),
    ]:
        with pytest.raises(AssertionError):
            cleanup(name, segments=segments)


if __name__ == '__main__':
    Normaliser.main()
