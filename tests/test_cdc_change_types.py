"""CDC sync must apply every change type Eaglesoft's rw_audit_<table> triggers write.

Background (2026-12-11): the triggers log inserts with change_type 'I', but
sync_table_cdc only recognised 'N', 'U' and 'D'. An 'I' row matched no branch, so
nothing was written to Postgres, yet its key was still added to the cleanup list and
the row was deleted from rw_<table>. Over the life of the sync the CDC stats showed 0
inserts for every table; new rows only arrived if they were edited again after the
sync had discarded their 'I' row, or at the weekly full rebuild.
"""

import logging

import pytest

import sybase_postgres_sync as sps

SOURCE_ROWS = {"P1": ("P1", "Ann"), "P2": ("P2", "Bob"), "P3": ("P3", "Cy"), "P4": ("P4", "Di")}


class FakeSourceCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows = []
        self.description = [("patient_id",), ("name",)]

    def execute(self, sql, params=()):
        self.conn.executed.append((sql, list(params)))
        if "datetime_modified, change_type" in sql:
            self.rows = list(self.conn.rw_rows)
        elif sql.strip().startswith("SELECT *"):
            row = SOURCE_ROWS.get(params[0])
            self.rows = [row] if row else []
        elif sql.strip().startswith("DELETE"):
            removed = set(params)
            self.conn.rw_rows = [r for r in self.conn.rw_rows if r[0] not in removed]
            self.rows = []

    def fetchall(self):
        return list(self.rows)

    def fetchone(self):
        return self.rows[0] if self.rows else None


class FakeSource:
    def __init__(self, rw_rows):
        self.rw_rows = rw_rows
        self.executed = []

    def cursor(self):
        return FakeSourceCursor(self)

    def commit(self):
        pass


class FakeTargetCursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=()):
        if sql.strip().startswith("DELETE"):
            self.conn.deleted.extend(params)


class FakeTarget:
    def __init__(self):
        self.deleted = []

    def cursor(self):
        return FakeTargetCursor(self)

    def commit(self):
        pass


def make_syncer():
    syncer = sps.DataSync.__new__(sps.DataSync)  # skip __init__: no config file, no Postgres
    syncer.logger = logging.getLogger("test-cdc")
    syncer._primary_key_cache = {}
    syncer.config = {}
    syncer.upserted = []
    syncer.upsert_batch = lambda src, cur, cfg, cols, batch: syncer.upserted.extend(
        r[0] for r in batch
    )
    return syncer


TABLE = {
    "name": "patient",
    "source_schema": "PPM",
    "target_schema": "public",
    "primary_key": "patient_id",
}


def run(rw_rows):
    syncer, source, target = make_syncer(), FakeSource(rw_rows), FakeTarget()
    result = syncer.sync_table_cdc(source, target, TABLE)
    return result, syncer, source, target


@pytest.mark.parametrize("change_type", ["I", "N", "i", "I "])
def test_insert_rows_are_applied(change_type):
    result, syncer, source, _ = run([("P1", "2026-12-11 10:00", change_type)])

    assert result["status"] == "success"
    assert syncer.upserted == ["P1"]
    assert result["stats"]["inserts"] == 1
    assert source.rw_rows == []  # consumed only after being applied


def test_mixed_changes_are_all_applied_and_cleaned_up():
    rw_rows = [
        ("P1", "2026-12-11 10:00", "I"),
        ("P2", "2026-12-11 10:01", "U"),
        ("P9", "2026-12-11 10:02", "D"),
    ]
    result, syncer, source, target = run(rw_rows)

    assert syncer.upserted == ["P1", "P2"]
    assert target.deleted == ["P9"]
    assert result["stats"] == {
        "inserts": 1,
        "updates": 1,
        "deletes": 1,
        "errors": 0,
        "unknown": 0,
    }
    assert result["records"] == 3
    assert source.rw_rows == []


def test_unknown_change_type_is_left_in_rw_table(caplog):
    rw_rows = [("P3", "2026-12-11 10:00", "X"), ("P4", "2026-12-11 10:01", "U")]

    with caplog.at_level(logging.WARNING, logger="test-cdc"):
        result, syncer, source, _ = run(rw_rows)

    assert syncer.upserted == ["P4"]
    assert result["stats"]["unknown"] == 1
    assert source.rw_rows == [("P3", "2026-12-11 10:00", "X")]
    assert "Unknown change_type 'X'" in caplog.text
