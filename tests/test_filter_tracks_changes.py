"""query_filter tables with filter_tracks_changes mirror a whole table from a change log.

planned_services has no rw_ tracking table (creating one means writing to Eaglesoft),
so it follows Eaglesoft's own planned_services_audit log instead: filter_query returns
the keys of recently changed rows. Eaglesoft deletes a planned service when it is
completed, so the keys of deleted rows must be removed from the mirror, and a newly
created mirror table needs a full initial load rather than only the recent changes.
"""

import logging
from contextlib import contextmanager
from pathlib import Path

import yaml

import sybase_postgres_sync as sps

TABLE = {
    "name": "planned_services",
    "source_schema": "PPM",
    "target_schema": "public",
    "primary_key": "patient_id, line_number",
    "sync_strategy": "query_filter",
    "filter_query": "SELECT patient_id, line_number FROM PPM.planned_services_audit",
    "filter_tracks_changes": True,
}

CONFIG_PATH = Path(__file__).resolve().parent.parent / "sync_config.yaml"


class FakeSourceCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rows = []
        self.description = [("patient_id",), ("line_number",), ("status",)]

    def execute(self, sql, params=()):
        self.conn.executed.append(sql)
        if "NOT EXISTS" in sql:
            self.rows = list(self.conn.missing_keys)
        else:
            self.rows = list(self.conn.source_rows)

    def fetchall(self):
        rows, self.rows = self.rows, []
        return rows

    def fetchmany(self, size):
        return self.fetchall()

    def close(self):
        pass


class FakeSource:
    def __init__(self, source_rows=(), missing_keys=()):
        self.source_rows = list(source_rows)
        self.missing_keys = list(missing_keys)
        self.executed = []

    def cursor(self):
        return FakeSourceCursor(self)


class FakeTargetCursor:
    def __init__(self, conn):
        self.conn = conn
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=()):
        statement = sql.strip()
        if statement.startswith("DELETE"):
            key = tuple(params)
            self.rowcount = 1 if key in self.conn.rows else 0
            self.conn.rows.discard(key)
            self.conn.deleted.append(key)
        elif statement.startswith("TRUNCATE"):
            self.conn.truncated = True


class FakeTarget:
    def __init__(self, rows=()):
        self.rows = set(rows)
        self.deleted = []
        self.truncated = False
        self.committed = False

    def cursor(self):
        return FakeTargetCursor(self)

    def commit(self):
        self.committed = True


def make_syncer(source, target, table_was_created=False):
    syncer = sps.DataSync.__new__(sps.DataSync)  # skip __init__: no config file, no Postgres
    syncer.logger = logging.getLogger("test-filter-tracks-changes")
    syncer._primary_key_cache = {}
    syncer.config = {"sync": {"batch_size": 1000}}
    syncer.upserted = []

    @contextmanager
    def source_connection():
        yield source

    @contextmanager
    def target_connection():
        yield target

    syncer.sybase_connection = source_connection
    syncer.postgres_connection = target_connection
    syncer.create_target_table = lambda src, tgt, cfg: table_was_created
    syncer.upsert_batch = lambda src, cur, cfg, cols, batch: syncer.upserted.extend(
        tuple(r[:2]) for r in batch
    )
    return syncer


def test_rows_deleted_at_source_are_removed_from_target():
    source = FakeSource(missing_keys=[("00042", 3), ("00042", 4)])
    target = FakeTarget(rows={("00042", 3), ("00042", 5)})  # ("00042", 4) never reached us
    syncer = make_syncer(source, target)

    with target.cursor() as cursor:
        deleted = syncer.delete_rows_missing_from_source(source, cursor, dict(TABLE))

    assert deleted == 1  # only rows that were actually in the mirror are counted
    assert target.rows == {("00042", 5)}
    # one source statement that checks the filter's keys against the live table
    (sql,) = source.executed
    assert TABLE["filter_query"] in sql
    assert '"PPM"."planned_services"' in sql
    assert 'source_rows."patient_id" = filter_results."patient_id"' in sql
    assert 'source_rows."line_number" = filter_results."line_number"' in sql


def test_nothing_is_deleted_when_every_filtered_row_still_exists():
    source, target = FakeSource(), FakeTarget(rows={("00042", 3)})
    syncer = make_syncer(source, target)

    with target.cursor() as cursor:
        assert syncer.delete_rows_missing_from_source(source, cursor, dict(TABLE)) == 0

    assert target.deleted == []


def test_quick_sync_upserts_changed_rows_then_removes_deleted_ones():
    source = FakeSource(source_rows=[("00042", 5, "A")], missing_keys=[("00042", 3)])
    target = FakeTarget(rows={("00042", 3), ("00042", 5)})
    syncer = make_syncer(source, target)

    result = syncer.sync_table(dict(TABLE))

    assert result["status"] == "success"
    assert syncer.upserted == [("00042", 5)]
    assert target.rows == {("00042", 5)}
    assert not target.truncated
    assert target.committed


def test_plain_query_filter_table_never_deletes():
    source = FakeSource(source_rows=[("00042", 5, "A")], missing_keys=[("00042", 3)])
    target = FakeTarget(rows={("00042", 3)})
    syncer = make_syncer(source, target)
    table = {k: v for k, v in TABLE.items() if k != "filter_tracks_changes"}

    assert syncer.sync_table(table)["status"] == "success"
    assert target.rows == {("00042", 3)}
    assert not any("NOT EXISTS" in sql for sql in source.executed)


def test_new_table_gets_a_full_initial_load():
    source = FakeSource(source_rows=[("00042", 5, "A")])
    target = FakeTarget()
    syncer = make_syncer(source, target, table_was_created=True)

    assert syncer.sync_table(dict(TABLE))["status"] == "success"

    assert target.truncated
    assert source.executed == ['SELECT * FROM "PPM"."planned_services"']


def test_new_plain_query_filter_table_stays_a_subset():
    source, target = FakeSource(), FakeTarget()
    syncer = make_syncer(source, target, table_was_created=True)
    table = {k: v for k, v in TABLE.items() if k != "filter_tracks_changes"}

    assert syncer.sync_table(table)["status"] == "success"
    assert not target.truncated


def load_job_tables(job):
    syncer = sps.DataSync.__new__(sps.DataSync)
    syncer.logger = logging.getLogger("test-filter-tracks-changes")
    syncer.config = yaml.safe_load(CONFIG_PATH.read_text())
    return {t["name"]: t for t in syncer.get_tables_for_job(job)}


def test_config_quick_job_follows_the_audit_log():
    tables = load_job_tables("quick")

    planned = tables["planned_services"]
    assert planned["sync_strategy"] == "query_filter"
    assert planned["filter_tracks_changes"] is True
    assert "planned_services_audit" in planned["filter_query"]
    # the audit log skips updates of rows with no appointment; status_date covers those
    assert "status_date" in planned["filter_query"]
    assert tables["planned_services_audit"]["sync_strategy"] == "incremental_pk"
    assert tables["planned_services_audit"]["primary_key"] == "audit_id"


def test_config_nightly_and_weekly_jobs_reload_the_whole_table():
    assert load_job_tables("nightly")["planned_services"]["sync_strategy"] == "full"
    assert load_job_tables("full_rebuild")["planned_services"]["sync_strategy"] == "full"
