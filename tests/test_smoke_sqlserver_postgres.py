"""Smoke tests against real databases: SQL Server (Change Tracking) -> Postgres, through Dagster and Sling.

Every test loads a SlingReplicationCollectionComponent from a defs.yaml + replication.yaml, as a user would.
Every path a run can take is exercised against a real SQL Server, so Change Tracking's own behaviour
(what CHANGETABLE reports for each kind of change) is tested, not assumed. Each test gets a fresh
source database, a fresh target schema and a fresh Dagster instance.

Skipped unless SMOKE_MSSQL_HOST is set. To run locally:

    docker run -d --name smoke-mssql -e ACCEPT_EULA=Y -e 'MSSQL_SA_PASSWORD=Smoke_Test_Pw1!' \
        -p 14333:1433 mcr.microsoft.com/mssql/server:2022-latest
    docker run -d --name smoke-pg -e POSTGRES_PASSWORD=smoke -p 15432:5432 postgres:16-alpine

    SMOKE_MSSQL_HOST=localhost SMOKE_MSSQL_PORT=14333 SMOKE_PG_PORT=15432 \
        uv run --extra test --extra smoke pytest tests/test_smoke_sqlserver_postgres.py -v
"""

import os
import time
from urllib.parse import quote

import dagster as dg
import pytest
import yaml
from dagster.components.testing import create_defs_folder_sandbox

from rmow_dagster_sling import FULL_RELOAD_TAG, VERSION_KEY, SlingReplicationCollectionComponent, SqlServerChangeTracking

pytestmark = pytest.mark.skipif(not os.environ.get("SMOKE_MSSQL_HOST"), reason="SMOKE_MSSQL_HOST not set")

MSSQL_HOST = os.environ.get("SMOKE_MSSQL_HOST", "localhost")
MSSQL_PORT = int(os.environ.get("SMOKE_MSSQL_PORT", "1433"))
MSSQL_PASSWORD = os.environ.get("SMOKE_MSSQL_PASSWORD", "Smoke_Test_Pw1!")
PG_HOST = os.environ.get("SMOKE_PG_HOST", "localhost")
PG_PORT = int(os.environ.get("SMOKE_PG_PORT", "5432"))
PG_PASSWORD = os.environ.get("SMOKE_PG_PASSWORD", "smoke")
DATABASE = "smoke"

MSSQL_URL = f"sqlserver://sa:{quote(MSSQL_PASSWORD, safe='')}@{MSSQL_HOST}:{MSSQL_PORT}"
PG_URL = f"postgres://postgres:{quote(PG_PASSWORD, safe='')}@{PG_HOST}:{PG_PORT}/postgres?sslmode=disable"


# ---------------------------------------------------------------- database helpers


def mssql_connect(database, wait_seconds=180):
    import pytds

    deadline = time.monotonic() + wait_seconds
    while True:  # SQL Server takes a while to accept logins after the container starts
        try:
            return pytds.connect(MSSQL_HOST, database, "sa", MSSQL_PASSWORD, port=MSSQL_PORT, autocommit=True)
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(3)


def mssql(sql, database=DATABASE):
    with mssql_connect(database) as conn, conn.cursor() as cur:
        cur.execute(sql)


def pg(sql):
    import psycopg

    with psycopg.connect(host=PG_HOST, port=PG_PORT, user="postgres", password=PG_PASSWORD,
                         dbname="postgres", autocommit=True) as conn:
        cur = conn.execute(sql)
        return cur.fetchall() if cur.description else None


def target_columns(table):
    return [r[0] for r in pg(
        "select column_name from information_schema.columns "
        f"where table_schema = 'landing' and table_name = '{table}' order by ordinal_position"
    )]


# ---------------------------------------------------------------- harness


class SmokeComponent(SlingReplicationCollectionComponent):
    """The real component, with a swappable Change Tracking reader so tests can commit mid-run."""

    source = SqlServerChangeTracking()

    def build_source(self):
        return type(self).source


class Smoke:
    """Source tables, the replication.yaml streams for them, and one Dagster instance that keeps
    state across runs. Each run writes defs.yaml + replication.yaml and loads the component.

    Connections are the SMOKE_MSSQL / SMOKE_PG environment variables (Sling reads connections
    from the environment), so a test can point one at the wrong database.
    """

    def __init__(self):
        self.streams: dict[str, dict] = {}
        self.instance = dg.DagsterInstance.ephemeral()
        self.source = SqlServerChangeTracking()

    def create_table(self, table, ddl, primary_key, columns, *, track=True, **stream_options):
        """Create a source table (with Change Tracking unless track=False) and add its stream.

        The stream lists its columns in `select` unless stream_options overrides it; select=None
        leaves `select` out, so the columns are read from the table on each run.
        """
        name = table.split(".")[1]
        mssql(f"create table {table} ({ddl}, constraint pk_{name} primary key ({', '.join(primary_key)}))")
        if track:
            mssql(f"alter table {table} enable change_tracking")
        self.streams[table] = {
            "object": f"landing.{table.replace('.', '__').lower()}",
            "primary_key": primary_key,
            "select": [*primary_key, *columns],
            "meta": {"change_tracking": True},
            **stream_options,
        }
        if self.streams[table]["select"] is None:
            del self.streams[table]["select"]

    def run(self, tags=None, expect_success=True):
        SmokeComponent.source = self.source
        defs_yaml = {
            "type": "test_smoke_sqlserver_postgres.SmokeComponent",
            "attributes": {"replications": [{"path": "replication.yaml"}]},
        }
        replication = {"source": "SMOKE_MSSQL", "target": "SMOKE_PG", "streams": self.streams}
        with create_defs_folder_sandbox() as sandbox:
            path = sandbox.defs_folder_path / "smoke"
            path.mkdir()
            (path / "defs.yaml").write_text(yaml.safe_dump(defs_yaml))
            (path / "replication.yaml").write_text(yaml.safe_dump(replication))
            with sandbox.load_component_and_build_defs(defs_path=path) as (_, defs):
                result = defs.resolve_implicit_global_asset_job_def().execute_in_process(
                    instance=self.instance, tags=tags or {}, raise_on_error=False
                )
        if expect_success is not None:
            assert result.success == expect_success, self.failures(result) or "run unexpectedly succeeded"
        return result

    def md(self, table):
        """Latest materialization metadata for a source table, or None if it never materialized."""
        key = dg.AssetKey(["target", *self.streams[table]["object"].split(".")])  # dagster-sling's default
        entry = self.instance.get_latest_materialization_event(key)
        if entry is None:
            return None
        md = entry.asset_materialization.metadata
        previous = md["change_tracking_previous_version"].value
        return {
            "mode": md["change_tracking_mode"].text,
            "version": md[VERSION_KEY].value,
            "previous": previous,
            "rows": self.rows_since(table, previous),
        }

    def rows_since(self, table, version):
        """Target rows whose change_version is newer than `version`: what the last run loaded."""
        target = self.streams[table]["object"]
        if pg(f"select to_regclass('{target}')")[0][0] is None:
            return 0
        return pg(f"select count(*) from {target} where change_version > {version}")[0][0]

    @staticmethod
    def failures(result):
        return "\n".join(
            e.step_failure_data.error.message for e in result.get_step_failure_events() if e.step_failure_data.error
        )


@pytest.fixture
def smoke(monkeypatch):
    mssql(f"""
        if db_id('{DATABASE}') is not null
        begin
            alter database [{DATABASE}] set single_user with rollback immediate;
            drop database [{DATABASE}];
        end
        create database [{DATABASE}];
        alter database [{DATABASE}] set change_tracking = on (change_retention = 2 days, auto_cleanup = on);
    """, database="master")
    pg("drop schema if exists landing cascade")
    # The database goes in ?database=, not the path (a path segment is an instance name).
    monkeypatch.setenv("SMOKE_MSSQL", f"{MSSQL_URL}?database={DATABASE}&encrypt=disable")
    monkeypatch.setenv("SMOKE_PG", PG_URL)
    return Smoke()


@pytest.fixture
def jobs(smoke):
    """dbo.JOBS: composite key, three rows."""
    smoke.create_table(
        "dbo.JOBS", "id int not null, job_date date not null, col_a varchar(20), col_b int",
        ["id", "job_date"], ["col_a", "col_b"],
    )
    mssql("insert dbo.JOBS values (1, '2026-12-01', 'a', 10), (2, '2026-12-02', 'b', 20), (3, '2026-12-03', 'c', 30)")
    return lambda: pg("select id, job_date::text, col_a, col_b, change_op from landing.dbo__jobs order by id, job_date")


@pytest.fixture
def cases(smoke):
    """dbo.CASES: single-column key, two rows."""
    smoke.create_table("dbo.CASES", "case_id int not null, status varchar(20)", ["case_id"], ["status"])
    mssql("insert dbo.CASES values (10, 'open'), (11, 'open')")
    return lambda: pg("select case_id, status, change_op from landing.dbo__cases order by case_id")


# ---------------------------------------------------------------- run paths


def test_first_run_snapshots_every_table(smoke, jobs, cases):
    smoke.run()
    for table, rows in (("dbo.JOBS", 3), ("dbo.CASES", 2)):
        md = smoke.md(table)
        assert md["mode"] == "full-refresh" and md["previous"] == -1 and md["rows"] == rows
    assert jobs() == [
        (1, "2026-12-01", "a", 10, "I"),
        (2, "2026-12-02", "b", 20, "I"),
        (3, "2026-12-03", "c", 30, "I"),
    ]
    assert cases() == [(10, "open", "I"), (11, "open", "I")]
    assert target_columns("dbo__jobs") == [
        "id", "job_date", "col_a", "col_b", "change_op", "change_version",
    ]
    # snapshot rows carry the version the snapshot started from
    version = smoke.md("dbo.JOBS")["version"]
    assert pg("select distinct change_version from landing.dbo__jobs") == [(version,)]


def test_incremental_merges_inserts_updates_and_soft_deletes(smoke, jobs, cases):
    smoke.run()
    snapshot_version = smoke.md("dbo.JOBS")["version"]

    mssql("""
        insert dbo.JOBS values (4, '2025-12-10', 'late', 40);  -- a year-old business date
        update dbo.JOBS set col_a = 'a2' where id = 1;
        delete dbo.JOBS where id = 2;
        update dbo.CASES set status = 'closed' where case_id = 10;
    """)
    smoke.run()

    md = smoke.md("dbo.JOBS")
    assert md["mode"] == "incremental" and md["rows"] == 3
    assert md["previous"] == snapshot_version and md["version"] > snapshot_version
    assert jobs() == [
        (1, "2026-12-01", "a2", 10, "U"),
        (2, "2026-12-02", None, None, "D"),  # soft delete: key kept, data columns null
        (3, "2026-12-03", "c", 30, "I"),     # untouched snapshot row
        (4, "2025-12-10", "late", 40, "I"),
    ]
    assert cases() == [(10, "closed", "U"), (11, "open", "I")]
    # change rows carry their own CT version, newer than the snapshot
    assert pg("select change_version from landing.dbo__jobs where id = 1")[0][0] > snapshot_version


def test_run_with_no_changes_loads_nothing(smoke, jobs):
    smoke.run()
    before = jobs()
    version = smoke.md("dbo.JOBS")["version"]

    smoke.run()

    md = smoke.md("dbo.JOBS")
    assert md == {"mode": "incremental", "version": version, "previous": version, "rows": 0}
    assert jobs() == before


def test_full_reload_tag_rebuilds_the_table_and_drops_soft_deletes(smoke, jobs):
    smoke.run()
    mssql("delete dbo.JOBS where id = 2; update dbo.JOBS set col_a = 'a2' where id = 1")
    smoke.run()
    assert len(jobs()) == 3  # includes the soft-deleted row

    smoke.run({FULL_RELOAD_TAG: "true"})

    assert smoke.md("dbo.JOBS")["mode"] == "full-refresh"
    assert jobs() == [(1, "2026-12-01", "a2", 10, "I"), (3, "2026-12-03", "c", 30, "I")]

    # incremental runs resume from the reload's version
    mssql("update dbo.JOBS set col_b = 31 where id = 3")
    smoke.run()
    assert smoke.md("dbo.JOBS")["mode"] == "incremental"
    assert jobs()[-1] == (3, "2026-12-03", "c", 31, "U")


def test_full_reload_tag_is_case_insensitive_and_other_values_are_ignored(smoke, jobs):
    smoke.run()
    smoke.run({FULL_RELOAD_TAG: "false"})
    assert smoke.md("dbo.JOBS")["mode"] == "incremental"
    smoke.run({FULL_RELOAD_TAG: "TRUE"})
    assert smoke.md("dbo.JOBS")["mode"] == "full-refresh"


def test_retention_exceeded_fails_that_table_only_and_full_reload_recovers(smoke, jobs, cases):
    smoke.run()
    jobs_version = smoke.md("dbo.JOBS")["version"]

    # A change is made, then its history is discarded before the next run (re-enabling Change
    # Tracking does this, the same as cleanup past retention). The run can't see that change.
    mssql("""
        update dbo.JOBS set col_a = 'lost?' where id = 1;
        alter table dbo.JOBS disable change_tracking;
        alter table dbo.JOBS enable change_tracking;
        insert dbo.CASES values (12, 'new');
    """)
    result = smoke.run(expect_success=False)

    assert "older than the oldest retained version" in smoke.failures(result)
    assert FULL_RELOAD_TAG in smoke.failures(result)
    assert smoke.md("dbo.JOBS")["version"] == jobs_version     # not advanced
    assert cases()[-1] == (12, "new", "I")                      # the other table still loaded

    smoke.run({FULL_RELOAD_TAG: "true"})
    assert jobs()[0] == (1, "2026-12-01", "lost?", 10, "I")
    smoke.run()  # and back to normal incremental runs
    assert smoke.md("dbo.JOBS")["mode"] == "incremental"


def test_sling_failure_does_not_advance_the_version_and_the_next_run_retries(smoke, jobs):
    smoke.run()
    version = smoke.md("dbo.JOBS")["version"]

    mssql("insert dbo.JOBS values (4, '2026-12-04', 'd', 40)")
    mssql("exec sp_rename 'dbo.JOBS.col_b', 'col_b_renamed', 'COLUMN'")  # the changes query now fails
    smoke.run(expect_success=False)
    assert smoke.md("dbo.JOBS")["version"] == version

    mssql("exec sp_rename 'dbo.JOBS.col_b_renamed', 'col_b', 'COLUMN'")
    smoke.run()
    assert smoke.md("dbo.JOBS")["previous"] == version
    assert jobs()[-1] == (4, "2026-12-04", "d", 40, "I")


def test_table_without_change_tracking_fails_with_a_clear_message(smoke, cases):
    smoke.create_table("dbo.UNTRACKED", "id int not null, v int", ["id"], ["v"], track=False)

    result = smoke.run(expect_success=False)

    message = smoke.failures(result)
    assert "Change Tracking is not enabled on dbo.UNTRACKED" in message
    assert smoke.md("dbo.UNTRACKED") is None
    assert smoke.md("dbo.CASES")["mode"] == "full-refresh"  # the other table still loaded


def test_connection_to_the_wrong_database_fails_with_a_hint(smoke, monkeypatch, cases):
    # Database in the URL path is read as an instance name, so this lands in master.
    monkeypatch.setenv("SMOKE_MSSQL", f"{MSSQL_URL}/{DATABASE}?encrypt=disable")

    result = smoke.run(expect_success=False)

    assert "?database=" in smoke.failures(result)


# ---------------------------------------------------------------- Change Tracking edge cases


def test_changes_committed_during_a_run_are_left_for_the_next_run(smoke, jobs):
    smoke.run()

    class CommitDuringRun(SqlServerChangeTracking):
        """Commits a change right after the run captures the current version."""

        def get_versions(self, spec):
            versions = super().get_versions(spec)
            mssql("update dbo.JOBS set col_a = 'mid-run' where id = 1")
            return versions

    smoke.source = CommitDuringRun()
    mssql("update dbo.JOBS set col_a = 'before' where id = 2")
    smoke.run()
    captured = smoke.md("dbo.JOBS")["version"]
    assert jobs()[0][2] == "a"            # the mid-run change is not loaded...
    assert jobs()[1][2] == "before"

    smoke.source = SqlServerChangeTracking()
    smoke.run()
    assert smoke.md("dbo.JOBS")["previous"] == captured
    assert jobs()[0][2:] == ("mid-run", 10, "U")  # ...it's picked up by the next run


def test_change_committed_during_a_snapshot_is_reloaded_without_duplicates(smoke, jobs):
    class CommitDuringSnapshot(SqlServerChangeTracking):
        def get_versions(self, spec):
            versions = super().get_versions(spec)
            mssql("insert dbo.JOBS values (4, '2026-12-04', 'd', 40)")
            return versions

    smoke.source = CommitDuringSnapshot()
    smoke.run()
    assert len(jobs()) == 4  # the snapshot already sees the new row

    smoke.source = SqlServerChangeTracking()
    smoke.run()
    assert smoke.md("dbo.JOBS")["rows"] == 1  # it's merged again, harmlessly
    assert jobs() == [
        (1, "2026-12-01", "a", 10, "I"),
        (2, "2026-12-02", "b", 20, "I"),
        (3, "2026-12-03", "c", 30, "I"),
        (4, "2026-12-04", "d", 40, "I"),
    ]


def test_several_updates_between_runs_arrive_as_one_row_with_the_latest_values(smoke, jobs):
    smoke.run()
    mssql("""
        update dbo.JOBS set col_a = 'x1' where id = 1;
        update dbo.JOBS set col_a = 'x2' where id = 1;
        update dbo.JOBS set col_a = 'x3', col_b = 11 where id = 1;
    """)
    smoke.run()
    assert smoke.md("dbo.JOBS")["rows"] == 1
    assert jobs()[0] == (1, "2026-12-01", "x3", 11, "U")


def test_insert_then_update_between_runs_arrives_as_an_insert(smoke, jobs):
    smoke.run()
    mssql("insert dbo.JOBS values (4, '2026-12-04', 'd', 40); update dbo.JOBS set col_a = 'd2' where id = 4")
    smoke.run()
    assert jobs()[-1] == (4, "2026-12-04", "d2", 40, "I")


def test_insert_then_delete_between_runs_leaves_a_tombstone(smoke, jobs):
    smoke.run()
    mssql("insert dbo.JOBS values (4, '2026-12-04', 'd', 40); delete dbo.JOBS where id = 4")
    smoke.run()
    # CT reports a delete for a key the target never saw; it lands as a soft-deleted row
    assert jobs()[-1] == (4, "2026-12-04", None, None, "D")


def test_delete_then_reinsert_between_runs_arrives_as_an_update(smoke, jobs):
    smoke.run()
    mssql("delete dbo.JOBS where id = 1; insert dbo.JOBS values (1, '2026-12-01', 'back', 99)")
    smoke.run()
    assert jobs()[0] == (1, "2026-12-01", "back", 99, "U")


def test_empty_source_table_creates_the_target_on_the_first_change(smoke):
    smoke.create_table("dbo.EMPTY", "id int not null, v int", ["id"], ["v"])
    smoke.run()
    assert smoke.md("dbo.EMPTY")["mode"] == "full-refresh" and smoke.md("dbo.EMPTY")["rows"] == 0
    assert target_columns("dbo__empty") == []  # Sling creates no table for an empty stream

    mssql("insert dbo.EMPTY values (1, 1)")
    smoke.run()
    assert smoke.md("dbo.EMPTY")["mode"] == "incremental"
    assert pg("select id, v, change_op from landing.dbo__empty") == [(1, 1, "I")]


def test_column_casing_target_option(smoke):
    smoke.create_table(
        "dbo.STAFF", "StaffId int not null, FirstName varchar(20)", ["StaffId"], ["FirstName"],
        target_options={"column_casing": "snake"},
    )
    mssql("insert dbo.STAFF values (1, 'Ana')")
    smoke.run()
    assert target_columns("dbo__staff") == ["staff_id", "first_name", "change_op", "change_version"]


def test_primary_key_update_arrives_as_delete_of_old_key_and_insert_of_new(smoke, jobs):
    smoke.run()
    mssql("update dbo.JOBS set id = 30 where id = 3")
    smoke.run()
    rows = jobs()
    assert (3, "2026-12-03", None, None, "D") in rows
    assert (30, "2026-12-03", "c", 30, "I") in rows


def test_dropped_target_table_only_gets_new_changes_until_a_full_reload(smoke, jobs):
    # Documented in the README: an incremental run doesn't notice the target is gone.
    smoke.run()
    pg("drop table landing.dbo__jobs")
    mssql("update dbo.JOBS set col_a = 'a2' where id = 1")

    smoke.run()
    assert jobs() == [(1, "2026-12-01", "a2", 10, "U")]

    smoke.run({FULL_RELOAD_TAG: "true"})
    assert len(jobs()) == 3


# ---------------------------------------------------------------- table shapes and options


def test_key_only_table(smoke):
    smoke.create_table("dbo.LINKS", "a_id int not null, b_id int not null", ["a_id", "b_id"], [])
    mssql("insert dbo.LINKS values (1, 1), (1, 2)")
    smoke.run()
    mssql("delete dbo.LINKS where b_id = 1; insert dbo.LINKS values (2, 2)")
    smoke.run()
    assert pg("select a_id, b_id, change_op from landing.dbo__links order by 1, 2") == [
        (1, 1, "D"), (1, 2, "I"), (2, 2, "I"),
    ]


def test_explicit_target_object(smoke):
    smoke.create_table(
        "dbo.ORDERS", "order_id int not null, total int", ["order_id"], ["total"],
        object="landing.orders_custom",
    )
    mssql("insert dbo.ORDERS values (1, 100)")
    smoke.run()
    assert target_columns("orders_custom") == ["order_id", "total", "change_op", "change_version"]


def test_unlisted_columns_are_not_replicated(smoke):
    smoke.create_table(
        "dbo.PEOPLE", "person_id int not null, name varchar(50), ssn varchar(11)", ["person_id"], ["name"]
    )
    mssql("insert dbo.PEOPLE values (1, 'Ana', '123-45-6789')")
    smoke.run()
    mssql("update dbo.PEOPLE set ssn = '000-00-0000' where person_id = 1")
    smoke.run()
    assert target_columns("dbo__people") == ["person_id", "name", "change_op", "change_version"]
    # the row is still reported as changed, with the listed columns as they are
    assert pg("select person_id, name, change_op from landing.dbo__people") == [(1, "Ana", "U")]


# ---------------------------------------------------------------- select forms and schema drift


def test_stream_without_select_replicates_every_column(smoke):
    smoke.create_table(
        "dbo.WIDE", "Id int not null, Name varchar(20), Amount int", ["id"], [], select=None,
    )
    mssql("insert dbo.WIDE values (1, 'a', 10)")
    smoke.run()
    mssql("update dbo.WIDE set Amount = 11 where Id = 1")
    smoke.run()
    assert smoke.md("dbo.WIDE")["mode"] == "incremental"
    # data columns keep the source's casing; key columns keep primary_key's
    assert target_columns("dbo__wide") == ["id", "Name", "Amount", "change_op", "change_version"]
    assert pg('select id, "Name", "Amount", change_op from landing.dbo__wide') == [(1, "a", 11, "U")]


def test_select_exclusion_leaves_the_column_out(smoke):
    smoke.create_table(
        "dbo.PEOPLE", "person_id int not null, name varchar(50), ssn varchar(11)", ["person_id"], [],
        select=["-SSN"],
    )
    mssql("insert dbo.PEOPLE values (1, 'Ana', '123-45-6789')")
    smoke.run()
    mssql("update dbo.PEOPLE set name = 'Ana B' where person_id = 1")
    smoke.run()
    assert target_columns("dbo__people") == ["person_id", "name", "change_op", "change_version"]
    assert pg("select person_id, name, change_op from landing.dbo__people") == [(1, "Ana B", "U")]


def test_column_added_to_the_source_appears_on_the_next_incremental_run(smoke):
    smoke.create_table("dbo.GROWING", "id int not null, v int", ["id"], [], select=None)
    mssql("insert dbo.GROWING values (1, 10)")
    smoke.run()

    mssql("alter table dbo.GROWING add extra varchar(10)")
    mssql("insert dbo.GROWING values (2, 20, 'new')")
    smoke.run()

    assert smoke.md("dbo.GROWING")["mode"] == "incremental"
    assert target_columns("dbo__growing") == ["id", "v", "change_op", "change_version", "extra"]
    assert pg("select id, v, extra, change_op from landing.dbo__growing order by id") == [
        (1, 10, None, "I"),   # loaded before the column existed
        (2, 20, "new", "I"),
    ]


def test_column_dropped_from_the_source_is_null_in_new_rows(smoke):
    smoke.create_table("dbo.SHRINKING", "id int not null, v int, gone varchar(10)", ["id"], [], select=None)
    mssql("insert dbo.SHRINKING values (1, 10, 'x')")
    smoke.run()

    mssql("alter table dbo.SHRINKING drop column gone")
    mssql("insert dbo.SHRINKING values (2, 20)")
    smoke.run()

    assert smoke.md("dbo.SHRINKING")["mode"] == "incremental"
    assert "gone" in target_columns("dbo__shrinking")  # left in the target
    assert pg("select id, v, gone, change_op from landing.dbo__shrinking order by id") == [
        (1, 10, "x", "I"),
        (2, 20, None, "I"),
    ]


def test_bad_select_fails_the_run_listing_the_columns(smoke, cases):
    smoke.create_table("dbo.BAD", "id int not null, v int", ["id"], [], select=["-nope"])
    result = smoke.run(expect_success=False)
    message = smoke.failures(result)
    assert "excludes columns ['nope']" in message
    assert "Available columns: id, v" in message
    assert smoke.md("dbo.CASES")["mode"] == "full-refresh"  # the other table still loaded


def test_data_types_round_trip(smoke):
    smoke.create_table(
        "dbo.TYPES",
        "id bigint not null, amount decimal(12, 4), label nvarchar(50), flag bit, "
        "happened_at datetime2(3), day date, note varchar(max)",
        ["id"], ["amount", "label", "flag", "happened_at", "day", "note"],
    )
    mssql("insert dbo.TYPES values (9000000000, 1234.5678, N'Zoë ✓ 日本', 1, '2026-12-05 13:45:01.123', '2026-02-28', null)")
    smoke.run()
    mssql("update dbo.TYPES set amount = -0.0001, flag = 0 where id = 9000000000")
    smoke.run()
    assert pg(
        "select id, amount::text, label, flag::text, happened_at::text, day::text, note, change_op "
        "from landing.dbo__types"
    ) == [(9000000000, "-0.0001", "Zoë ✓ 日本", "false", "2026-12-05 13:45:01.123", "2026-02-28", None, "U")]


# ---------------------------------------------------------------- Dagster Component


def test_component_drop_in_with_change_tracking_and_plain_streams(smoke, monkeypatch, tmp_path):
    """The shipped component type, with connections only in defs.yaml and a plain stream alongside."""
    monkeypatch.delenv("SMOKE_MSSQL")
    monkeypatch.delenv("SMOKE_PG")
    mssql("create table dbo.JOBS (id int not null primary key, col_a varchar(20))")
    mssql("alter table dbo.JOBS enable change_tracking")
    mssql("insert dbo.JOBS values (1, 'a'), (2, 'b')")
    mssql("create table dbo.STATUS_CODES (code varchar(5) not null primary key, label varchar(20))")
    mssql("insert dbo.STATUS_CODES values ('O', 'open')")

    defs_yaml = {
        "type": "rmow_dagster_sling.SlingReplicationCollectionComponent",
        "attributes": {
            "connections": {
                "INLINE_MSSQL": {
                    "type": "sqlserver", "host": MSSQL_HOST, "port": MSSQL_PORT, "database": DATABASE,
                    "user": "sa", "password": MSSQL_PASSWORD, "encrypt": "disable",
                },
                "INLINE_PG": {
                    "type": "postgres", "host": PG_HOST, "port": PG_PORT, "database": "postgres",
                    "user": "postgres", "password": PG_PASSWORD, "sslmode": "disable",
                },
            },
            "replications": [{"path": "replication.yaml", "include_metadata": ["row_count"]}],
        },
    }
    replication = {
        "source": "INLINE_MSSQL",
        "target": "INLINE_PG",
        "streams": {
            "dbo.JOBS": {
                "object": "landing.dbo__jobs", "primary_key": ["id"], "select": ["id", "col_a"],
                "meta": {"change_tracking": True},
            },
            "dbo.STATUS_CODES": {"object": "landing.dbo__status_codes", "mode": "full-refresh"},
        },
    }
    with create_defs_folder_sandbox() as sandbox:
        path = sandbox.defs_folder_path / "dispatch"
        path.mkdir()
        (path / "defs.yaml").write_text(yaml.safe_dump(defs_yaml))
        (path / "replication.yaml").write_text(yaml.safe_dump(replication))
        with sandbox.load_component_and_build_defs(defs_path=path) as (_, defs):
            job = defs.resolve_implicit_global_asset_job_def()
            assert job.execute_in_process(instance=smoke.instance).success
            mssql("update dbo.JOBS set col_a = 'b2' where id = 2; delete dbo.JOBS where id = 1")
            assert job.execute_in_process(instance=smoke.instance).success

    md = smoke.instance.get_latest_materialization_event(
        dg.AssetKey(["target", "landing", "dbo__jobs"])
    ).asset_materialization.metadata
    assert md["change_tracking_mode"].text == "incremental"
    assert md["dagster/row_count"].value == 2
    assert pg("select id, col_a, change_op from landing.dbo__jobs order by id") == [(1, None, "D"), (2, "b2", "U")]
    assert pg("select code, label from landing.dbo__status_codes") == [("O", "open")]
