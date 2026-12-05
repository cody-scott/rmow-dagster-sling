"""End to end through Dagster and the real Sling binary, with SQLite standing in for SQL Server.

Only the SQL Server-specific parts (version lookup and the two SQL builders) are faked.
Each fake source table has a `ver` column that plays the role of the CT version, and the
`change_tracking_meta` table holds each table's min valid version.
"""

import sqlite3

import dagster as dg
import pytest

from sling_change_tracking import (
    FULL_RELOAD_TAG,
    VERSION_KEY,
    ChangeTrackingVersions,
    SqlServerChangeTracking,
    build_definitions,
    change_tracked_table,
)
from sling import Connection


class FakeSqliteChangeTracking(SqlServerChangeTracking):
    def get_versions(self, spec):
        name = spec.table_name.lower()
        row = Connection(spec.source_conn).exec(
            f"select (select max(ver) from {name}) as cur, "
            f"(select min_valid from change_tracking_meta where tbl = '{name}') as mv"
        )[0]
        return ChangeTrackingVersions(int(row["cur"]), int(row["mv"]))

    def snapshot_sql(self, spec, current_version):
        cols = ", ".join([*spec.primary_key, *spec.columns])
        return (
            f"select {cols}, 'I' as change_op, {current_version} as change_version "
            f"from {spec.table_name.lower()}"
        )

    def changes_sql(self, spec, last_version, current_version):
        cols = ", ".join([*spec.primary_key, *spec.columns])
        return (
            f"select {cols}, 'U' as change_op, ver as change_version "
            f"from {spec.table_name.lower()} where ver > {last_version} and ver <= {current_version}"
        )


@pytest.fixture
def env(tmp_path, monkeypatch):
    src, tgt = tmp_path / "src.db", tmp_path / "tgt.db"
    monkeypatch.setenv("CHANGE_TRACKING_TEST_SRC", f"sqlite://{src}")
    monkeypatch.setenv("CHANGE_TRACKING_TEST_TGT", f"sqlite://{tgt}")

    db = sqlite3.connect(src)
    db.execute("create table jobs (id int, job_date text, col_a text, ver int)")
    db.execute("create table cases (case_id int, status text, ver int)")
    db.execute("create table change_tracking_meta (tbl text, min_valid int)")
    db.executemany("insert into change_tracking_meta values (?, ?)", [("jobs", 1), ("cases", 1)])
    db.executemany(
        "insert into jobs values (?, ?, ?, ?)",
        [(1, "2026-12-01", "a", 1), (2, "2026-12-02", "b", 2), (3, "2026-12-03", "c", 3)],
    )
    db.executemany("insert into cases values (?, ?, ?)", [(10, "open", 1)])
    db.commit()

    common = dict(
        source_conn="CHANGE_TRACKING_TEST_SRC", target_conn="CHANGE_TRACKING_TEST_TGT",
        target_schema="main", asset_key_prefix=["test"],
    )
    specs = [
        change_tracked_table("dbo.JOBS", ["id", "job_date"], ["col_a"], **common),
        change_tracked_table("dbo.CASES", ["case_id"], ["status"], **common),
    ]
    defs = build_definitions(specs, cron_schedule="0 * * * *", source=FakeSqliteChangeTracking())
    job = defs.resolve_implicit_global_asset_job_def()
    instance = dg.DagsterInstance.ephemeral()

    class Env:
        source = db

        def run(self, tags=None):
            return job.execute_in_process(instance=instance, tags=tags or {}, raise_on_error=False)

        def version(self, table):
            entry = instance.get_latest_materialization_event(dg.AssetKey(["test", "dbo", table]))
            return entry.asset_materialization.metadata[VERSION_KEY].value

        def mode(self, table):
            entry = instance.get_latest_materialization_event(dg.AssetKey(["test", "dbo", table]))
            return entry.asset_materialization.metadata["change_tracking_mode"].text

        def target(self, sql):
            return sqlite3.connect(tgt).execute(sql).fetchall()

    yield Env()
    db.close()


def test_definitions_have_one_asset_per_table_and_a_schedule(env):
    defs = build_definitions(
        [
            change_tracked_table("dbo.A", ["id"], [], source_conn="S", target_conn="T", target_schema="raw"),
            change_tracked_table("dbo.B", ["id"], [], source_conn="S", target_conn="T", target_schema="raw"),
        ],
        cron_schedule="0 * * * *",
    )
    keys = {k.to_user_string() for k in defs.resolve_asset_graph().get_all_asset_keys()}
    assert keys == {"dbo/a", "dbo/b"}
    assert defs.resolve_schedule_def("change_tracking_schedule").cron_schedule == "0 * * * *"


def test_full_lifecycle(env):
    # 1. first run: snapshot of both tables
    assert env.run().success
    assert env.mode("jobs") == "full-refresh" and env.version("jobs") == 3
    assert env.target("select count(*) from dbo__jobs") == [(3,)]
    assert env.target("select count(*) from dbo__cases") == [(1,)]

    # 2. a year-old late row and an update arrive: merged, no duplicates
    env.source.execute("insert into jobs values (4, '2025-12-10', 'late', 4)")
    env.source.execute("update jobs set col_a = 'b2', ver = 5 where id = 2")
    env.source.commit()
    assert env.run().success
    assert env.mode("jobs") == "incremental" and env.version("jobs") == 5
    assert env.target("select id, col_a from dbo__jobs order by id") == [
        (1, "a"), (2, "b2"), (3, "c"), (4, "late"),
    ]

    # 3. no changes: still succeeds, version unchanged
    assert env.run().success
    assert env.version("jobs") == 5

    # 4. retention exceeded on one table: that table fails, the other still loads
    env.source.execute("update change_tracking_meta set min_valid = 99 where tbl = 'jobs'")
    env.source.execute("insert into cases values (11, 'new', 2)")
    env.source.commit()
    result = env.run()
    assert not result.success
    assert env.version("jobs") == 5
    assert env.version("cases") == 2
    assert env.target("select count(*) from dbo__cases") == [(2,)]

    # 5. full reload tag recovers
    assert env.run(tags={FULL_RELOAD_TAG: "true"}).success
    assert env.mode("jobs") == "full-refresh"
    assert env.target("select count(*) from dbo__jobs") == [(4,)]

    # loaded-at column is added by default
    columns = [row[1] for row in env.target("pragma table_info(dbo__jobs)")]
    assert columns == ["id", "job_date", "col_a", "change_op", "change_version", "_sling_loaded_at"]


def test_sling_failure_does_not_advance_the_version(env, monkeypatch):
    assert env.run().success
    assert env.version("jobs") == 3

    env.source.execute("insert into jobs values (4, '2026-12-04', 'd', 4)")
    env.source.commit()
    monkeypatch.setattr(FakeSqliteChangeTracking, "changes_sql", lambda *a: "select nope from missing")
    assert not env.run().success
    assert env.version("jobs") == 3          # unchanged, so the next run retries the same changes
