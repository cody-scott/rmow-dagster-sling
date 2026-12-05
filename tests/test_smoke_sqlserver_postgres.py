"""Smoke test against real databases: SQL Server (Change Tracking) -> Postgres, through Dagster and Sling.

Nothing is faked. Skipped unless SMOKE_MSSQL_HOST is set. To run locally:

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

pytestmark = pytest.mark.skipif(not os.environ.get("SMOKE_MSSQL_HOST"), reason="SMOKE_MSSQL_HOST not set")

MSSQL_HOST = os.environ.get("SMOKE_MSSQL_HOST", "localhost")
MSSQL_PORT = int(os.environ.get("SMOKE_MSSQL_PORT", "1433"))
MSSQL_PASSWORD = os.environ.get("SMOKE_MSSQL_PASSWORD", "Smoke_Test_Pw1!")
PG_HOST = os.environ.get("SMOKE_PG_HOST", "localhost")
PG_PORT = int(os.environ.get("SMOKE_PG_PORT", "5432"))
PG_PASSWORD = os.environ.get("SMOKE_PG_PASSWORD", "smoke")
DATABASE = "smoke"


def mssql_connect(database="master", wait_seconds=180):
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


@pytest.fixture
def env(monkeypatch):
    from sling_change_tracking import VERSION_KEY, build_definitions, change_tracked_table

    mssql(f"""
        if db_id('{DATABASE}') is not null
        begin
            alter database [{DATABASE}] set single_user with rollback immediate;
            drop database [{DATABASE}];
        end
        create database [{DATABASE}];
        alter database [{DATABASE}] set change_tracking = on (change_retention = 2 days, auto_cleanup = on);
    """, database="master")
    mssql("""
        create table dbo.JOBS (id int not null, job_date date not null, col_a varchar(20), col_b int,
                               constraint pk_jobs primary key (id, job_date));
        create table dbo.CASES (case_id int not null primary key, status varchar(20));
        alter table dbo.JOBS enable change_tracking;
        alter table dbo.CASES enable change_tracking;
        insert dbo.JOBS values (1, '2026-12-01', 'a', 10), (2, '2026-12-02', 'b', 20), (3, '2026-12-03', 'c', 30);
        insert dbo.CASES values (10, 'open'), (11, 'open');
    """)
    pg("drop schema if exists landing cascade")

    # The database goes in ?database=, not the path (a path segment is an instance name).
    monkeypatch.setenv(
        "SMOKE_MSSQL",
        f"sqlserver://sa:{quote(MSSQL_PASSWORD, safe='')}@{MSSQL_HOST}:{MSSQL_PORT}"
        f"?database={DATABASE}&encrypt=disable",
    )
    monkeypatch.setenv(
        "SMOKE_PG",
        f"postgres://postgres:{quote(PG_PASSWORD, safe='')}@{PG_HOST}:{PG_PORT}/postgres?sslmode=disable",
    )

    common = dict(source_conn="SMOKE_MSSQL", target_conn="SMOKE_PG", target_schema="landing",
                  asset_key_prefix=["smoke"])
    specs = [
        change_tracked_table("dbo.JOBS", ["id", "job_date"], ["col_a", "col_b"], **common),
        change_tracked_table("dbo.CASES", ["case_id"], ["status"], **common),
    ]
    job = build_definitions(specs).resolve_implicit_global_asset_job_def()
    instance = dg.DagsterInstance.ephemeral()

    class Env:
        def run(self, tags=None):
            result = job.execute_in_process(instance=instance, tags=tags or {}, raise_on_error=False)
            assert result.success
            return {t: self.metadata(t) for t in ("jobs", "cases")}

        def metadata(self, table):
            entry = instance.get_latest_materialization_event(dg.AssetKey(["smoke", "dbo", table]))
            md = entry.asset_materialization.metadata
            return {
                "mode": md["change_tracking_mode"].text,
                "version": md[VERSION_KEY].value,
                "rows": md["rows_loaded"].value,
            }

        def jobs(self):
            return pg("select id, job_date::text, col_a, col_b, change_op from landing.dbo__jobs order by id")

        def cases(self):
            return pg("select case_id, status, change_op from landing.dbo__cases order by case_id")

    return Env()


def test_sqlserver_to_postgres_lifecycle(env):
    from sling_change_tracking import FULL_RELOAD_TAG

    # 1. first run: snapshot
    md = env.run()
    assert md["jobs"]["mode"] == "full-refresh" and md["jobs"]["rows"] == 3
    snapshot_version = md["jobs"]["version"]
    assert env.jobs() == [
        (1, "2026-12-01", "a", 10, "I"),
        (2, "2026-12-02", "b", 20, "I"),
        (3, "2026-12-03", "c", 30, "I"),
    ]
    assert env.cases() == [(10, "open", "I"), (11, "open", "I")]

    # 2. a year-old late row, an update and a delete: merged on the key, delete kept as a soft delete
    mssql("""
        insert dbo.JOBS values (4, '2025-12-10', 'late', 40);
        update dbo.JOBS set col_a = 'a2' where id = 1;
        delete dbo.JOBS where id = 2;
        update dbo.CASES set status = 'closed' where case_id = 10;
    """)
    md = env.run()
    assert md["jobs"]["mode"] == "incremental" and md["jobs"]["rows"] == 3
    assert md["jobs"]["version"] > snapshot_version
    assert env.jobs() == [
        (1, "2026-12-01", "a2", 10, "U"),
        (2, "2026-12-02", None, None, "D"),
        (3, "2026-12-03", "c", 30, "I"),
        (4, "2025-12-10", "late", 40, "I"),
    ]
    assert env.cases() == [(10, "closed", "U"), (11, "open", "I")]

    # 3. no source changes: nothing loaded, target unchanged
    before = env.jobs()
    md = env.run()
    assert md["jobs"]["mode"] == "incremental" and md["jobs"]["rows"] == 0
    assert env.jobs() == before

    # 4. forced full reload: table rebuilt from the source, soft-deleted row gone
    md = env.run({FULL_RELOAD_TAG: "true"})
    assert md["jobs"]["mode"] == "full-refresh"
    assert env.jobs() == [
        (1, "2026-12-01", "a2", 10, "I"),
        (3, "2026-12-03", "c", 30, "I"),
        (4, "2025-12-10", "late", 40, "I"),
    ]
    assert pg(
        "select count(*) from information_schema.columns "
        "where table_schema = 'landing' and table_name = 'dbo__jobs' and column_name = '_sling_loaded_at'"
    ) == [(1,)]
