"""ChangeTrackingComponent: a drop-in for dagster_sling.SlingReplicationCollectionComponent."""

import sqlite3
import textwrap
from contextlib import contextmanager
from pathlib import Path

import dagster as dg
import pytest
import yaml
from dagster.components.testing import create_defs_folder_sandbox
from dagster_sling import SlingReplicationCollectionComponent

from sling import Connection

from sling_change_tracking import (
    FULL_RELOAD_TAG,
    VERSION_KEY,
    ChangeTrackingComponent,
    ChangeTrackingVersions,
    SqlServerChangeTracking,
)

DAGSTER_SLING_TYPE = "dagster_sling.SlingReplicationCollectionComponent"
CHANGE_TRACKING_TYPE = "sling_change_tracking.ChangeTrackingComponent"


class FakeSqliteChangeTracking(SqlServerChangeTracking):
    """'Change Tracking' read from SQLite, so these tests run through Dagster and real Sling
    without SQL Server. Only the SQL Server-specific parts are faked.

    Each fake source table has a `ver` column that plays the role of the CT version, and the
    `change_tracking_meta` table holds each table's min valid version.
    """

    def get_versions(self, spec):
        name = spec.table_name.lower()
        row = Connection(spec.source_conn).exec(
            f"select (select max(ver) from {name}) as cur, "
            f"(select min_valid from change_tracking_meta where tbl = '{name}') as mv"
        )[0]
        return ChangeTrackingVersions(int(row["cur"]), int(row["mv"]))

    def get_columns(self, spec):
        rows = Connection(spec.source_conn).exec(
            f"select name from pragma_table_info('{spec.table_name.lower()}') order by cid"
        )
        return [row["name"] for row in rows if row["name"] != "ver"]  # `ver` is the fake's CT version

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


class FakeComponent(ChangeTrackingComponent):
    """Reads 'Change Tracking' from SQLite, so tests run without SQL Server."""

    def build_source(self):
        return FakeSqliteChangeTracking()


FAKE_TYPE = "test_component.FakeComponent"


@contextmanager
def load(component_type, attributes, files):
    with create_defs_folder_sandbox() as sandbox:
        defs_path = sandbox.defs_folder_path / "sling"
        defs_path.mkdir()
        for name, text in files.items():
            (defs_path / name).write_text(textwrap.dedent(text))
        (defs_path / "defs.yaml").write_text(yaml.safe_dump({"type": component_type, "attributes": attributes}))
        with sandbox.load_component_and_build_defs(defs_path=defs_path) as loaded:
            yield loaded


def asset_specs(defs):
    return {spec.key: spec for assets_def in defs.assets for spec in assets_def.specs}


def op_names(defs):
    return sorted(assets_def.op.name for assets_def in defs.assets)


PLAIN_REPLICATION = """
    source: SRC
    target: TGT
    defaults:
      mode: full-refresh
      object: main.{stream_table}_copy
      meta:
        dagster:
          group: raw
    streams:
      main.customers:
      main.orders:
        meta:
          dagster:
            asset_key: custom.orders
            description: Orders
"""


def test_same_files_give_the_same_assets_as_dagster_sling_with_one_op_per_stream(tmp_path):
    attributes = {
        "connections": {
            "SRC": {"type": "sqlite", "instance": str(tmp_path / "src.db")},
            "TGT": {"type": "sqlite", "instance": str(tmp_path / "tgt.db")},
        },
        "replications": [{
            "path": "replication.yaml",
            "op": {"tags": {"team": "data"}},
            "translation": {"tags": {"source": "sqlite"}},
        }],
    }
    files = {"replication.yaml": PLAIN_REPLICATION}
    with load(DAGSTER_SLING_TYPE, attributes, files) as (sling_component, sling_defs):
        expected = asset_specs(sling_defs)
        assert op_names(sling_defs) == ["replication"]
    with load(CHANGE_TRACKING_TYPE, attributes, files) as (component, defs):
        actual = asset_specs(defs)
        assert isinstance(component, SlingReplicationCollectionComponent)
        assert op_names(defs) == ["replication__main_customers", "replication__main_orders"]
        assert all(assets_def.op.tags.get("team") == "data" for assets_def in defs.assets)

    assert set(actual) == set(expected) == {dg.AssetKey(["target", "main", "customers"]), dg.AssetKey(["custom", "orders"])}
    for key, spec in expected.items():
        assert actual[key].group_name == spec.group_name == "raw"
        assert actual[key].description == spec.description
        assert actual[key].tags == spec.tags
        assert actual[key].deps == spec.deps
        assert actual[key].kinds == spec.kinds


MIXED_REPLICATION = """
    source: SRC
    target: TGT
    defaults:
      mode: full-refresh
      object: main.{stream_schema}__{stream_table}
    streams:
      main.customers:
      dbo.JOBS:
        primary_key: [id]
        select: [id, col_a]
        meta:
          change_tracking: true
          dagster:
            group: change_tracking
"""


@pytest.fixture
def sqlite_dbs(tmp_path):
    src, tgt = tmp_path / "src.db", tmp_path / "tgt.db"
    db = sqlite3.connect(src)
    db.execute("create table customers (id int, name text)")
    db.execute("insert into customers values (1, 'acme')")
    db.execute("create table jobs (id int, col_a text, ver int)")
    db.execute("create table change_tracking_meta (tbl text, min_valid int)")
    db.execute("insert into change_tracking_meta values ('jobs', 1)")
    db.executemany("insert into jobs values (?, ?, ?)", [(1, "a", 1), (2, "b", 2)])
    db.commit()
    yield src, tgt, db
    db.close()


def test_change_tracking_and_plain_streams_run_side_by_side(sqlite_dbs):
    src, tgt, db = sqlite_dbs
    attributes = {
        "connections": {
            "SRC": {"type": "sqlite", "instance": str(src)},
            "TGT": {"type": "sqlite", "instance": str(tgt)},
        },
        "replications": [{"path": "replication.yaml", "include_metadata": ["row_count"]}],
    }
    with load(FAKE_TYPE, attributes, {"replication.yaml": MIXED_REPLICATION}) as (_, defs):
        jobs_key = dg.AssetKey(["target", "dbo", "jobs"])
        specs = asset_specs(defs)
        assert set(specs) == {dg.AssetKey(["target", "main", "customers"]), jobs_key}
        assert specs[jobs_key].group_name == "change_tracking"
        assert specs[jobs_key].metadata["change_tracking/primary_key"] == "id"
        assert op_names(defs) == ["replication__dbo_jobs", "replication__main_customers"]

        job = defs.resolve_implicit_global_asset_job_def()
        instance = dg.DagsterInstance.ephemeral()

        def metadata():
            return instance.get_latest_materialization_event(jobs_key).asset_materialization.metadata

        # first run: snapshot of the Change Tracking stream, plain copy of the other
        assert job.execute_in_process(instance=instance).success
        assert metadata()[VERSION_KEY].value == 2
        assert metadata()["change_tracking_mode"].text == "full-refresh"
        assert metadata()["dagster/row_count"].value == 2
        target = sqlite3.connect(tgt)
        assert target.execute("select id, name from main__customers").fetchall() == [(1, "acme")]

        # second run: only the change is merged
        db.execute("update jobs set col_a = 'b2', ver = 3 where id = 2")
        db.commit()
        assert job.execute_in_process(instance=instance).success
        assert metadata()[VERSION_KEY].value == 3
        assert metadata()["change_tracking_mode"].text == "incremental"
        assert metadata()["change_tracking_previous_version"].value == 2
        assert target.execute("select id, col_a, change_op from dbo__jobs order by id").fetchall() == [
            (1, "a", "I"), (2, "b2", "U"),
        ]


def test_one_stream_failing_does_not_stop_the_others(sqlite_dbs):
    src, tgt, db = sqlite_dbs
    db.execute("update change_tracking_meta set min_valid = 99")  # Change Tracking stream must fail
    db.commit()
    attributes = {
        "connections": {
            "SRC": {"type": "sqlite", "instance": str(src)},
            "TGT": {"type": "sqlite", "instance": str(tgt)},
        },
        "replications": [{"path": "replication.yaml"}],
    }
    with load(FAKE_TYPE, attributes, {"replication.yaml": MIXED_REPLICATION}) as (_, defs):
        instance = dg.DagsterInstance.ephemeral()
        job = defs.resolve_implicit_global_asset_job_def()
        assert job.execute_in_process(instance=instance).success  # first run snapshots, ignores retention
        db.execute("insert into customers values (2, 'globex')")
        db.commit()
        result = job.execute_in_process(instance=instance, raise_on_error=False)
        assert not result.success
        assert [e.step_key for e in result.get_step_failure_events()] == ["replication__dbo_jobs"]
        assert sqlite3.connect(tgt).execute("select count(*) from main__customers").fetchall() == [(2,)]


def test_change_tracking_in_defaults_applies_to_every_stream():
    from sling_change_tracking.component import is_change_tracking_stream

    replication = {
        "defaults": {"meta": {"change_tracking": True}},
        "streams": {"dbo.A": None, "dbo.B": {"meta": {"change_tracking": False}}},
    }
    assert is_change_tracking_stream(replication, "dbo.A")
    assert not is_change_tracking_stream(replication, "dbo.B")


def load_error(replication):
    attributes = {"replications": [{"path": "replication.yaml"}]}
    with pytest.raises(Exception) as error:
        with load(CHANGE_TRACKING_TYPE, attributes, {"replication.yaml": replication}):
            pass
    return str(error.value) + str(error.value.__cause__)


def test_change_tracking_stream_without_primary_key_is_rejected():
    message = load_error("""
        source: SRC
        target: TGT
        streams:
          dbo.JOBS:
            select: [id, status]
            object: main.jobs
            meta: {change_tracking: true}
    """)
    assert "'dbo.JOBS'" in message
    assert "need primary_key" in message


def test_wildcard_change_tracking_stream_is_rejected():
    message = load_error("""
        source: SRC
        target: TGT
        streams:
          dbo.*:
            primary_key: [id]
            select: [id, status]
            object: main.{stream_table}
            meta: {change_tracking: true}
    """)
    assert "'dbo.*'" in message
    assert "list each table" in message


def test_change_tracking_stream_mixing_included_and_excluded_columns_is_rejected():
    message = load_error("""
        source: SRC
        target: TGT
        streams:
          dbo.JOBS:
            primary_key: [id]
            select: [status, -notes]
            meta: {change_tracking: true}
    """)
    assert "'dbo.JOBS'" in message
    assert "can't mix included and excluded" in message


def test_change_tracking_stream_excluding_a_key_column_is_rejected():
    message = load_error("""
        source: SRC
        target: TGT
        streams:
          dbo.JOBS:
            primary_key: [id]
            select: [-ID]
            meta: {change_tracking: true}
    """)
    assert "'dbo.JOBS'" in message
    assert "excludes primary key columns" in message


def test_wildcard_plain_stream_still_loads():
    replication = """
        source: SRC
        target: TGT
        defaults:
          mode: full-refresh
          object: main.{stream_table}_copy
        streams:
          main.*:
    """
    attributes = {"replications": [{"path": "replication.yaml"}]}
    with load(CHANGE_TRACKING_TYPE, attributes, {"replication.yaml": replication}) as (_, defs):
        assert op_names(defs) == ["replication__main__"]


def test_command_line_reads_a_component_defs_yaml(tmp_path, monkeypatch, capsys):
    from sling_change_tracking.__main__ import main

    (tmp_path / "replication.yaml").write_text(textwrap.dedent(MIXED_REPLICATION))
    (tmp_path / "defs.yaml").write_text(yaml.safe_dump({
        "type": CHANGE_TRACKING_TYPE,
        "attributes": {"replications": [{"path": "replication.yaml"}]},
    }))
    monkeypatch.setattr("sys.argv", ["prog", "dba-setup", str(tmp_path / "defs.yaml"), "--user", "svc_sling"])
    main()
    out = capsys.readouterr().out
    assert "ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;" in out
    assert "customers" not in out  # plain streams are left out


def test_example_loads():
    example = Path(__file__).parent.parent / "examples" / "component"
    files = {name: (example / name).read_text() for name in ("replication.yaml",)}
    attributes = yaml.safe_load((example / "defs.yaml").read_text())["attributes"]
    with load(CHANGE_TRACKING_TYPE, attributes, files) as (_, defs):
        assert len(defs.assets) == 3
        assert all(assets_def.op.name.startswith("replication__") for assets_def in defs.assets)


TWO_TABLE_REPLICATION = """
    source: SRC
    target: TGT
    defaults:
      object: main.{stream_schema}__{stream_table}
      meta: {change_tracking: true}
    streams:
      dbo.JOBS:
        primary_key: [id, job_date]
        select: [col_a]
      dbo.CASES:
        primary_key: case_id
        select: [status]
"""


@pytest.fixture
def two_tables(tmp_path):
    """Two Change Tracking streams over SQLite, loaded through the component, with one instance."""
    src, tgt = tmp_path / "src.db", tmp_path / "tgt.db"
    db = sqlite3.connect(src)
    db.execute("create table jobs (id int, job_date text, col_a text, ver int)")
    db.execute("create table cases (case_id int, status text, ver int)")
    db.execute("create table change_tracking_meta (tbl text, min_valid int)")
    db.executemany("insert into change_tracking_meta values (?, ?)", [("jobs", 1), ("cases", 1)])
    db.executemany(
        "insert into jobs values (?, ?, ?, ?)",
        [(1, "2026-12-01", "a", 1), (2, "2026-12-02", "b", 2), (3, "2026-12-03", "c", 3)],
    )
    db.execute("insert into cases values (10, 'open', 1)")
    db.commit()
    attributes = {
        "connections": {
            "SRC": {"type": "sqlite", "instance": str(src)},
            "TGT": {"type": "sqlite", "instance": str(tgt)},
        },
        "replications": [{"path": "replication.yaml"}],
    }
    with load(FAKE_TYPE, attributes, {"replication.yaml": TWO_TABLE_REPLICATION}) as (_, defs):
        job = defs.resolve_implicit_global_asset_job_def()
        instance = dg.DagsterInstance.ephemeral()

        class Env:
            source = db

            def run(self, tags=None):
                return job.execute_in_process(instance=instance, tags=tags or {}, raise_on_error=False)

            def md(self, table, key):
                entry = instance.get_latest_materialization_event(dg.AssetKey(["target", "dbo", table]))
                value = entry.asset_materialization.metadata[key]
                return value.value

            def target(self, sql):
                return sqlite3.connect(tgt).execute(sql).fetchall()

        yield Env()
    db.close()


def test_full_lifecycle(two_tables):
    env = two_tables
    # 1. first run: snapshot of both tables
    assert env.run().success
    assert env.md("jobs", "change_tracking_mode") == "full-refresh"
    assert env.md("jobs", VERSION_KEY) == 3 and env.md("jobs", "rows_loaded") == 3
    assert env.target("select count(*) from dbo__cases") == [(1,)]

    # 2. a year-old late row and an update arrive: merged on the composite key, no duplicates
    env.source.execute("insert into jobs values (4, '2025-12-10', 'late', 4)")
    env.source.execute("update jobs set col_a = 'b2', ver = 5 where id = 2")
    env.source.commit()
    assert env.run().success
    assert env.md("jobs", "change_tracking_mode") == "incremental"
    assert env.md("jobs", VERSION_KEY) == 5 and env.md("jobs", "rows_loaded") == 2
    assert env.target("select id, col_a from dbo__jobs order by id") == [
        (1, "a"), (2, "b2"), (3, "c"), (4, "late"),
    ]

    # 3. no changes: still succeeds, version unchanged
    assert env.run().success
    assert env.md("jobs", VERSION_KEY) == 5 and env.md("jobs", "rows_loaded") == 0

    # 4. retention exceeded on one table: that table fails, the other still loads
    env.source.execute("update change_tracking_meta set min_valid = 99 where tbl = 'jobs'")
    env.source.execute("insert into cases values (11, 'new', 2)")
    env.source.commit()
    result = env.run()
    assert not result.success
    assert FULL_RELOAD_TAG in result.get_step_failure_events()[0].step_failure_data.error.message
    assert env.md("jobs", VERSION_KEY) == 5
    assert env.md("cases", VERSION_KEY) == 2
    assert env.target("select count(*) from dbo__cases") == [(2,)]

    # 5. full reload tag recovers
    assert env.run(tags={FULL_RELOAD_TAG: "true"}).success
    assert env.md("jobs", "change_tracking_mode") == "full-refresh"
    assert env.target("select count(*) from dbo__jobs") == [(4,)]
    columns = [row[1] for row in env.target("pragma table_info(dbo__jobs)")]
    assert columns == ["id", "job_date", "col_a", "change_op", "change_version"]


def test_sling_failure_does_not_advance_the_version(two_tables, monkeypatch):
    env = two_tables
    assert env.run().success
    assert env.md("jobs", VERSION_KEY) == 3

    env.source.execute("insert into jobs values (4, '2026-12-04', 'd', 4)")
    env.source.commit()
    monkeypatch.setattr(FakeSqliteChangeTracking, "changes_sql", lambda *a: "select nope from missing")
    assert not env.run().success
    assert env.md("jobs", VERSION_KEY) == 3  # unchanged, so the next run retries the same changes

    monkeypatch.undo()
    assert env.run().success
    assert env.md("jobs", "change_tracking_previous_version") == 3
    assert env.target("select id, col_a from dbo__jobs where id = 4") == [(4, "d")]


def select_env(tmp_path, streams):
    """A SQLite `jobs` source table and a replication whose dbo.JOBS stream has these settings."""
    src, tgt = tmp_path / "src.db", tmp_path / "tgt.db"
    db = sqlite3.connect(src)
    db.execute("create table jobs (ID int, job_date text, col_a text, notes text, ver int)")
    db.execute("create table change_tracking_meta (tbl text, min_valid int)")
    db.execute("insert into change_tracking_meta values ('jobs', 1)")
    db.execute("insert into jobs values (1, '2026-12-01', 'a', 'n1', 1)")
    db.commit()
    replication = {
        "source": "SRC", "target": "TGT",
        "defaults": {"object": "main.{stream_schema}__{stream_table}", "meta": {"change_tracking": True}},
        "streams": {"dbo.JOBS": {"primary_key": ["id", "job_date"], **streams}},
    }
    attributes = {
        "connections": {
            "SRC": {"type": "sqlite", "instance": str(src)},
            "TGT": {"type": "sqlite", "instance": str(tgt)},
        },
        "replications": [{"path": "replication.yaml"}],
    }
    return db, tgt, attributes, {"replication.yaml": yaml.safe_dump(replication)}


@pytest.mark.parametrize(
    "streams, expected",
    [
        ({}, ["id", "job_date", "col_a", "notes"]),
        ({"select": "*"}, ["id", "job_date", "col_a", "notes"]),
        ({"select": ["-NOTES"]}, ["id", "job_date", "col_a"]),
        ({"select": ["col_a"]}, ["id", "job_date", "col_a"]),
    ],
)
def test_select_forms_pick_the_replicated_columns(tmp_path, streams, expected):
    db, tgt, attributes, files = select_env(tmp_path, streams)
    with load(FAKE_TYPE, attributes, files) as (_, defs):
        result = defs.resolve_implicit_global_asset_job_def().execute_in_process(
            instance=dg.DagsterInstance.ephemeral()
        )
        assert result.success
    columns = [row[1].lower() for row in sqlite3.connect(tgt).execute("pragma table_info(dbo__jobs)")]
    assert columns == [*expected, "change_op", "change_version"]


def test_select_excluding_an_unknown_column_fails_the_run_listing_the_columns(tmp_path):
    db, tgt, attributes, files = select_env(tmp_path, {"select": ["-nope"]})
    with load(FAKE_TYPE, attributes, files) as (_, defs):
        result = defs.resolve_implicit_global_asset_job_def().execute_in_process(
            instance=dg.DagsterInstance.ephemeral(), raise_on_error=False
        )
    assert not result.success
    message = result.get_step_failure_events()[0].step_failure_data.error.message
    assert "excludes columns ['nope']" in message
    assert "Available columns: ID, job_date, col_a, notes" in message


def test_command_line_preview_uses_a_placeholder_when_columns_are_read_at_run_time(
    tmp_path, monkeypatch, capsys
):
    from sling_change_tracking.__main__ import PLACEHOLDER_COLUMN, main

    (tmp_path / "replication.yaml").write_text(textwrap.dedent("""
        source: SRC
        target: TGT
        streams:
          dbo.CASES:
            primary_key: [case_id]
            select: [-notes, -attachment]
            meta: {change_tracking: true}
    """))
    (tmp_path / "defs.yaml").write_text(yaml.safe_dump({
        "type": CHANGE_TRACKING_TYPE,
        "attributes": {"replications": [{"path": "replication.yaml"}]},
    }))
    monkeypatch.setattr("sys.argv", ["prog", "preview", str(tmp_path / "defs.yaml")])
    main()
    out = capsys.readouterr().out
    assert "every column, except notes, attachment, read from INFORMATION_SCHEMA at run time" in out
    assert f"t.[{PLACEHOLDER_COLUMN}]" in out


def test_command_line_rejects_a_tables_yaml(tmp_path, monkeypatch, capsys):
    from sling_change_tracking.__main__ import main

    (tmp_path / "tables.yaml").write_text("defaults: {source_conn: SRC}\ntables: [{table: dbo.JOBS}]\n")
    monkeypatch.setattr("sys.argv", ["prog", "preview", str(tmp_path / "tables.yaml")])
    with pytest.raises(SystemExit):
        main()
    err = capsys.readouterr().err
    assert "not a component defs.yaml" in err
    assert "docs/configuration.md" in err


def test_command_line_preview_fills_in_the_object_placeholders(tmp_path, monkeypatch, capsys):
    from sling_change_tracking.__main__ import main

    (tmp_path / "replication.yaml").write_text(textwrap.dedent(TWO_TABLE_REPLICATION))
    (tmp_path / "defs.yaml").write_text(yaml.safe_dump({
        "type": CHANGE_TRACKING_TYPE,
        "attributes": {"replications": [{"path": "replication.yaml"}]},
    }))
    monkeypatch.setattr("sys.argv", ["prog", "preview", str(tmp_path / "defs.yaml"), "--table", "dbo.cases"])
    main()
    out = capsys.readouterr().out
    assert out.startswith("-- ===== dbo.CASES -> main.dbo__CASES\n")
    assert "dbo.JOBS" not in out
