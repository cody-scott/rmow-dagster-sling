"""ChangeTrackingComponent: loading from defs.yaml, and a run with inline connections."""

import os
import sqlite3
import textwrap

import dagster as dg
import pytest
import yaml
from dagster.components.testing import create_defs_folder_sandbox

from sling_change_tracking import VERSION_KEY, ChangeTrackingComponent, sling_connections
from sling_change_tracking.connections import connection_env

from test_end_to_end import FakeSqliteChangeTracking

COMPONENT_TYPE = "sling_change_tracking.ChangeTrackingComponent"


def load(sandbox, attributes, files=None):
    defs_path = sandbox.defs_folder_path / "change_tracking"
    defs_path.mkdir()
    for name, text in (files or {}).items():
        (defs_path / name).write_text(textwrap.dedent(text))
    (defs_path / "defs.yaml").write_text(yaml.safe_dump({"type": COMPONENT_TYPE, "attributes": attributes}))
    return sandbox.load_component_and_build_defs(defs_path=defs_path)


def asset_keys(defs):
    return {key.to_user_string() for key in defs.resolve_asset_graph().get_all_asset_keys()}


def test_defs_yaml_builds_assets_schedule_and_resolves_env_templates(monkeypatch):
    monkeypatch.setenv("TEST_MSSQL_PASSWORD", "s3cret")
    attributes = {
        "connections": {
            "MSSQL": {
                "type": "sqlserver", "host": "sql01", "port": 1433, "database": "Dispatch",
                "user": "svc_sling", "password": "{{ env.TEST_MSSQL_PASSWORD }}",
            },
        },
        "schedule": {"cron": "0 * * * *", "name": "dispatch_hourly", "execution_timezone": "America/Toronto"},
        "defaults": {
            "source_conn": "MSSQL", "target_conn": "SNOWFLAKE_RAW",
            "target_schema": "raw_dispatch", "asset_key_prefix": ["snowflake", "dispatch"],
            "group_name": "dispatch",
        },
        "tables": [
            {"table": "dbo.JOBS", "primary_key": ["id", "job_date"], "columns": ["status"]},
            {"table": "dbo.CASES", "primary_key": ["case_id"], "columns": [], "asset_key": ["custom", "cases"]},
        ],
    }
    with create_defs_folder_sandbox() as sandbox, load(sandbox, attributes) as (component, defs):
        assert isinstance(component, ChangeTrackingComponent)
        assert component.connections["MSSQL"]["password"] == "s3cret"
        assert asset_keys(defs) == {"snowflake/dispatch/dbo/jobs", "custom/cases"}

        jobs = defs.resolve_assets_def(dg.AssetKey(["snowflake", "dispatch", "dbo", "jobs"]))
        assert jobs.get_asset_spec().group_name == "dispatch"
        assert jobs.get_asset_spec().metadata["change_tracking/target_object"] == "raw_dispatch.dbo__jobs"

        schedule = defs.resolve_schedule_def("dispatch_hourly")
        assert schedule.cron_schedule == "0 * * * *"
        assert schedule.execution_timezone == "America/Toronto"


def test_tables_path_is_relative_to_defs_yaml_and_component_defaults_win():
    tables_yaml = """
        defaults:
          source_conn: SRC
          target_conn: TGT
          target_schema: from_file
        tables:
          - table: dbo.JOBS
            primary_key: [id]
            columns: [a]
    """
    attributes = {
        "tables_path": "tables.yaml",
        "defaults": {"target_schema": "from_component"},
        "tables": [{"table": "dbo.CASES", "primary_key": ["case_id"], "columns": []}],
    }
    with create_defs_folder_sandbox() as sandbox:
        with load(sandbox, attributes, files={"tables.yaml": tables_yaml}) as (_, defs):
            assert asset_keys(defs) == {"dbo/jobs", "dbo/cases"}
            jobs = defs.resolve_assets_def(dg.AssetKey(["dbo", "jobs"])).get_asset_spec()
            assert jobs.metadata["change_tracking/target_object"] == "from_component.dbo__jobs"
            assert defs.schedules in (None, [])


def test_misspelled_attribute_is_rejected():
    attributes = {
        "defaults": {"source_conn": "SRC", "target_conn": "TGT", "target_schema": "raw"},
        "tables": [{"table": "dbo.JOBS", "primary_key": ["id"], "colums": ["a"]}],
    }
    with create_defs_folder_sandbox() as sandbox, pytest.raises(Exception) as error:
        with load(sandbox, attributes):
            pass
    # Dagster wraps the pydantic error, which names the field and the defs.yaml line.
    assert "colums" in str(error.value.__cause__)
    assert "Extra inputs are not permitted" in str(error.value.__cause__)


def test_connection_without_type_is_rejected():
    with pytest.raises(ValueError, match="needs a 'type'"):
        connection_env({"MSSQL": {"host": "sql01"}})


def test_sling_connections_sets_json_env_and_restores(monkeypatch):
    monkeypatch.setenv("EXISTING", "sqlite:///old.db")
    monkeypatch.delenv("NEW_CONN", raising=False)
    with sling_connections({
        "EXISTING": {"type": "sqlite", "instance": "/new.db"},
        "NEW_CONN": {"type": "postgres", "host": "pg", "port": 5432, "schema": None},
    }):
        assert os.environ["EXISTING"] == '{"type": "sqlite", "instance": "/new.db"}'
        assert os.environ["NEW_CONN"] == '{"type": "postgres", "host": "pg", "port": 5432}'
    assert os.environ["EXISTING"] == "sqlite:///old.db"
    assert "NEW_CONN" not in os.environ


class FakeComponent(ChangeTrackingComponent):
    def build_source(self):
        return FakeSqliteChangeTracking()


def test_component_run_uses_inline_connections(tmp_path, monkeypatch):
    """Two runs through the real Sling binary, with connections defined only in the component."""
    src, tgt = tmp_path / "src.db", tmp_path / "tgt.db"
    monkeypatch.delenv("INLINE_SRC", raising=False)
    monkeypatch.delenv("INLINE_TGT", raising=False)

    db = sqlite3.connect(src)
    db.execute("create table jobs (id int, col_a text, ver int)")
    db.execute("create table change_tracking_meta (tbl text, min_valid int)")
    db.execute("insert into change_tracking_meta values ('jobs', 1)")
    db.executemany("insert into jobs values (?, ?, ?)", [(1, "a", 1), (2, "b", 2)])
    db.commit()

    component = FakeComponent(
        connections={
            "INLINE_SRC": {"type": "sqlite", "instance": str(src)},
            "INLINE_TGT": {"type": "sqlite", "instance": str(tgt)},
        },
        defaults={"source_conn": "INLINE_SRC", "target_conn": "INLINE_TGT", "target_schema": "main"},
        tables=[{"table": "dbo.JOBS", "primary_key": ["id"], "columns": ["col_a"]}],
    )
    defs = dg.component_defs(component=component)
    job = defs.resolve_implicit_global_asset_job_def()
    instance = dg.DagsterInstance.ephemeral()

    def version():
        entry = instance.get_latest_materialization_event(dg.AssetKey(["dbo", "jobs"]))
        return entry.asset_materialization.metadata[VERSION_KEY].value

    assert job.execute_in_process(instance=instance).success
    assert version() == 2

    db.execute("update jobs set col_a = 'b2', ver = 3 where id = 2")
    db.commit()
    assert job.execute_in_process(instance=instance).success
    assert version() == 3
    assert sqlite3.connect(tgt).execute("select id, col_a from dbo__jobs order by id").fetchall() == [
        (1, "a"), (2, "b2"),
    ]
    assert "INLINE_SRC" not in os.environ  # only set while the asset runs
    db.close()


def test_command_line_reads_a_component_defs_yaml(tmp_path, monkeypatch, capsys):
    from sling_change_tracking.__main__ import main

    defs_yaml = tmp_path / "defs.yaml"
    defs_yaml.write_text(yaml.safe_dump({
        "type": COMPONENT_TYPE,
        "attributes": {
            "connections": {"SRC": {"type": "sqlserver", "password": "{{ env.NOT_SET }}"}},
            "defaults": {"source_conn": "SRC", "target_conn": "TGT", "target_schema": "raw"},
            "tables": [{"table": "dbo.JOBS", "primary_key": ["id"], "columns": ["a"]}],
        },
    }))
    monkeypatch.setattr("sys.argv", ["prog", "dba-setup", str(defs_yaml), "--user", "svc_sling"])
    main()
    assert "ALTER TABLE [dbo].[JOBS] ENABLE CHANGE_TRACKING;" in capsys.readouterr().out


def test_example_defs_yaml_loads():
    from pathlib import Path

    from sling_change_tracking.component import load_component_tables

    example = Path(__file__).parent.parent / "examples" / "component" / "defs.yaml"
    text = example.read_text().replace("<source>", "dispatch")
    with create_defs_folder_sandbox() as sandbox:
        defs_path = sandbox.defs_folder_path / "dispatch"
        defs_path.mkdir()
        (defs_path / "defs.yaml").write_text(text)
        with sandbox.load_component_and_build_defs(defs_path=defs_path) as (_, defs):
            assert asset_keys(defs) == {"snowflake/dispatch/dbo/jobs"}
            assert defs.resolve_schedule_def("dispatch_change_tracking_hourly").cron_schedule == "0 * * * *"
        assert [spec.table for spec in load_component_tables(defs_path / "defs.yaml")] == ["dbo.JOBS"]
