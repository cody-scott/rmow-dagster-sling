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

from sling_change_tracking import VERSION_KEY, ChangeTrackingComponent
from test_end_to_end import FakeSqliteChangeTracking

DAGSTER_SLING_TYPE = "dagster_sling.SlingReplicationCollectionComponent"
CHANGE_TRACKING_TYPE = "sling_change_tracking.ChangeTrackingComponent"


class FakeComponent(ChangeTrackingComponent):
    """Reads 'Change Tracking' from SQLite (see test_end_to_end), so tests run without SQL Server."""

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


def test_change_tracking_stream_without_select_is_rejected(tmp_path):
    replication = """
        source: SRC
        target: TGT
        streams:
          dbo.JOBS:
            primary_key: [id]
            object: main.jobs
            meta: {change_tracking: true}
    """
    attributes = {"replications": [{"path": "replication.yaml"}]}
    with pytest.raises(Exception) as error:
        with load(CHANGE_TRACKING_TYPE, attributes, {"replication.yaml": replication}):
            pass
    assert "need select" in str(error.value) + str(error.value.__cause__)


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
