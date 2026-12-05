import dagster as dg
import pytest

from sling_change_tracking import ChangeTrackedTable, change_tracked_table, load_tables

COMMON = dict(source_conn="SRC", target_conn="TGT")


def test_change_tracked_table_derives_target_object_and_asset_key():
    spec = change_tracked_table(
        "dbo.JOBS", ["id", "job_date"], ["col_a"],
        target_schema="raw_src", asset_key_prefix=["snowflake", "src"], **COMMON,
    )
    assert spec.target_object == "raw_src.dbo__jobs"
    assert spec.asset_key == dg.AssetKey(["snowflake", "src", "dbo", "jobs"])
    assert spec.primary_key == ("id", "job_date")
    assert spec.pool == "change_tracking_dbo_jobs"
    assert spec.sling_env == {"SLING_LOADED_AT_COLUMN": "true"}


def test_change_tracked_table_explicit_overrides_win():
    spec = change_tracked_table(
        "dbo.JOBS", ["id"], [],
        target_object="raw.custom", asset_key=["a", "b"], sling_env={}, **COMMON,
    )
    assert spec.target_object == "raw.custom"
    assert spec.asset_key == dg.AssetKey(["a", "b"])
    assert spec.sling_env == {}


def test_change_tracked_table_needs_a_target():
    with pytest.raises(ValueError, match="target_object or target_schema"):
        change_tracked_table("dbo.JOBS", ["id"], [], **COMMON)


@pytest.mark.parametrize(
    "table, pk, columns, message",
    [
        ("JOBS", ["id"], [], "schema.table"),
        ("dbo.JOBS;drop", ["id"], [], "table name"),
        ("dbo.JOBS", [], [], "at least one column"),
        ("dbo.JOBS", ["id"], ["bad col"], "column"),
        ("dbo.JOBS", ["id"], ["id"], "repeat primary key"),
    ],
)
def test_change_tracked_table_rejects_bad_input(table, pk, columns, message):
    with pytest.raises(ValueError, match=message):
        ChangeTrackedTable(
            table=table, primary_key=pk, columns=columns, target_object="raw.x",
            asset_key=dg.AssetKey("x"), **COMMON,
        )


def test_load_tables_applies_defaults_and_overrides(tmp_path):
    path = tmp_path / "tables.yaml"
    path.write_text(
        """
defaults:
  source_conn: SRC
  target_conn: TGT
  target_schema: raw_src
  asset_key_prefix: [snowflake, src]
  group_name: src
tables:
  - table: dbo.JOBS
    primary_key: [id, job_date]
    columns: [col_a]
  - table: dbo.CASES
    primary_key: [case_id]
    columns: [status]
    asset_key: [custom, cases]
    group_name: other
"""
    )
    jobs, cases = load_tables(path)
    assert jobs.asset_key == dg.AssetKey(["snowflake", "src", "dbo", "jobs"])
    assert jobs.group_name == "src"
    assert cases.asset_key == dg.AssetKey(["custom", "cases"])
    assert cases.target_object == "raw_src.dbo__cases"
    assert cases.group_name == "other"


def test_load_tables_reports_the_bad_entry(tmp_path):
    path = tmp_path / "tables.yaml"
    path.write_text(
        """
defaults: {source_conn: SRC, target_conn: TGT, target_schema: raw}
tables:
  - table: dbo.JOBS
    columns: [col_a]
"""
    )
    with pytest.raises(ValueError, match="dbo.JOBS"):
        load_tables(path)


def test_load_tables_rejects_duplicate_asset_keys(tmp_path):
    path = tmp_path / "tables.yaml"
    path.write_text(
        """
defaults: {source_conn: SRC, target_conn: TGT, target_schema: raw}
tables:
  - {table: dbo.JOBS, primary_key: [id], columns: []}
  - {table: dbo.jobs, primary_key: [id], columns: []}
"""
    )
    with pytest.raises(ValueError, match="duplicate asset keys"):
        load_tables(path)
